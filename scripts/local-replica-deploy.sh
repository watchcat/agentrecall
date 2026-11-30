#!/usr/bin/env bash
# local-replica-deploy.sh - upgrade the binary of an existing, paired local
# AgentRecall replica in place.
#
# The target is the two-node topology: a launchd-supervised local service that
# replicates with a cloud peer, plus the optional Hermes router. This script
# never writes the launchd plists, credentials or replication settings; it only
# swaps the binary they already point at. For a first install of a single-node
# deployment use scripts/local-deploy.sh instead.
#
# An upgrade can apply database migrations, which an older binary refuses to
# open. So the service is stopped first and the database is copied byte for
# byte before the new binary ever touches it. If the new binary does not become
# ready, the previous binary and that copy are put back and the service is
# restarted; the database the failed start left behind is kept, not deleted.
#
# Nothing secret is read into the terminal: only the program path, database
# path and bind address are extracted from the service plist.
#
# Usage:
#   scripts/local-replica-deploy.sh upgrade [options]
#   scripts/local-replica-deploy.sh status [options]
#
set -euo pipefail

SCRIPT_NAME="$(basename "$0")"
REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"

# ---------------------------------------------------------------- defaults --

PREFIX="$HOME/.local/share/agentrecall"
LABEL_PREFIX="com.agentrecall"
BINARY=""
SKIP_BUILD="no"
DRY_RUN="no"
READY_TIMEOUT="300"
SYNC_TIMEOUT="60"

# ------------------------------------------------------------------ output --

if [ -t 1 ]; then
    C_RESET=$'\033[0m'; C_DIM=$'\033[2m'
    C_RED=$'\033[31m'; C_GREEN=$'\033[32m'; C_YELLOW=$'\033[33m'
else
    C_RESET=""; C_DIM=""; C_RED=""; C_GREEN=""; C_YELLOW=""
fi

log()  { printf '%s==>%s %s\n' "$C_GREEN" "$C_RESET" "$*"; }
step() { printf '%s  ->%s %s\n' "$C_DIM" "$C_RESET" "$*"; }
warn() { printf '%swarn:%s %s\n' "$C_YELLOW" "$C_RESET" "$*" >&2; }
die()  { printf '%serror:%s %s\n' "$C_RED" "$C_RESET" "$*" >&2; exit 1; }

usage() {
    cat <<EOF
$SCRIPT_NAME - upgrade the binary of an existing, paired local AgentRecall
replica in place. Plists, credentials and replication settings are not touched.

Usage:
  $SCRIPT_NAME upgrade [options]
  $SCRIPT_NAME status [options]

Options:
  --prefix DIR         Installation root holding data/ and backups/
                       (default: \$HOME/.local/share/agentrecall)
  --label-prefix P     launchd label prefix (default: com.agentrecall)
  --binary PATH        Install this binary instead of building one
  --skip-build         Install target/release/agentrecall without rebuilding
  --ready-timeout S    Seconds to wait for readiness (default: 300)
  --sync-timeout S     Seconds to wait for a fresh replication exchange
                       (default: 60)
  --dry-run            Print what upgrade would do; change nothing
  -h, --help           Show this help

upgrade: build, stop the service, copy the database to backups/, swap the
binary (the previous one is kept beside it as <name>.previous), start the
service, restart the router, then wait for readiness and a fresh replication
exchange. A start that never becomes ready is rolled back automatically.
EOF
}

need() { command -v "$1" >/dev/null 2>&1 || die "required command not found: $1"; }

# ------------------------------------------------------------- arguments --

COMMAND="${1:-}"
[ $# -gt 0 ] && shift
case "$COMMAND" in
    upgrade|status) ;;
    -h|--help|help|"") usage; exit 0 ;;
    *) usage >&2; die "unknown command: $COMMAND" ;;
esac

while [ $# -gt 0 ]; do
    case "$1" in
        --prefix) [ $# -ge 2 ] || die "--prefix needs a value"; PREFIX="$2"; shift 2 ;;
        --label-prefix) [ $# -ge 2 ] || die "--label-prefix needs a value"; LABEL_PREFIX="$2"; shift 2 ;;
        --binary) [ $# -ge 2 ] || die "--binary needs a value"; BINARY="$2"; shift 2 ;;
        --skip-build) SKIP_BUILD="yes"; shift ;;
        --ready-timeout) [ $# -ge 2 ] || die "--ready-timeout needs a value"; READY_TIMEOUT="$2"; shift 2 ;;
        --sync-timeout) [ $# -ge 2 ] || die "--sync-timeout needs a value"; SYNC_TIMEOUT="$2"; shift 2 ;;
        --dry-run) DRY_RUN="yes"; shift ;;
        -h|--help) usage; exit 0 ;;
        *) die "unknown option: $1" ;;
    esac
done

case "$READY_TIMEOUT$SYNC_TIMEOUT" in
    *[!0-9]*|"") die "--ready-timeout and --sync-timeout must be whole seconds" ;;
esac

# ------------------------------------------------------- installed state --

[ "$(uname -s)" = "Darwin" ] || die "this script manages a launchd replica and runs on macOS only"
need launchctl; need plutil; need curl; need python3; need cmp

DOMAIN="gui/$(id -u)"
SERVICE_LABEL="$LABEL_PREFIX.service"
ROUTER_LABEL="$LABEL_PREFIX.router"
SERVICE_PLIST="$HOME/Library/LaunchAgents/$SERVICE_LABEL.plist"
BACKUP_DIR="$PREFIX/backups"

[ -f "$SERVICE_PLIST" ] || die "no service plist at $SERVICE_PLIST; this script only upgrades an existing install"

# Read one value from the service plist. Only called for non-secret keys.
plist_value() {
    plutil -extract "$1" raw -o - "$SERVICE_PLIST" 2>/dev/null || true
}

# The plist also holds secrets, so test for a key without extracting its value.
plist_has_env() {
    plutil -extract "EnvironmentVariables.$1" raw -o /dev/null "$SERVICE_PLIST" >/dev/null 2>&1
}

INSTALLED_BIN="$(plist_value ProgramArguments.0)"
DATABASE="$(plist_value EnvironmentVariables.AGENTRECALL_DATABASE_PATH)"
BIND_ADDR="$(plist_value EnvironmentVariables.AGENTRECALL_BIND_ADDR)"
[ -n "$INSTALLED_BIN" ] || die "could not read the program path from $SERVICE_PLIST"
[ -n "$DATABASE" ] || die "could not read AGENTRECALL_DATABASE_PATH from $SERVICE_PLIST"
[ -n "$BIND_ADDR" ] || BIND_ADDR="127.0.0.1:8789"
plist_has_env AGENTRECALL_PEER_URL \
    || die "the service has no replication peer configured; use scripts/local-deploy.sh for a single-node install"
READY_URL="http://$BIND_ADDR/health/ready"

service_loaded() { launchctl print "$DOMAIN/$1" >/dev/null 2>&1; }

# Print one field of the readiness document, or nothing when it is unreachable.
ready_field() {
    curl -fsS -m 5 "$READY_URL" 2>/dev/null \
        | python3 -c 'import json,sys
try:
    value = json.load(sys.stdin).get(sys.argv[1])
except Exception:
    value = None
print("" if value is None else value)' "$1" 2>/dev/null || true
}

wait_until_ready() {
    local waited=0
    while [ "$waited" -lt "$READY_TIMEOUT" ]; do
        [ "$(ready_field status)" = "ready" ] && return 0
        # A crash loop will never become ready; stop waiting once launchd has given up on it.
        service_loaded "$SERVICE_LABEL" || return 1
        sleep 2
        waited=$((waited + 2))
    done
    return 1
}

stop_service() {
    if service_loaded "$SERVICE_LABEL"; then
        launchctl bootout "$DOMAIN/$SERVICE_LABEL" 2>/dev/null || true
    fi
    local waited=0
    while service_loaded "$SERVICE_LABEL" || pgrep -f "^$INSTALLED_BIN serve\$" >/dev/null 2>&1; do
        [ "$waited" -lt 60 ] || die "the service did not stop within 60 seconds; nothing was changed"
        sleep 1
        waited=$((waited + 1))
    done
}

start_service() {
    launchctl bootstrap "$DOMAIN" "$SERVICE_PLIST"
}

# --------------------------------------------------------------- status --

cmd_status() {
    log "local replica"
    step "binary:    $INSTALLED_BIN ($(date -r "$INSTALLED_BIN" '+%Y-%m-%d %H:%M' 2>/dev/null || echo missing))"
    [ -e "$INSTALLED_BIN.previous" ] && step "previous:  $INSTALLED_BIN.previous"
    step "database:  $DATABASE"
    for label in "$SERVICE_LABEL" "$ROUTER_LABEL"; do
        if service_loaded "$label"; then step "$label: loaded"; else step "$label: not loaded"; fi
    done
    local status
    status="$(ready_field status)"
    if [ -z "$status" ]; then
        warn "readiness endpoint $READY_URL did not answer"
        return 1
    fi
    step "readiness: $status"
    step "replica:   $(ready_field replica_id)"
    step "last successful replication: $(ready_field last_successful_sync_at)"
    step "queued changes: $(ready_field replication_queue_depth), unresolved conflicts: $(ready_field unresolved_conflicts)"
}

# -------------------------------------------------------------- upgrade --

resolve_new_binary() {
    if [ -n "$BINARY" ]; then
        [ -x "$BINARY" ] || die "--binary $BINARY is not an executable file"
        NEW_BIN="$BINARY"
        return
    fi
    NEW_BIN="$REPO_ROOT/target/release/agentrecall"
    if [ "$SKIP_BUILD" = "yes" ]; then
        [ -x "$NEW_BIN" ] || die "--skip-build given but $NEW_BIN does not exist"
        return
    fi
    need cargo
    # Build with the toolchain the manifest requires when rustup has it installed.
    local required toolchain=""
    required="$(sed -n 's/^rust-version = "\(.*\)"$/\1/p' "$REPO_ROOT/Cargo.toml" | head -n 1)"
    if [ -n "$required" ] && command -v rustup >/dev/null 2>&1; then
        toolchain="$(rustup toolchain list 2>/dev/null | sed -n "s/^\(${required}[0-9.]*\)-.*/\1/p" | head -n 1)"
    fi
    log "building the release binary"
    if [ -n "$toolchain" ]; then
        (cd "$REPO_ROOT" && cargo "+$toolchain" build --release --locked)
    else
        (cd "$REPO_ROOT" && cargo build --release --locked)
    fi
    [ -x "$NEW_BIN" ] || die "the build did not produce $NEW_BIN"
}

# Put the previous binary and the pre-upgrade database copy back. The database
# the failed start left behind is moved aside so nothing is destroyed.
roll_back() {
    warn "the new binary did not become ready; restoring the previous binary and database copy"
    stop_service
    mv -f "$INSTALLED_BIN" "$INSTALLED_BIN.failed-$STAMP"
    cp -p "$INSTALLED_BIN.previous" "$INSTALLED_BIN"
    mv -f "$DATABASE" "$BACKUP_DIR/failed-upgrade-$STAMP.duckdb"
    [ -e "$DATABASE.wal" ] && mv -f "$DATABASE.wal" "$BACKUP_DIR/failed-upgrade-$STAMP.duckdb.wal"
    cp -p "$DB_COPY" "$DATABASE"
    [ -e "$DB_COPY.wal" ] && cp -p "$DB_COPY.wal" "$DATABASE.wal"
    start_service
    if wait_until_ready; then
        warn "rolled back: the previous binary is serving the pre-upgrade database again"
    else
        warn "rolled back, but the previous binary is not ready either; inspect $PREFIX/logs"
    fi
    warn "kept for inspection: $INSTALLED_BIN.failed-$STAMP and $BACKUP_DIR/failed-upgrade-$STAMP.duckdb"
}

cmd_upgrade() {
    [ -x "$INSTALLED_BIN" ] || die "no binary at $INSTALLED_BIN"
    [ -f "$DATABASE" ] || die "no database at $DATABASE"
    resolve_new_binary
    "$NEW_BIN" --help >/dev/null 2>&1 || die "$NEW_BIN does not run on this machine"
    if cmp -s "$NEW_BIN" "$INSTALLED_BIN"; then
        log "the installed binary is already this build; nothing to do"
        return 0
    fi

    STAMP="$(date -u '+%Y%m%dT%H%M%SZ')"
    DB_COPY="$BACKUP_DIR/upgrade-$STAMP.duckdb"
    if [ "$DRY_RUN" = "yes" ]; then
        log "dry run: no changes made"
        step "would stop $SERVICE_LABEL"
        step "would copy $DATABASE (and its .wal) to $DB_COPY"
        step "would keep the current binary as $INSTALLED_BIN.previous"
        step "would install $NEW_BIN as $INSTALLED_BIN"
        step "would start $SERVICE_LABEL and restart $ROUTER_LABEL if it is loaded"
        step "would wait up to ${READY_TIMEOUT}s for readiness and ${SYNC_TIMEOUT}s for a fresh replication exchange"
        return 0
    fi

    log "stopping $SERVICE_LABEL"
    stop_service

    log "copying the database"
    mkdir -p "$BACKUP_DIR"
    chmod 700 "$BACKUP_DIR"
    (
        umask 077
        cp -p "$DATABASE" "$DB_COPY"
        [ -e "$DATABASE.wal" ] && cp -p "$DATABASE.wal" "$DB_COPY.wal"
        chmod 600 "$DB_COPY"
        [ -e "$DB_COPY.wal" ] && chmod 600 "$DB_COPY.wal"
        true
    )
    if ! cmp -s "$DATABASE" "$DB_COPY" || { [ -e "$DATABASE.wal" ] && ! cmp -s "$DATABASE.wal" "$DB_COPY.wal"; }; then
        start_service
        die "the database copy does not match its source; the service was restarted unchanged"
    fi
    step "$DB_COPY"

    log "installing the new binary"
    # Copy beside the target and rename, so the path never holds a half-written file.
    cp -p "$INSTALLED_BIN" "$INSTALLED_BIN.previous"
    cp "$NEW_BIN" "$INSTALLED_BIN.new.$$"
    chmod 755 "$INSTALLED_BIN.new.$$"
    mv -f "$INSTALLED_BIN.new.$$" "$INSTALLED_BIN"
    step "previous binary kept as $INSTALLED_BIN.previous"

    log "starting $SERVICE_LABEL"
    STARTED_AT="$(date -u '+%Y-%m-%dT%H:%M:%S')"
    start_service
    if ! wait_until_ready; then
        roll_back
        die "upgrade failed and was rolled back"
    fi
    step "ready"

    if service_loaded "$ROUTER_LABEL"; then
        log "restarting $ROUTER_LABEL"
        launchctl kickstart -k "$DOMAIN/$ROUTER_LABEL" >/dev/null
    fi

    log "waiting for a replication exchange"
    local waited=0 last=""
    while [ "$waited" -lt "$SYNC_TIMEOUT" ]; do
        last="$(ready_field last_successful_sync_at)"
        # Both are UTC ISO timestamps, so they compare as text.
        if [ -n "$last" ] && [ "$last" \> "$STARTED_AT" ]; then
            step "replicated at $last"
            break
        fi
        sleep 2
        waited=$((waited + 2))
    done
    if [ -z "$last" ] || ! [ "$last" \> "$STARTED_AT" ]; then
        warn "no successful replication exchange within ${SYNC_TIMEOUT}s; the service is ready, check $PREFIX/logs/service.log"
    fi

    log "upgrade complete"
    step "database copy: $DB_COPY"
    step "once you are satisfied, the copy and $INSTALLED_BIN.previous can be removed by hand"
}

case "$COMMAND" in
    upgrade) cmd_upgrade ;;
    status) cmd_status ;;
esac

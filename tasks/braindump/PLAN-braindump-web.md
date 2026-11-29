# Implementation Plan — BrainDump web editor

**Module ID:** `braindump-web`  
**Status:** Approved by the user on 28 November 2026 at 10:17:37 CET  
**Approved specification:** [BrainDump web editor](../../SPEC-braindump-web.md)

The companion is a separate Rust/Axum binary with local HTML/CSS/ES modules. It consumes the approved providers without opening DuckDB, loading a model or redefining permissions. Nothing here is implementation evidence.

## Ordered implementation stages

| Stage | Planned work and files | Dependency / gate |
| --- | --- | --- |
| 1. Contract and crate boundary | Add `apps/braindump/Cargo.toml`, Cargo.lock and `src/main.rs`; define validated config and typed provider seams in `src/config.rs` and `src/upstream.rs`. Pin compatible dependencies independently; exclude DuckDB/FastEmbed. | Approved plan/checklist; approved API shapes and dependency availability. |
| 2. Authentication and HTTP | Implement bounded sessions, generated-secret validation, constant-time verification, expiry/capacity/logout, login limiting, cookies, exact Origin/CSRF checks, request bounds, security headers and safe errors in `src/auth.rs`, `src/routes.rs` and main wiring. | Synthetic unit/HTTP coverage; reads and writes cannot bypass checks. |
| 3. Provider BFF | Implement fixed upstream typed forwarding for namespaces/catalog/get/update/search/transfer. Disable redirects and browser overrides; bound concurrency/timeouts and isolate bearer. | Integration waits for provider tests; accurately map revision/quota/semantic failures and ambiguous mutation timeouts. |
| 4. UI and state | Add `static/index.html`, `static/css/app.css`, `static/js/app.mjs`, `static/js/state.mjs`, bundled local fonts/icons/notices. Implement namespace/filter/list/editor panes, dirty-draft guards, stale-response suppression, actual search-mode feedback and transfer key retention/current detail refetch. | Server-authorized namespaces and normalized values; no persistent browser memory cache, standalone delete or automatic conflict resolution. |
| 5. Acceptance | Add colocated Rust tests and Node built-in tests under `apps/braindump/tests/*.test.mjs`; integrate synthetic/mock upstream and verify security/UI contracts. | Verified test tools; Rust 1.100 prerequisite and passing provider integration. |

## Coordination and risks

The companion owns `apps/braindump/` and must not edit provider/shared native router files. Auth/scaffold/mock-state design can proceed against approved contracts while providers are developed; real BFF integration waits for their tests. Keep one MiniMax source-only coding draft in flight, with Manus integration/review/tests.

Session exhaustion and spoofed proxy/login identity require the specified 64-session cap, trusted-header handling and global login rate cap. Transport timeout does not prove mutation rejection: preserve transfer key, fetch current destination after replay and inspect revision/current state for edits rather than blind retry.

Generation checks and explicit Save/Discard/Cancel prevent stale namespace responses and dirty-draft loss. Verify public Origin, fixed ClusterIP configuration, CSP and locally bundled asset licensing before release. Private runtime configuration supplies secrets; prompts/tests use only synthetic fixtures.

## Planned verification and gates

Cargo commands require a freshly verified source-only Linux AMD64 Rust/Cargo 1.100 environment and native/lint components. Host Rust 1.97.1 cannot compile; no arbitrary host upgrades or whole-private-worktree mounts. Node checks may use the verified local Node 22 runtime against the source-only app.

Future commands from the appropriate sanitized repository root:

```sh
cargo fmt --manifest-path apps/braindump/Cargo.toml --all -- --check
cargo check --locked --manifest-path apps/braindump/Cargo.toml --all-targets
cargo test --locked --manifest-path apps/braindump/Cargo.toml
cargo clippy --locked --manifest-path apps/braindump/Cargo.toml --all-targets -- -D warnings
node --test apps/braindump/tests/*.test.mjs
node --check apps/braindump/static/js/app.mjs
node --check apps/braindump/static/js/state.mjs
```

The development command `cargo run --locked --manifest-path apps/braindump/Cargo.toml` is an optional startup smoke, not a terminating unit test. Run only with synthetic/mock upstream and private runtime injection, bound its health-check window, then shut down only the run-owned process. No browser automation is included.

Pass requires finite checks succeeding; HTTP tests for auth/expiry/capacity/logout/restart, cookies/CSRF/Origin, request/rate limits, redirects, no-store/CSP, escaping and safe errors; mock assertions showing no bearer or memory content escapes to logs/browser; and Node tests for dirty drafts, namespace binding, stale responses, cursor resets, search feedback and retained transfer keys. Review accessibility, responsive panes and CJK fallback without exposing real memories.

Commands/files are proposed, not executed evidence. The plan is approved; the final task checklist is the next gate. No coding, secrets provisioning or deployment has begun.

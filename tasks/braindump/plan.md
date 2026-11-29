# BrainDump implementation plan

**Status:** Approved by the user on 28 November 2026 at 10:17:37 CET.  
**Specification approval:** All five modules approved on 28 November 2026 at 10:08:36 CET.  
**Scope:** [Approved capability map and specifications](../../CAPABILITIES-braindump.md)

This overview coordinates the five approved modules; it is not another capability. Plans define proposed work, not implementation evidence. The existing semantic --check passed, but BrainDump tests, new-image compatibility, recovery baseline and live rollout have not occurred.

## Dependency graph and milestones

| Module plan | Dependency | Integration checkpoint |
| --- | --- | --- |
| [Memory catalog](PLAN-memory-catalog.md) | Existing authorization, service and Store | Strict DTOs, scoped queries, independent signed keyset cursor, canonical editing and default-off private API. |
| [Memory search](PLAN-memory-search.md) | Existing search; coordinated native integration | Capture omitted-mode JSON/cursor fixtures first; preserve them while adding truthful explicit modes. Integrate/check alongside catalog. |
| [Memory transfer](PLAN-memory-transfer.md) | Catalog/shared helpers | Explicit transaction ownership; ledger-first replay, revision checks, quota-neutral move, atomic records/ledger/events/sequences and rollback. |
| [BrainDump web](PLAN-braindump-web.md) | All three providers | Secure companion and mock/UI tests; typed BFF integration after provider tests. |
| [BrainDump release](PLAN-braindump-release.md) | Integrated app/providers | Offline packaging/deployment tests, then fresh recovery/image/preflight/rollout/publication gates. |

Critical path: **catalog + search → transfer → web → release**. Provider specifications own API/data contracts. Capture checkpoint evidence separately from the plans; no schema/model or scope changes are authorized here.

## Ownership and useful parallelism

The parent integrator serializes `src/domain.rs`, `src/memory_service.rs`, `src/store.rs` and shared routing, including `src/braindump_api.rs`. Catalog establishes shared auth/admission/error primitives; transfer reuses them. Search retains exact legacy digest/signature behavior and flattened results. Tests remain colocated in the native binary crate; no library refactor or migration.

The companion owns `apps/braindump/`; release owns scoped deployment/CI/docs integration. Catalog/search reasoning, companion auth/scaffold/mock-state design and release dry-run/policy-test design can proceed independently against approved contracts. Coding on overlapping files cannot proceed concurrently. Provider integration and release remain ordered gates.

## MiniMax coding and Manus review

Only one local MiniMax coding draft is in flight at a time. Retain the existing private wrapper: supported OAuth, verified MiniMax-M3 thinking identity, tool-free lightweight mode, advisor off, two-step limit, empty per-run directory, bounded timeout and structured output checks. No new autonomous editor or credential copying.

Manus supplies bounded relevant source/spec fragments and synthetic fixtures, reviews each result, applies only the allowed patch, formats/tests and returns focused diagnostics for revisions. The wrapper never applies output. Retain timeout/result diagnostics and do not silently change models or rerun already successful drafts. Secrets, real memories, private logs and unrelated working-copy files never enter prompts or published evidence.

## Compiler and offline-test prerequisites

Host Rust/Cargo **1.97.1 cannot compile this Rust 1.100 project**. Before Cargo checks, verify a source-only Linux AMD64 Rust/Cargo 1.100 environment and compiler/lint/native prerequisites. Inspect Docker daemon/cached images rather than assuming they work; use sanitized allowlisted inputs, not a whole-private-checkout mount. Reuse compatible existing tooling when verified; otherwise prepare a scoped secret-free test environment within the later authorized implementation phase. No global host upgrade or rust-version downgrade.

Host Node 22.22.2, Python 3.9.6, shellcheck and Docker executables were found; their actual consuming checks still need verification. Node/Python/shell tests can use verified host tools against the sanitized source. Provision needed locked dependencies before offline verification; fixture tests must not require real memories, cloud APIs or model downloads.

Future finite verification commands from the appropriate sanitized root:

```sh
cargo fmt --all -- --check
cargo check --locked --all-targets
cargo test --locked catalog_
cargo test --locked search_mode_
cargo test --locked transfer_
cargo test --locked --all-targets
cargo clippy --locked --all-targets --all-features -- -D warnings
cargo fmt --manifest-path apps/braindump/Cargo.toml --all -- --check
cargo check --locked --manifest-path apps/braindump/Cargo.toml --all-targets
cargo test --locked --manifest-path apps/braindump/Cargo.toml
cargo clippy --locked --manifest-path apps/braindump/Cargo.toml --all-targets -- -D warnings
node --test apps/braindump/tests/*.test.mjs
node --check apps/braindump/static/js/app.mjs
node --check apps/braindump/static/js/state.mjs
python3 -m unittest discover -s tests -p 'test_deploy*.py'
bash -n deploy-k8s.sh
shellcheck deploy-k8s.sh
```

Companion startup smoke is separate: synthetic/mock runtime, bounded health check and run-owned shutdown, not an indefinitely running test or browser automation. Passing requires authorization/isolation, cursor compatibility, truthful modes, transfer fault/replay coverage, secure sessions/Origin/CSRF, bounded dispatch, dirty-draft/stale-response safety and secret exclusion—not compilation alone.

## Release, recovery and rollback

Keep existing Contabo k3s and https://memory.all-your-base.net/braindump/. Preserve exact MCP/replication paths, identities, credentials/cursor key/Secret UID, PVC/data/cache, receiver pairing and Scout. The companion has no DB/model mount; add only approved UI ingress and narrow upstream/DNS networking. Lexical --build never substitutes for staging.

Later rollout requires fresh capacity/TLS/readiness, immutable image evidence, stopped-writer byte-verified recovery with the float32-validator/logical-audit caveat, and **new-native-artifact** denied-egress smoke against pinned read-only cache. Old-image smoke is insufficient. Synthetic acceptance demonstrates preserved contracts, eventual delivery and run-owned cleanup; drift or readiness failures block rollout.

Risks include shared-seam incompatibility, hidden transaction commits, ambiguous timeouts and offline conflicts. Retain transfer keys, never blindly replay edits, never treat postcommit projection failure as canonical rollback, and never claim distributed atomicity. Verify previous image/config against the same canonical data/ordinary events before rollback claims; never replace DB/history. Source/docs publication uses explicit reviewed staging, normal integration/non-force push to existing origin/main and exactly one required Manus co-author trailer.

## Next gate

The implementation plans are approved. Review the [final task checklist](todo.md) before starting implementation. Historical tasks/plan.md and tasks/todo.md remain untouched; BrainDump uses this subtree. No coding, new credentials, rollout, commit or push has begun.

# Implementation Plan — Namespace-aware memory catalog

**Module ID:** `memory-catalog`  
**Status:** Approved by the user on 28 November 2026 at 10:17:37 CET; implementation has not started.  
**Approved specification:** [Memory catalog](../../SPEC-memory-catalog.md)

## Ordered implementation stages

| Stage | Planned work and files | Depends on / gate |
| --- | --- | --- |
| 1. Verify seams and define contract | In `src/domain.rs`, add strict catalog/discovery/detail/update DTOs and response types without changing existing MCP DTO semantics. Inspect `src/store.rs` conflict associations and `src/memory_service.rs` signing-key lifecycle before selecting helpers. | Approved plan and subsequent implementation checklist; no schema change or dependency addition. |
| 2. Canonical data and service behavior | Add owner-scoped namespace/count and catalog-page/count queries in `src/store.rs`, including expiry/live filters, tag-OR/kind-set filters, conflict status, timestamp-descending/ID-ascending keyset ordering. Add validated service operations in `src/memory_service.rs` reusing UpdateInput, normalization/field validators and canonical Store updates. Add catalog-specific signed cursor payload/encode/decode bound to owner, client, namespace, normalized filters, limit, sort and expiry, leaving legacy search cursor bytes/path unchanged. | Stage 1; this is the core serialized native-store seam. |
| 3. Private HTTP surface and opt-in | Add `src/braindump_api.rs` for typed routes, server-derived AuthContext, safe error mapping and bounded blocking-store dispatch. Wire routes through `src/http_server.rs`; add default-false configuration in `src/config.rs` and construction in `src/main.rs`. Enforce the operator client, scope and exact allowlist server-side, 64 KiB requests, existing bearer rate limiting, bounded admission and spawn_blocking. | Stage 2 service contract; private APIs remain outside public ingress. |
| 4. Colocated native evidence | Add focused `#[cfg(test)]` modules in touched source files: synthetic temporary-store service tests and router tests for contracts, security, errors and compatibility. | Stages 2–3 integrated; binary crate, no library refactor. |

## Coordination, risks and mitigation

`src/domain.rs`, `src/memory_service.rs`, `src/store.rs` and router wiring are shared native seams. The parent integrator serializes edits and integrates one tool-free MiniMax coding draft at a time. No overlapping autonomous writers. Catalog/search reasoning can proceed independently; shared changes are reconciled before integration checks.

The existing AuthContext carries owner/client/scopes/exact namespaces. MemoryService has HMAC cursor rotation support and canonical update validation, but its current search cursor is offset-based and must remain compatible. Inspect the narrowest unresolved-conflict query, including deleted canonical records, before relying on it. Conflict metadata must not identify unauthorized records.

Keep page/count predicates identical and acknowledge changing membership across pages. Verify signing configuration and feature-default construction; isolate new cursor encoding from old search decoding. Test bounded dispatch and safe 503/429 behavior rather than claiming a general responsiveness fix. Tests use only synthetic fixtures.

## Planned verification and evidence gates

Host Rust is 1.97.1, below required 1.100. Cargo verification runs only inside a freshly verified source-only Linux AMD64 environment with Rust/Cargo 1.100 and required native/lint components. No arbitrary host upgrade or whole-private-worktree mount. Node/Python/shell checks elsewhere may use independently verified host tools.

Future commands from the sanitized repository root in that environment:

```sh
cargo fmt --all -- --check
cargo check --locked --all-targets
cargo test --locked catalog_
cargo test --locked --all-targets
cargo clippy --locked --all-targets --all-features -- -D warnings
```

Pass only with clean formatting, compilation, focused/full tests and Clippy. Synthetic evidence must demonstrate authorized empty namespace discovery, owner/namespace isolation, live/nonexpired and deleted-record conflict counts, filters/count parity, deterministic keyset ordering, cursor expiry/tamper/binding, revision/conflict/null/omission semantics and safe HTTP errors. Handler evidence covers feature-off behavior, valid non-operator denial, scopes, request size and bounded admission. Existing MCP/update/search cursor behavior remains compatible.

These commands and feature files are proposed, not executed evidence. The plan is approved; the final task checklist is the next gate. No coding, live mutations, deployment or publication has begun.

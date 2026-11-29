# Implementation Plan — Atomic namespace copy and move

**Module ID:** `memory-transfer`  
**Status:** Approved by the user on 28 November 2026 at 10:17:37 CET  
**Approved specification:** [Memory transfer](../../SPEC-memory-transfer.md)

This proposed sequence depends on catalog's private API gate, AuthContext allowlists, bearer identity, bounded admission, request limits and errors. Native tests stay colocated: no library refactor, new mutation schema, endpoint composition or additional scope.

## Ordered implementation stages

| Stage | Planned work and seams | Dependency / checkpoint |
| --- | --- | --- |
| 1. Map catalog and transaction seams | In `src/domain.rs`, define strict request/result DTOs. In `src/memory_service.rs`, add normalization, authorization, stable fingerprint and replay-result reconstruction using existing helpers. Map catalog gate/idempotency conventions and transaction ownership before coding delegation. | Catalog primitives reviewed; approved plan and checklist. |
| 2. Canonical transaction | In `src/store.rs`, add a transfer helper holding one connection lock and DuckDB transaction. Check owner/client/request ledger before source lookup; fail closed on unreadable ledger or changed fingerprint. Validate new-request live source revision/state. Create UUIDv7 destination at revision 1 with approved cloned fields/current timestamps/operator source client. Write ordinary Save and optional source tombstone/Delete, ledger and contiguous origin sequences atomically. | Explicit transaction-aware helper extraction; Memory-JSON result compatibility, quota-neutral move, quota-checked copy, overflow safety and complete rollback. |
| 3. Route and projections | In `src/braindump_api.rs`, wire typed POST through existing gate, request/rate limits, bounded admission and spawn_blocking. Enforce both exact allowlists and move confirmation. Refresh affected FTS/vector scopes after commit, deduplicated. | Canonical helper; replay still authorized, receipt remains historical, projection failure cannot falsely report transfer failure. |
| 4. Fault and compatibility evidence | Add synthetic-owner/temp-DuckDB tests primarily in Store, service and private API modules. Exercise validation/scopes, same-namespace copy, move confirmation/quota, concurrent/restarted/compacted retries, stale/deleted/expired/conflicted sources, write/commit faults and postcommit projection/response faults. Test legacy ledger/Save/Delete fixtures, split batches and offline conflicts. | Verified future test environment; exact atomicity/replay/compatibility without real memories. |

## Serialization and inspection boundaries

Parent serializes changes to shared domain, service, Store and private router files. Integrate one reviewed MiniMax source-only draft at a time after catalog establishes shared primitives; no autonomous overlapping writers.

`migrations/001_init.sql`, `migrations/002_retention.sql` and replication code are inspection/compatibility seams only. Add no migration, ledger GC, retention promise or Transfer operation. Local replicas consume ordinary events unchanged. The transaction is cloud-local, not a cross-replica atomic protocol.

## Risks and mitigation

Existing Store helpers may hide independently committed transactions; extract/reuse only with explicit outer transaction ownership. Ledger-first replay must survive source/destination edits/deletion and retain destination Memory JSON rather than a new receipt type. Concurrent same-key requests serialize the ledger check.

Move at quota must avoid copy-only admission while preserving final owner count. Fault seams prove destination, ledger, source tombstone and sequences all roll back before commit. After commit, a lost response/search projection fault retains canonical success and same-key replay; it must not encourage a new copy or imply rollback. Replica batches may expose intermediate visibility and retained conflicts.

## Planned verification and gates

Host Rust/Cargo 1.97.1 is ineligible for this Rust 1.100 project. Verify a source-only Linux AMD64 environment, required compiler/lint/native components and sanitized inputs before checking. Do not arbitrarily upgrade host tools, infer compatibility from image names or mount the whole private checkout.

Future commands from its sanitized repository root:

```sh
cargo fmt --all -- --check
cargo check --locked --all-targets
cargo test --locked transfer_
cargo test --locked --all-targets
cargo clippy --locked --all-targets --all-features -- -D warnings
```

Pass requires clean formatting/compilation/Clippy and focused/full tests demonstrating authorization with zero unauthorized side effects, atomic rollback, move/copy quota semantics, replay after compaction/restart, unchanged ledger/event compatibility and truthful split-batch behavior. Source conflict/revision validation and historical receipt/current detail separation are explicit acceptance gates.

These are proposed stages and commands, not execution evidence. The plan is approved; the final task checklist is the next gate. No code, transfer, deployment or publication has occurred.

# Spec: Atomic namespace copy and move

**Module ID:** `memory-transfer`  
**Depends on:** [memory-catalog](SPEC-memory-catalog.md)  
**Status:** approved by the user on 28 November 2026 at 10:08:36 CET  
**Scope:** [approved BrainDump capability map](CAPABILITIES-braindump.md)

## Objective

Provide same-owner, per-item copy/move through `POST /_internal/braindump/transfer`. Copy includes same-namespace duplication. Every success creates a new destination identity; move additionally tombstones the source in one canonical cloud transaction. Idempotent retries must not create extra copies or delete a newer source revision. This is not a distributed atomic-move or conflict-resolution protocol.

## Request, result and authorization

Input is `{memory_id,source_namespace,destination_namespace,expected_revision,operation,client_request_id,confirm_move?}`; reject unknown fields. Operation is `copy` or `move`. Require a canonicalized UUID, positive source revision, explicit normalized namespaces and a required request ID using existing trimmed 1–128-character, non-control validation. Move requires `confirm_move:true` and different normalized namespaces; copy permits equality.

Use the catalog-owned private API gate, dedicated bearer client and owner from AuthContext. Both namespaces must match the credential's exact allowlist. Copy requires read/write; move additionally requires delete. Apply authorization to replay requests too. Never accept body-supplied owner, destination credentials, permission grants or URLs.

Return `{operation,source_memory_id,source_namespace,destination_namespace,memory,source_deleted_at_commit,replayed}`. Memory is the original committed destination record. The deletion flag describes the original commit, not current replica state. After success/replay, the UI separately fetches current destination details.

Use the shared 64 KiB body limit, bounded admission, rate limiting and spawn_blocking boundary. Errors follow `{error:{code,message,field?,current_revision?}}`: validation/idempotency mismatch 400, auth/scope 401/403, scoped missing/deleted/expired source 404, revision or unresolved replication conflict 409, copy quota 429, storage unavailable 503. Existing idempotency mismatch keeps its `invalid_argument` mapping. No sensitive diagnostics or memory-content logging.

## Transaction and replay contract

Hold one Store connection lock and one DuckDB transaction. Validate scope/identity invariants again at that boundary. First inspect `idempotency_ledger` by owner/client/request ID before looking up the source. The deterministic fingerprint includes a transfer-specific domain prefix and normalized operation, source ID, source/destination namespaces and expected revision. Same key/fingerprint returns the original committed result; a different fingerprint fails without mutation. An unreadable ledger entry fails closed rather than treating the key as unused.

Keep result_json as destination Memory JSON, compatible with existing save-ledger and old-replica deserialization; do not put a new receipt schema there. Reconstruct the transfer result from normalized request plus saved Memory. This replay works after source deletion, expiry or conflict, and after destination edits/deletion, without resurrecting either item. The existing ledger is not removed by mutation-log age/count compaction. Introduce no ledger GC or bounded-retention claim here; AR-013 remains a separate lifecycle gate.

For a new request, load the exact owner/source namespace/ID and require a live, unexpired, unconflicted record at the supplied revision. Clone content, title, kind, tags, confidence, importance, provenance and future expiry. Generate UUIDv7, revision 1, current timestamps and source_client from the authenticated operator. Do not copy history, creation identity or version-event identity, and never overwrite a destination item by matching title/content.

Copy increases owner-wide live count by one and respects quota. Move is quota-neutral and must work at the live-owner quota when otherwise valid; an intermediate copy-only quota check must not reject it. Check revision arithmetic overflow safely.

Inside that transaction write destination current version and an ordinary Save event carrying the ledger entry. For move also write the source tombstone and ordinary Delete event with the source's correct base event and revision +1. Allocate contiguous origin sequences in the same transaction. Any failure before commit rolls back records, ledger, events, tombstone and sequences. Never implement two HTTP calls, nested separately committed store methods or a raw namespace-column mutation.

After commit refresh the affected FTS/vector scopes, deduplicating identical scopes. Projection failure does not undo canonical success or cause a false transfer-failed response encouraging duplication. Return the committed receipt and let search report its real degraded/unavailable state. A lost response can be recovered only with the same request key, not a new transfer.

## Replication boundary

Use unchanged Save/Delete event formats so the installed local replica can consume events without a local binary upgrade. Do not add a Transfer mutation operation or schema migration. Cloud commit is atomic; a replica can receive destination Save and source Delete in different batches. Concurrent offline edits can still create retained conflicts. Do not promise universal atomic visibility, automatically resolve branches or hide AR-001. Replayed receipts describe historical commit, not current remote state.

## Tech stack and structure

Use native Rust 1.100/edition 2024, DuckDB `=1.20001.0`, UUID `=1.18.1`, chrono, serde and existing hashing/authorization dependencies. DTOs belong in `src/domain.rs`, validation/orchestration in `src/memory_service.rs`, transaction-aware helpers and projection integration in `src/store.rs`, and private HTTP wiring in `src/braindump_api.rs`. Temporary-store and fault tests live in the native modules' test sections, respecting the existing binary-crate layout.

## Commands and code style

Future commands from repository root; transfer-specific tests are proposed and have not run.

```sh
cargo fmt --all -- --check
cargo check --locked --all-targets
cargo test --locked transfer_
cargo test --locked --all-targets
cargo clippy --locked --all-targets --all-features -- -D warnings
```

Use existing validation/error helpers and explicit transaction ownership. Example style:

```rust
fn transfer_identity(id: &str, revision: i64) -> Result<(String, i64), AppError> {
    Ok((validate_uuid(id, "memory_id")?, validate_revision(revision)?))
}
```

## Testing strategy and success criteria

Use synthetic owners/namespaces, temporary DuckDB files and deterministic fault seams. Cover wrong client, missing scopes, denied source/destination, cross-owner isolation, wrong namespace, stale/deleted/expired/conflicted sources and validation limits with zero side effects.

Verify preserved fields and fresh identity, same-namespace copy, explicit move confirmation, quota-neutral move and copy rejection at quota. Concurrent same-key requests must produce exactly one result; changed fingerprints fail. Retry after source/destination changes, process restart, response loss and event-log compaction without creating or resurrecting memories.

Inject faults during destination, ledger, tombstone, event/sequence writes and commit; all precommit state must roll back. Postcommit projection/response faults retain committed replay safety. Legacy Memory ledger and Save/Delete fixtures deserialize unchanged. Split-batch and concurrent offline edit tests demonstrate honest eventual/conflict behavior, not a new resolution policy.

Success means these authorization, atomicity, replay, quota and compatibility invariants are evidenced before live release. Real-memory transfers are never used as test fixtures.

## Boundaries and remaining verification

**Always:** enforce both namespaces, revision and source conflict checks; retain one transaction and compatible ledger/events; distinguish committed receipt from current state.

**Ask first:** new persistence tables, receipt GC, new replication operations, recovery queues or bulk transfer.

**Never:** compose copy/delete HTTP calls, silently overwrite, delete on partial failure, add standalone deletion or claim distributed atomicity.

Identify existing transaction helper extraction and projection/fault test seams in the implementation plan. No application code, transfer or deployment has been performed.

# Spec: Namespace-aware memory catalog

**Module ID:** `memory-catalog`  
**Depends on:** existing AgentRecall authorization, MemoryService and Store  
**Status:** approved by the user on 28 November 2026 at 10:08:36 CET  
**Scope:** [approved BrainDump capability map](CAPABILITIES-braindump.md)

## Objective

Provide structured browsing, authorized namespace discovery, detail retrieval and revision-aware edits for BrainDump. Catalog operations use the existing canonical memory service; they do not establish a second database, add public administrative access or change existing MCP behavior. Namespace permissions come from the authenticated credential, not UI filtering.

## API and authorization

Proposed native routes are `GET /_internal/braindump/namespaces` and `POST /_internal/braindump/catalog`, `/get`, `/update`. They are disabled unless `AGENTRECALL_BRAINDUMP_API_ENABLED=true` and are never publicly ingressed. Require a valid bearer for the configured dedicated client `braindump-operator`; other valid MCP clients do not gain this private API. Owner derives solely from AuthContext. Reads require `memory:read`; updates require `memory:write`. Exact namespace allowlists remain authoritative.

Namespace discovery returns `{namespaces:[{name,active_count,conflict_count}]}`, sorted by name, for every authorized namespace, including empty ones. Count only this owner's live, nonexpired memories. Unresolved-conflict counts include conflicts associated with deleted canonical records so a move cannot hide a conflict warning. Never discover other owners or unallowed namespace names.

Catalog input is `{namespace,limit?,cursor?,kinds?,tags_any?}`. Namespace is explicit and normalized. Limit defaults to 50 and is 1–100. Kinds use the seven existing enum values and set semantics. Supplied tags contain 1–20 normalized values with OR semantics. Return `{items:[{memory,has_unresolved_conflict}],next_cursor,total_count}`. Only live, nonexpired records qualify. Total count uses the exact same owner, namespace and filters, independently of pagination. Order by updated timestamp descending, then ID ascending.

Use signed keyset cursors with one-hour expiry, bound to owner, client, namespace, normalized filters, limit and sort. Reject expired, malformed, tampered or mismatched cursors safely. Ordering is deterministic for unchanged data; changes between pages can change membership, so this is not a snapshot-isolation promise. Keep existing signing-key rotation support and legacy search cursors unchanged.

Detail input reuses GetInput; BrainDump explicitly sends the selected namespace. Return `{memory:Memory|null,has_unresolved_conflict:boolean}`. A scoped missing/deleted/expired record returns null; do not disclose an unauthorized record through conflict metadata. Update input is `{namespace,patch:UpdateInput}`. Check owner, selected namespace, ID, current revision and unresolved conflicts. Return `{memory:Memory,updated:boolean,has_unresolved_conflict:false}` after a successful canonical update. A namespace change is a transfer, not an ordinary patch.

## Field and HTTP rules

Reuse native validation: trimmed content 1–8,000 Unicode characters; title at most 200; at most 20 tags normalized to 1–64 characters; finite confidence/importance from 0 to 1; future RFC3339 expiry or explicit clear; positive expected revision. Omitted fields preserve values, null clears title/expiry, and an empty tag array clears tags. Identity, creation timestamp, source client, provenance and revision are not freely editable fields. Preserve existing subject-tag and provenance policies.

Use a 64 KiB body limit, existing bearer rate limiting and bounded in-flight admission. Offload synchronous store work through `spawn_blocking`. This protects new handlers without claiming to fix all AR-017 responsiveness issues. Return `{error:{code,message,field?,current_revision?}}`: validation 400, auth/scope 401/403, missing update target 404, revision/replication conflict 409, quota 429 and unavailable storage 503. No SQL, tokens or memory text in diagnostic logs. Namespace enumeration and mutations do not accept body-supplied owner, upstream URL or SQL.

## Tech stack and structure

Use the root Rust 1.100/edition 2024 crate and its locked Axum, serde, Tokio, DuckDB and signing dependencies. Add a focused `src/braindump_api.rs` for shared private HTTP wiring. Keep DTOs in `src/domain.rs`, service validation in `src/memory_service.rs`, and canonical catalog/conflict queries in `src/store.rs`. `src/http_server.rs`, `src/main.rs` and `src/config.rs` supply routing and feature configuration. Exact helper extraction can be refined in the implementation plan; no migration or extra runtime dependency is proposed.

## Commands and code style

Run from repository root after implementation approval. The catalog test filter is proposed, not an existing or executed test suite.

```sh
cargo fmt --all -- --check
cargo check --locked --all-targets
cargo test --locked catalog_
cargo test --locked --all-targets
cargo clippy --locked --all-targets --all-features -- -D warnings
```

Use existing explicit errors and normalization helpers. Example style:

```rust
fn selected_namespace(auth: &AuthContext, value: &str) -> Result<String, AppError> {
    let namespace = normalize_namespace(Some(value))?;
    if !auth.allows_namespace(&namespace) {
        return Err(AppError::Forbidden);
    }
    Ok(namespace)
}
```

## Testing strategy and success criteria

Use temporary stores, synthetic owners/namespaces and controlled timestamps. Cover empty authorized namespaces, discovery sorting, active/conflict counts, tag OR filters, count/page parity, expiry exclusion, deterministic tie ordering and cursor expiry/tampering/binding. Verify dirty data across pages is not falsely described as a stable snapshot.

Exercise each field's validation and omitted/null/empty distinctions, Unicode boundaries, wrong selected namespace, stale revision, missing record and unresolved conflict. Handler tests cover feature-off behavior, wrong client despite valid bearer, missing scopes, request limit and safe status/error mapping. Existing MCP/get/update behavior and default search cursor fixtures remain compatible.

Success means all API shapes and scope rules above are implemented and evidenced, counts match catalog eligibility, signed pagination works for unchanged data, revisions prevent lost updates, and no unallowed namespace or owner data appears.

## Boundaries and remaining verification

**Always:** enforce owner/client/scope/namespace on the server, retain canonical validation, surface conflicts and preserve old MCP/replication contracts.

**Ask first:** changes to field policy, cursor compatibility, allowlist semantics, response shapes or persistence schema.

**Never:** mutate namespace through update, introduce standalone deletion, reveal unallowed records or resolve conflicts automatically. Search and transfer belong to their separate provider specs.

Verify the narrowest existing conflict-query and cursor-signing seams before implementation. These are code-level questions, not reasons to reopen the approved product scope. Nothing in this document claims implementation, tests or deployment has occurred.

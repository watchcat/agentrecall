# Spec: Explicit memory search modes

**Module ID:** `memory-search`  
**Depends on:** existing authorization, MemoryService, Store and embedding pipeline  
**Status:** approved by the user on 28 November 2026 at 10:08:36 CET  
**Scope:** [approved BrainDump capability map](CAPABILITIES-braindump.md)

## Objective

Allow BrainDump to choose lexical, semantic or hybrid search within the selected authorized namespace. Preserve automatic search behavior for existing MCP clients and reuse the existing in-process BGE-M3 model and scoped HNSW/exact fallback. A lexical result must never be presented as semantic success.

## API contract

Add optional `mode` to SearchInput: `lexical`, `semantic` or `hybrid`; extend SearchMode with Semantic. Omission retains current automatic behavior. The five MCP tools remain five; only memory_search receives the optional input extension. The proposed private REST route is `POST /_internal/braindump/search`, using the feature gate, dedicated bearer client, read scope, request admission and safe error envelope defined in [memory-catalog](SPEC-memory-catalog.md).

Preserve query length 1–2,000 characters, default limit 8 and range 1–20, namespace/kind/tag filters, expired-record exclusion and signed search pagination. The authenticated owner and exact namespace allowlist constrain both lexical and vector candidates before returning results. Never permit another owner or similarly prefixed namespace to enter the response.

Output remains `{results,next_cursor,search_mode}` with optional `degraded_reason` for explicit-mode degradation. Each result preserves the existing flattened Memory fields alongside relevance and match_reason; do not invent a nested Memory result. Omit degraded_reason from legacy/omitted-mode responses so their JSON shape is unchanged.

## Mode semantics and compatibility

Lexical mode performs lexical retrieval only and never calls the embedding provider. Reuse canonical lexical matching plus available FTS/BM25; failure of the optional FTS aid retains the established canonical lexical fallback.

Semantic mode ranks eligible vector scores only, with no lexical contribution or lexical-only candidate substitution. Preserve the current cosine eligibility threshold of 0.15, scoped HNSW/exact fallback and deterministic tie-breaking. A missing/failed semantic backend or query embedding produces `503 semantic_unavailable`, not lexical results labeled semantic. An empty valid result set is distinct from backend failure.

Hybrid retains existing combination behavior: 0.35 lexical plus 0.65 semantic when both exist, with existing single-channel cases and tie-breaking. If semantic processing is unavailable, explicit hybrid may return actual `search_mode: lexical` and a clear nonsecret degradation reason. Model or scoring-policy changes require separate approval.

For omitted mode, preserve the exact old cursor digest construction and signing validation so unexpired predeployment cursors still work. Explicit-mode cursors incorporate requested mode as well as the existing owner/client/namespace/query/limit/filter bindings. They cannot cross modes or namespaces. Do not normalize omission into explicit hybrid and accidentally change old digests.

FTS/vector refresh follows canonical creates, edits, expiry and tombstones, including both namespaces touched by transfer. Derived projection failure does not roll back a committed mutation. Preserve current rebuild/exact-fallback mechanisms, accurately reporting degraded search instead of treating an unavailable vector projection as semantic success.

## Tech stack and structure

Use existing Rust 1.100/edition 2024 and locked serde/schema, FastEmbed, DuckDB and other native dependencies. DTO changes belong in `src/domain.rs`; mode validation, embedding selection and cursor compatibility in `src/memory_service.rs`; candidate isolation/ranking/index integration in `src/store.rs`. Private route wiring uses `src/braindump_api.rs`. No migration, external embedding service, second model or companion-side inference is proposed.

## Commands and code style

Commands run from repository root after implementation approval. The search-mode test names are proposed; none of these checks is claimed to have run for this feature.

```sh
cargo fmt --all -- --check
cargo check --locked --all-targets
cargo test --locked search_mode_
cargo test --locked --all-targets
cargo clippy --locked --all-targets --all-features -- -D warnings
```

Use typed enums rather than arbitrary strings throughout dispatch. Example type style:

```rust
#[derive(Debug, Clone, Copy, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum SearchMode {
    Hybrid,
    Lexical,
    Semantic,
}
```

## Testing strategy and success criteria

Use temporary stores and deterministic embedding fakes without model downloads. Instrument embedding calls to prove lexical mode makes none. Include lexical-only, semantic-only and mixed candidates to verify each mode's eligibility, scoring and current tie behavior. Exercise semantic failure, hybrid degradation, valid empty results and optional FTS/HNSW fallback independently.

Capture the current omitted-mode JSON and cursor-digest fixtures before changing code; new code must accept their unexpired cursors and preserve default behavior. Test explicit-mode cursor binding, tampering, expiry, owner/client/namespace/filter changes, query limits and unknown modes.

Test creates, content/title/tag edits, deletion, expiry and transfers so stale terms, tags or source-namespace vectors are not returned. Verify another owner's records and unauthorized namespaces never leak through either channel. Projection faults leave canonical writes intact and produce truthful search behavior.

Success means mode isolation, no lexical embedding, explicit semantic failure, honest hybrid degradation, legacy cursor/JSON compatibility and correct filtered post-mutation retrieval are demonstrated by offline tests and the later controlled release acceptance.

## Boundaries and remaining verification

**Always:** reuse the existing model/index, enforce owner/namespace/filter scope, preserve legacy defaults and report the actual search mode.

**Ask first:** ranking weights, threshold, model/index architecture, query policy, default mode or cursor compatibility changes.

**Never:** silently substitute lexical for explicit semantic, add a schema/model/service, broaden namespaces, or claim these changes fix unresolved concurrent conflict or sustained-load gates.

Determine the narrowest separable Store ranking helpers and existing projection-failure test seams in the implementation plan. No implementation, feature test run or rollout has occurred.

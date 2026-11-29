# Implementation Plan — Explicit memory search modes

**Module ID:** `memory-search`  
**Status:** Approved by the user on 28 November 2026 at 10:17:37 CET  
**Approved specification:** [Memory search](../../SPEC-memory-search.md)

## Ordered implementation stages

| Stage | Planned work and concrete seams | Dependency / gate |
| --- | --- | --- |
| 1. Capture compatibility baseline | In colocated `src/memory_service.rs` tests, capture current omitted-mode serialized SearchOutput and cursor digest/signature fixtures before altering behavior. Keep fixtures in the native test module, not a new crate target. | After plan/checklist approval; baseline characterizes the existing contract before production changes. |
| 2. Add typed API shape | In `src/domain.rs`, add optional SearchInput.mode, lowercase SearchMode::Semantic and optional SearchOutput.degraded_reason, absent when unused. Preserve five MCP tools and flattened MemoryResult; `src/mcp_server.rs` is a schema/dispatch verification seam, not a new tool. | Baseline fixtures; omitted mode serializes identically. |
| 3. Separate mode selection and cursors | In `src/memory_service.rs`, dispatch by typed mode, retain original digest/signature validation for omission, and bind explicit-mode cursors to requested mode plus existing filters/identity. Select embeddings only for semantic/hybrid; distinguish provider/backend failure from valid empty results. | Typed shape; coordinate Store signatures. |
| 4. Isolate Store channels and outcomes | In `src/store.rs`, factor the narrowest candidate/ranking helpers around canonical lexical/FTS and scoped vector/HNSW/exact paths. Implement lexical-only, vector-only semantic with current 0.15 threshold, and unchanged 0.35/0.65 hybrid combination/ties. Scope owner/namespace/filters before either channel contributes. FTS failure keeps canonical fallback; semantic unavailability errors; hybrid may report lexical plus a nonsecret reason. Preserve mutation projection behavior. | Agreed service/Store seams; no model, threshold or scoring-policy changes. |
| 5. Integrate and verify | Parent serially reconciles shared edits, private route integration and MCP compatibility, runs offline tests and records actual evidence. Private route/admission primitives are coordinated with the catalog module, not independently redefined. | Previous stages; provider integration checkpoint. |

## Ownership and coordination

Domain, service and Store edits overlap catalog and later transfer; the parent integrator owns serialization. Reasoning can be parallel, but no concurrent MiniMax coding workers or overlapping autonomous source edits are proposed. Future coding uses the existing single-worker, tool-free wrapper for bounded drafts; Manus reviews, applies allowed changes and tests them.

`src/embedding.rs` supplies existing provider seams for counting/failure fakes; no model change. Keep tests colocated because the package has no library entry point. No migration, new model/service, external inference or credential changes.

## Risks and mitigation

The main risk is changing omitted-mode cursor digests or JSON: capture old fixtures and retain a separate legacy path. Apply authorization before candidate merging, not after; test exact namespace matching rather than prefixes, owner isolation, filters, expiry and ties.

Use deterministic counting/failing embeddings to prove lexical makes zero embedding calls, semantic returns honest 503 rather than lexical substitution, and hybrid degradation differs from a valid empty result. Projection faults remain derived-state failures, not canonical write rollback. Tests for creates/edits/deletes/expiry/transfers must eliminate stale source-namespace retrieval.

## Planned verification and evidence gates

Host Rust/Cargo is 1.97.1; the project requires 1.100. Verify a source-only Linux AMD64 Rust/Cargo 1.100 environment and native/lint prerequisites before Cargo checks; no arbitrary host installation or whole-private-worktree mount. Future commands from its sanitized repository root:

```sh
cargo fmt --all -- --check
cargo check --locked --all-targets
cargo test --locked search_mode_
cargo test --locked --all-targets
cargo clippy --locked --all-targets --all-features -- -D warnings
```

Pass requires clean checks plus legacy JSON/cursor fixtures, query/unknown-mode validation, explicit cursor mode/identity/filter/tamper/expiry binding, lexical zero embedding, vector-only semantic eligibility and failure versus empty, hybrid ranking/degradation, deterministic ties, FTS/HNSW fallback and filtered post-mutation isolation. Failure to retain the legacy contract blocks integration.

All commands/files are future work; no feature tests, build, coding request, deployment or publication has occurred. The plan is approved; the final task checklist is the next gate.

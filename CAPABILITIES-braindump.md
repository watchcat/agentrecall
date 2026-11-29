# Capability Map: BrainDump

Status: revised scope approved by the user on 28 November 2026 at 09:53:55 CET; all five specifications approved at 10:08:36 CET; all five implementation plans and their overview approved at 10:17:37 CET; final checklist approved and implementation authorized at 10:28:22 CET. Local runtime verification is in progress; live rollout and publication have not begun.

BrainDump is a structured browser editor for the existing AgentRecall cloud memory. The user requested a Rust web application that can show, change, duplicate and tag memory items, perform lexical and semantic search, run on the existing Contabo k3s cluster under `memory.all-your-base.net`, and publish its source on GitHub. The scope now also includes choosing a namespace in the web UI and copying or moving memory items between namespaces.

## Approved modules

| Module id | Responsibility | Depends on |
| --- | --- | --- |
| memory-catalog | Extend the native AgentRecall service with authenticated, owner/namespace-scoped catalog browsing, pagination, metadata filters and discovery of authorized namespaces, including empty ones. Reuse canonical get/save/update behavior for editing and tags, including optimistic revisions and idempotent creation. | Existing AgentRecall authorization, MemoryService and Store |
| memory-search | Add explicit lexical, semantic and hybrid request modes using the existing search pipeline and embedding model. Scope queries and cursors to the selected authorized namespace. Preserve the current default behavior for existing MCP clients; accurately report unavailable/degraded semantic search. | Existing AgentRecall authorization and search pipeline |
| memory-transfer | Service-side same-owner copy and move operations with explicit source and destination namespaces, source revision checks, authorization for both namespaces, idempotent retries and failure safety. Copies create a new destination record; moves create the destination record and tombstone the source atomically on the cloud replica. | memory-catalog |
| braindump-web | A lightweight Rust/Axum companion with a protected single-owner login, namespace selector, structured memory list and detail editor, tag and kind navigation, same-namespace duplication, cross-namespace copy/move actions, search-mode selection and clear save/conflict feedback. Keep the upstream memory credential server-side. | memory-catalog, memory-search, memory-transfer |
| braindump-release | Reproducible builds, tests, container and k3s deployment, narrow network access, HTTPS ingress, operational documentation and source publication to the approved GitHub destination. | braindump-web |

Build order: memory-catalog and memory-search → memory-transfer → braindump-web → braindump-release. The catalog and search extensions can be drafted independently but must be integrated and checked together.

Module boundaries, specifications, implementation plans and the final checklist are approved. Local implementation/testing is authorized; operational rollout/publication checkpoints occur after implementation evidence is available.

## Module specification index

| Module | Specification | Status |
| --- | --- | --- |
| memory-catalog | [Namespace-aware browsing and editing](SPEC-memory-catalog.md) | Approved |
| memory-search | [Explicit lexical, semantic and hybrid search](SPEC-memory-search.md) | Approved |
| memory-transfer | [Atomic cloud copy/move and replay safety](SPEC-memory-transfer.md) | Approved |
| braindump-web | [Private Rust web editor and secure sessions](SPEC-braindump-web.md) | Approved |
| braindump-release | [k3s release, recovery and GitHub publication](SPEC-braindump-release.md) | Approved |

The specifications define interfaces, validation, testing and release boundaries. Example feature commands and files are proposed, not implemented or verified. The read-only existing semantic deployment check passed on 28 November 2026; this is baseline health evidence, not a BrainDump feature acceptance result.

## Implementation-plan index

The approved [integration overview](tasks/braindump/plan.md) records dependencies, shared-file serialization, local MiniMax coding with Manus review, compiler prerequisites and later release gates. All five module plans are approved.

| Module | Implementation plan | Status |
| --- | --- | --- |
| memory-catalog | [Catalog plan](tasks/braindump/PLAN-memory-catalog.md) | Approved |
| memory-search | [Search plan](tasks/braindump/PLAN-memory-search.md) | Approved |
| memory-transfer | [Transfer plan](tasks/braindump/PLAN-memory-transfer.md) | Approved |
| braindump-web | [Web-editor plan](tasks/braindump/PLAN-braindump-web.md) | Approved |
| braindump-release | [Release plan](tasks/braindump/PLAN-braindump-release.md) | Approved |

BrainDump planning stays under tasks/braindump/ to preserve historical tasks/plan.md and tasks/todo.md. The local shell reports Rust/Cargo 1.97.1 while the project requires 1.100; compatible source-only container verification is a prerequisite, not a reason to downgrade the project or upgrade the global host toolchain.

## Final task checklist

The approved [implementation checklist](tasks/braindump/todo.md) contains dependency-ordered bounded source assignments, coding/review ownership, acceptance criteria and verification commands, with actual progress recorded there. MiniMax drafts code one task at a time; Manus reviews, integrates, fixes and verifies. Later release gates preserve the existing deployment, credentials, data/cache, replication and Scout.

## Approved scope assumptions

The deployment target is the user's existing Contabo k3s cluster, not Manus-managed application hosting. Development stays in the selected local repository. The proposed companion source lives under `apps/braindump/`, with service extensions in the existing native Rust modules. The proposed GitHub destination is the existing `watchcat/agentrecall` repository, not a new repository.

The proposed browser URL is `https://memory.all-your-base.net/braindump/`. Existing exact `/mcp` and `/_internal/replication/exchange` routes keep their current authentication and behavior. New service-side catalog/search/transfer endpoints remain internal to the cluster; the browser uses the authenticated BrainDump companion.

The first version is private to owner `jacob` and supports choosing among explicitly authorized namespaces. The initial operator allowlist is proposed as `shared` and `hermes`; the UI and API must not hardcode a shared-only restriction. Additional namespaces can be configured in the operator's allowlist without exposing another owner's data. The UI does not grant itself new namespace permissions. A dedicated BrainDump client credential provides separate audit/revocation identity and the read/write/delete scopes needed for confirmed moves. Cue, Hermes, replication and router credentials remain unchanged. The login secret and upstream credential are stored privately, never in browser bundles or GitHub.

The user interface is organized around a namespace and filter/navigation sidebar, a paginated memory list and a selected-item editor. Browsing, search, filters, counts, selection and writes apply to the selected namespace. Switching namespaces must not silently discard unsaved edits or apply an old selection/draft to the new namespace. Copy/move actions include a destination picker showing only authorized namespaces and an explicit source → destination summary.

The editor exposes title, content, kind, tags, confidence, importance and expiry where supported; IDs, source provenance, timestamps and revisions are shown as metadata rather than silently rewritten. Existing backend validation remains authoritative. Same-namespace duplication and cross-namespace copying create a new ID/revision while retaining content and permitted metadata; they do not clone identity, revision history or original creation/source identity. Existing destination items are never overwritten by an implicit title/content match.

A copy leaves the source unchanged. A move creates a new destination ID and tombstones the original source ID in one canonical cloud transaction. It requires confirmation and the current source revision. A stale/conflicted source, unauthorized destination, quota/validation error or transaction failure must not delete the source or leave a committed destination-only partial move. Retrying the same operation must not create extra copies or repeat deletion. The transaction produces ordinary save/delete replication events; no raw namespace-column mutation or new cross-replica transaction protocol is assumed.

Lexical search uses lexical matching only; semantic search uses vector relevance only; hybrid combines both. An unavailable semantic backend is visibly reported rather than presenting lexical results as semantic results. Existing MCP requests without an explicit mode retain their current behavior.

## Safety and scope boundaries

AgentRecall remains the sole writer of the cloud DuckDB file. BrainDump has no database PVC mount and no separate embedding model. Its edits and transfers go through the native memory service and normal event replication, so Hermes eventually receives changes when online. Cloud transaction atomicity does not mean a move is observed atomically by every replica; retained save/delete events converge through the existing replication mechanism. Concurrent offline edits can still produce replication conflicts, which must be surfaced rather than hidden.

Edits and transfers use the current expected revision. Conflicts are surfaced without automatic overwrite or resolution; the unresolved AR-001 concurrent-resolution defect is not being fixed or hidden by this application. Move-related source deletion is explicitly in scope; a separate unrestricted delete action is not implied.

Browsing and operations are authorization-scoped on the server, not merely filtered by the UI. Login uses secure sessions with CSRF/origin protections, escaped memory content, bounded requests and rate limits. No raw memory contents or credentials are placed in public screenshots, examples, build output, test fixtures or GitHub commits. Live mutation checks use only uniquely identified synthetic records and leave real memories untouched.

Existing cloud identities, memory history, PVCs, model cache, local replication pairing, Scout deployment and unrelated untracked repository work are preserved. Deployment of the service extensions will require a deliberate native image rollout; an operational preflight, recovery baseline and rollback procedure belong in the module specification and plan. The known native float32 backup-validation false positive must not be bypassed by editing history or falsely reporting a successful validator run.

Bulk/multi-selection transfer, public/multi-user memory access, automatic conflict resolution, autonomous retagging, free-form graph relationships, cross-owner transfer, browser-side permission grants and a new persistent memory store are outside the first version. The initial operations are namespace switching, browsing, editing, duplication, tagging, per-item copy/move and search. Batch transfer or standalone destructive management can be added if explicitly requested.

## Current evidence

`src/domain.rs` has structured memory fields and revision-aware update/save contracts, but search input has no requested mode and search output only identifies lexical or hybrid behavior. `src/memory_service.rs` requires a nonempty search query and has no browse or transfer operation. Existing update input cannot change a memory's namespace, so a move requires an explicit service/store operation rather than a web-only patch. `src/auth.rs` uses an exact namespace allowlist; discovering or selecting a namespace cannot bypass it. `src/store.rs` currently combines lexical and vector relevance. The existing HTTP service exposes MCP and private replication, not a browser catalog API. Current k3s network policy admits Traefik and denies application egress; any BrainDump access must be deliberately narrowed to the required service connection rather than broadly opening networking.

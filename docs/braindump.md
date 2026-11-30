# BrainDump Web Companion

BrainDump (`apps/braindump`) is an independent, private Rust/Axum web companion for AgentRecall. It provides structural namespace browsing, revision-checked editing, tags, in-namespace duplication, explicit lexical/semantic/hybrid search, and per-item cross-namespace copy and move without mounting or opening the canonical DuckDB file.

## Architecture and boundary

BrainDump runs as a separate stateless binary with its own `Cargo.toml` and `Cargo.lock`. It does not depend on DuckDB, FastEmbed, ONNX Runtime, or the MCP SDK, and it never mounts `PVC/agentrecall-data` or `PVC/agentrecall-models`.

```mermaid
flowchart LR
    Browser["Operator Browser<br/>https://memory.all-your-base.net/braindump/"] -->|"HTTPS · Cookie + X-CSRF-Token + Origin"| Companion["BrainDump companion<br/>apps/braindump · :8080"]
    Companion -->|"ClusterIP HTTP · Bearer braindump-operator"| Native["Native AgentRecall service<br/>/_internal/braindump/* · :8789"]
    Native --> DB[("Canonical DuckDB<br/>PVC/agentrecall-data")]
```

- **Public routes (Traefik HTTPS only):**
  - `GET /braindump` (308 redirect to `/braindump/`)
  - `GET /braindump/` and `/braindump/static/*` (embedded self-hosted HTML, CSS, ES modules, Inter font, SVG icons, and license notices)
  - `POST /braindump/api/login`, `GET /braindump/api/session`, `POST /braindump/api/logout`
  - `GET /braindump/api/namespaces`, `POST /braindump/api/{catalog,get,update,search,transfer}`
  - `GET /braindump/api/replication` — replication log for the top-bar status button and log window (counts and replica IDs only, no memory content)
- **Private probes and upstream routes (never routed publicly):**
  - Companion probe `GET /healthz` on container port `8080`
  - Native opt-in endpoints `POST /_internal/braindump/{namespaces,catalog,get,update,search,transfer}` and `GET /_internal/braindump/replication` on container port `8789`, gated by `AGENTRECALL_BRAINDUMP_API_ENABLED=true` and requiring the dedicated `braindump-operator` bearer credential

## Authentication and browser security

- **Operator login secret:** `BRAINDUMP_LOGIN_SECRET` must decode to at least 256 bits (32+ bytes in hex or base64/base64url) with high byte diversity and no placeholder words. Login verifies the submitted secret in constant time against a SHA-256 digest and enforces per-peer failed-attempt throttling (`429 Too Many Requests` with `Retry-After`).
- **Bounded in-memory sessions:** Up to 64 active sessions are stored in memory with an 8-hour absolute TTL (`28800` seconds). Restarting the companion clears all active sessions.
- **Cookie and CSRF contract:** The session cookie `__Host-braindump_session` (or `braindump_session` only when `BRAINDUMP_DEV_INSECURE_COOKIE=true` on a loopback bind) is set with `HttpOnly; Secure; SameSite=Strict; Path=/braindump/; Max-Age=28800`. Every authenticated `POST` requires both an exact `Origin` match against `BRAINDUMP_PUBLIC_ORIGIN` and a constant-time `X-CSRF-Token` header match.
- **Self-only headers and zero browser persistence:** Every response includes `Cache-Control: no-store`, `X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY`, `Referrer-Policy: no-referrer`, and `Content-Security-Policy: default-src 'none'; script-src 'self'; style-src 'self'; font-src 'self'; img-src 'self'; connect-src 'self'; base-uri 'none'; form-action 'self'; frame-ancestors 'none'`. The frontend ES modules (`static/js/state.mjs`, `static/js/app.mjs`) keep all state in memory and never write to `localStorage`, `sessionStorage`, or `IndexedDB`.

## Structural browsing, editing, search, and transfer

1. **Authorized namespaces and conflict badges:** The left rail lists only namespaces authorized for `braindump-operator` (initial cloud configuration: `shared` and `hermes`), displaying each namespace's canonical `active_count` and unresolved `conflict_count`.
2. **Scoped catalog and keyset pagination:** When the search box is empty, BrainDump lists canonical active memories in the selected namespace ordered by `(updated_at DESC, id DESC)` using HMAC-signed keyset cursors bound to the owner, namespace, and filter fingerprint.
3. **Explicit search modes (`lexical`, `semantic`, `hybrid`):**
   - `lexical` runs only the lexical retrieval channel and never invokes the embedding provider.
   - `semantic` runs only the vector retrieval channel and returns `503 semantic_search_unavailable` with an honest banner if no embedding adapter is configured, rather than silently substituting lexical results.
   - `hybrid` fuses lexical and semantic channels and reports `effective_mode: "lexical"` with `degraded: true` and `degraded_reason: "embedding_provider_unavailable"` if embeddings are unavailable.
   - Existing MCP `memory_search` callers that omit `mode` retain their legacy behavior and legacy cursor format.
4. **Revision-checked editing and 3-state patch semantics:**
   - Detail view loads the selected memory's current `revision` and `has_unresolved_conflict` indicator.
   - Nullable fields (`title`, `expires_at`) use explicit 3-state semantics: omitted from JSON keeps the stored value, `null` clears it, and a non-empty string sets it.
   - Unsaved draft changes trigger a dirty-state guard (`Save`, `Discard`, or `Cancel`) before switching namespaces, selecting another item, or opening a transfer dialog.
   - A `409 revision_conflict` preserves the operator's dirty draft alongside a conflict banner and allows inspecting the newer server record before deciding whether to discard the draft.
5. **Duplication and cross-namespace copy/move:**
   - **Duplicate** copies a clean saved record within the same namespace under a newly allocated memory ID (`revision = 1`).
   - **Copy** creates a new memory ID in a different authorized destination namespace while leaving the source record untouched.
   - **Move** atomically creates the destination record and tombstones the source record in one DuckDB transaction, recording the operation in `memory_transfer_ledger` keyed by `(owner_id, client_request_id)`. It requires an explicit operator acknowledgement that a new destination ID is allocated and the source record is deleted.
   - If a transfer request hits a transport failure or `504 mutation_timeout_uncertain`, the dialog stays locked to the same `client_request_id` and parameters so a retry replays idempotently against `memory_transfer_ledger`. On a replayed receipt (`replayed: true`), the UI fetches fresh current detail from the destination namespace rather than displaying historical receipt fields as live state.

## Kubernetes staging, deployment, and rollback

Configure the following private keys in the mode-`0600` repository-root `.env` (never committed):

```ini
AGENTRECALL_WITH_BRAINDUMP=true
AGENTRECALL_BRAINDUMP_IMAGE=braindump:<unique-tag>
AGENTRECALL_BRAINDUMP_IMAGE_CONFIG_DIGEST=sha256:<64-hex-cri-config-digest>
AGENTRECALL_BRAINDUMP_MCP_TOKEN=<at-least-32-printable-ascii-chars-distinct-from-all-other-tokens>
AGENTRECALL_BRAINDUMP_LOGIN_SECRET=<64-hex-or-43-base64-chars-representing-32-random-bytes>
AGENTRECALL_BRAINDUMP_OWNER_ID=jacob
AGENTRECALL_BRAINDUMP_CLIENT_ID=braindump-operator
AGENTRECALL_BRAINDUMP_NAMESPACES=hermes,shared
# Optional when upgrading the native runtime image while reusing the existing semantic model cache contract:
AGENTRECALL_MODEL_IMAGE=agentrecall:<provisioned-model-image-tag>
AGENTRECALL_MODEL_IMAGE_CONFIG_DIGEST=sha256:<64-hex-cri-config-digest>
```

### Offline plan, image-only staging, rollout, and live check

```bash
./deploy-k8s.sh --profile semantic --with-braindump --dry-run
./deploy-k8s.sh --profile semantic --with-braindump --stage-images
./deploy-k8s.sh --profile semantic --with-braindump
./deploy-k8s.sh --profile semantic --with-braindump --check
```

- `--stage-images` builds and imports absent native/companion Linux AMD64 images from allowlisted temporary build contexts and, when `AGENTRECALL_MODEL_IMAGE` differs from `AGENTRECALL_IMAGE`, runs a read-only denied-egress `--probe-offline` smoke Job for the new native image against the pinned model cache. It never mutates the live Deployment, Secrets, Ingress, or database.
- Rollout additively patches `Secret/agentrecall-runtime` (`data.tokens.json` only) to append `braindump-operator` while preserving every prior credential record, `cursor-key`, and the Secret's Kubernetes `metadata.uid`. Once BrainDump is deployed, later `deploy-k8s.sh` runs without `--with-braindump` refuse implicit removal rather than silently stripping the companion or its operator credential.

### Rollback

Because BrainDump adds no destructive schema change (`0004_memory_transfer_ledger.sql` is an additive table ignored by earlier binaries), rollback to the prior native image tag preserves the canonical database PVC and existing credentials:

1. Point `AGENTRECALL_IMAGE` (and `AGENTRECALL_IMAGE_CONFIG_DIGEST`) back to the retained prior native tag if reverting the native image, or remove `/braindump` routes only through an explicit reviewed operation.
2. Verify that the prior binary opens the canonical DuckDB file cleanly and passes `./deploy-k8s.sh --profile semantic --check`.

## Known limitations

- **No conflict-resolution UI (AR-001):** BrainDump displays per-namespace conflict counts and per-record unresolved conflict badges, but concurrent conflict resolution remains tracked separately under AR-001.
- **Native backup float32 validator false positive:** Stopped-writer byte backups remain the required cold baseline; native logical backup verification can reject valid history due to float32 serialization precision.
- **No standalone delete or bulk multi-item transfers in v1:** Source deletion occurs only as part of an explicitly confirmed single-item Move operation.

# Spec: BrainDump k3s and GitHub release

**Module ID:** `braindump-release`  
**Depends on:** [braindump-web](SPEC-braindump-web.md), including its provider dependencies  
**Status:** approved by the user on 28 November 2026 at 10:08:36 CET  
**Scope:** [approved capability map](CAPABILITIES-braindump.md)

## Objective

Package the native service extensions and lightweight companion as two AMD64 images, deploy safely to the existing Contabo k3s cluster and publish reviewed source/docs to `watchcat/agentrecall`. Browser URL is `https://memory.all-your-base.net/braindump/`. Existing exact MCP/replication endpoints, data history, identities, credentials and model cache remain intact.

## Build and command contract

Use locked Rust 1.100 dependencies and the existing native `poc/native-container/Dockerfile`, with a separate `apps/braindump/Dockerfile`. Build contexts contain only allowlisted source, manifests, locks, migrations where required and public assets. No private .env, snapshots, credential files, historical drafts or surrounding repository directories enter either image context. Use unique immutable tags/config digests, never overwrite an existing tag.

The existing script rejects semantic build/import flags; its lexical `--build` also rolls out lexical. Therefore it must not be used to stage this release. Add explicit image-only staging and BrainDump integration. Proposed future commands below DO NOT exist yet:

```sh
./deploy-k8s.sh --profile semantic --with-braindump --dry-run
./deploy-k8s.sh --profile semantic --with-braindump --stage-images
./deploy-k8s.sh --profile semantic --with-braindump
./deploy-k8s.sh --profile semantic --with-braindump --check
```

Dry-run is offline, redacted and nonmutating, as in the current contract. Stage-images builds/imports the two selected images only; it does not change workloads, credentials, database, ingress or model mounts. Actual live-state checks occur in the separate read-only check/preflight path, not by silently making dry-run networked.

Validate the new native artifact against the existing pinned read-only model/cache with a bounded denied-egress smoke job before rollout. Old-image successful jobs are not proof for the new image. Do not download or upgrade weights, switch lexical, upgrade Hermes or change event formats. Persist explicit opt-in configuration so subsequent normal semantic operations preserve the operator record, private API and companion resources.

## k3s, networking and credentials

Add a separate nonroot BrainDump Deployment and ClusterIP Service in namespace agentrecall, read-only root filesystem, dropped capabilities and no service-account token. No database or model PVC. Propose 64Mi/100m requests and 256Mi/500m limits, subject to fresh node-capacity checks rather than treating old measurements as headroom.

Ingress adds only the BrainDump prefix and an exact redirect for `/braindump` if required, using the existing host/TLS secret. Keep exact `/mcp` and `/_internal/replication/exchange`. Public native BrainDump APIs, health, metrics, plaintext paths and existing forbidden subpaths remain unreachable; no catch-all SPA rewrite masks these boundaries.

Allow only narrowly labeled BrainDump pods to reach native TCP 8789. Preserve native-service egress denial. BrainDump ingress is Traefik-only; its egress is AgentRecall TCP and required cluster DNS only. Do not broadly open namespace/pod egress to make a request succeed.

Provision one dedicated client: owner jacob, client braindump-operator, exact initial namespaces shared/hermes, read/write/delete. Preserve every preexisting credential record, cursor key and Secret UID. Only the deliberate additive record is admitted; unexpected drift fails rather than being overwritten. Keep raw operator/login secrets in ignored mode-0600 root .env and narrowly scoped Kubernetes Secrets. Do not reuse or rotate Cue/Hermes/router/replication tokens as part of this release.

## Recovery, rollout and verification

Fresh preflight checks node resources, image identity, DNS/TLS, original service/PVC/cache/replica identity, credentials/cursors and Scout. Prior memory sample was about 1.53GiB with a current-container peak of 1.73GiB under 2GiB; one bulk liveness restart was not recorded as OOMKilled. These are historical observations, not current capacity or proof of sustained-load reliability.

Before writer replacement, retain a stopped-writer, byte-verified cold recovery copy with writers restored promptly. Record the known native float32 backup-validator false positive honestly; no history repair or false validator-success claim. Independent logical audit may be needed if consistency is uncertain, rather than treating a matching checksum as logical proof. Byte identity and recoverability are distinct checks.

Recreate the native deployment with the same database identity/PVC/cache and preserved receiver pairing, then deploy the companion. Readiness, old MCP contracts, source authorization, namespace browsing and accurate search modes must pass. Acceptance mutations use only uniquely identified synthetic items, including same-namespace copy and shared/hermes copy/move, replay, stale revisions, and eventual local delivery. Clean up only these synthetic items on both replicas through authorized service operations. Do not claim Cue's ten profiles are enabled by deploying a web app.

Rollback restores the previous native image/config and disables only the new opt-in UI/API if necessary. Never replace the live database or discard events as rollback. Preserve all prior credentials and record how the newly added credential is retained/disabled deliberately. No schema migration is proposed, but verify that older image/config can reopen the same data and consume resulting ordinary events before claiming rollback safety.

## Tech stack, structure and code style

Rust 1.100 with existing pinned native dependencies; Python/Bash deployment helpers and k3s manifests reuse the existing conventions. Proposed ownership is `deploy-k8s.sh`, `deploy/k3s/braindump.py`, focused BrainDump workload/ingress policy manifests, `apps/braindump/Dockerfile`, native image definition as needed, `tests/test_deploy_braindump.py`, scoped CI checks and operator documentation. Concrete extraction is refined in the approved implementation plan.

Example native credential-check style using the actual existing record type:

```rust
fn has_client(records: &[CredentialRecord], client_id: &str) -> bool {
    records.iter().any(|record| record.client_id == client_id)
}
```

Admission additionally validates owner, scopes, namespaces and unchanged old records; a presence check alone is not the credential-preservation policy.

## Commands and testing strategy

Existing commands can check root code; feature-specific script/tests are future artifacts. Commands are not evidence that checks ran for this feature:

```sh
cargo fmt --all -- --check
cargo test --locked --all-targets
cargo test --locked --manifest-path apps/braindump/Cargo.toml
python3 -m unittest discover -s tests -p 'test_deploy*.py'
bash -n deploy-k8s.sh
shellcheck deploy-k8s.sh
```

Offline tests verify config validation, secret exclusion, immutable image inputs, nonmutating dry-run/staging, scoped credential admission, drift refusal, exact ingress and narrowed policy/resource settings. CI changes are restricted to these app/build/deployment checks and reviewed before publication. Live checks distinguish authentication, canonical commit, index readiness and eventual replication; report open AR-001, AR-017, AR-021 and other readiness gates honestly.

## GitHub publication and success criteria

Publish source/docs only to the existing origin/main using explicit reviewed staging, tests, normal fetch/integration and non-force push. Each authored commit includes exactly one `Co-authored-by: Manus <dev-agent@manus.ai>` trailer. Preserve all unrelated tracked/untracked work and historical tasks/plan.md and tasks/todo.md. Later feature plans/tasks live under tasks/braindump after their approvals; do not overwrite older work.

Success means builds and new-artifact/cache compatibility are evidenced, only approved cluster changes occur, original auth/data/replication/Scout are preserved, synthetic operations converge and clean up, rollback does not replace the database, and the source-only release is committed/pushed without secrets. None of these future outcomes is claimed complete by this draft.

## Boundaries and remaining verification

**Always:** preserve existing state, use isolated contexts, keep secrets private, distinguish staging from rollout and validate each new image.

**Ask first:** scope/host/credential deviations, resource changes beyond the approved preflight decision, new migrations, or mutation of preexisting infrastructure/data.

**Never:** use lexical rollout for staging, expose private native APIs, share the DB mount, overwrite drift, replace the DB during rollback, disclose real memories or force-push.

Fresh capacity, offline new-image/model compatibility, recovery consistency and installed-local event/cursor compatibility remain release gates. The read-only semantic deployment check passed on 28 November 2026 during specification drafting; no feature deployment has occurred.

# Implementation Plan — BrainDump release

**Module ID:** `braindump-release`  
**Status:** Approved by the user on 28 November 2026 at 10:17:37 CET  
**Approved specification:** [BrainDump release](../../SPEC-braindump-release.md)

Packaging, deployment integration and source-only publication depend on the reviewed web/provider implementation. This draft is not execution evidence or rollout authorization. Preserve unrelated repository work and historical planning files.

## Ordered implementation stages

| Stage | Planned work and dependencies |
| --- | --- |
| 1. Deployment seams | After plan/checklist approval, inspect existing script, semantic/replication helpers, manifests and CI. Define focused `deploy/k3s/braindump.py` and `tests/test_deploy_braindump.py`; preserve semantic behavior and serialize deployment-entrypoint edits. |
| 2. Safe build and staging | Add `apps/braindump/Dockerfile`, source-allowlisted build contexts and immutable identity/config inputs; adjust actual native `poc/native-container/Dockerfile` only as required. Implement explicit --with-braindump/--stage-images handling: images only, never workloads/credentials. Dry-run stays offline/redacted/nonmutating. Actual staging waits for integrated source. |
| 3. Resources and admission | Add focused workload/Service/ingress/policy manifests. Validate the approved additive operator record, owner/scopes/namespaces and unchanged old records/cursor key/Secret UID; unexpected drift fails. Keep exact old MCP/replication routes, native denied egress and separate companion without DB/model mounts. |
| 4. Verification and operations | Extend offline tests, scoped CI and operator docs. At the later release gate, perform fresh read-only preflight, stopped-writer recovery baseline, new-native-artifact denied-egress smoke against pinned read-only cache, same-data rollback compatibility and reviewed synthetic acceptance. Roll out only after gate evidence and authorization. |
| 5. Publication | Explicitly stage reviewed source/docs, fetch/integrate normally and non-force push to existing origin/main. Preserve unrelated work; exactly one required Manus co-author trailer per authored commit. |

## Coordination, risks and mitigation

Parent serializes script, CI and common native/router changes. Release dry-run/policy-test design can proceed early against contracts; image staging and rollout wait for integrated providers/app. Never redefine provider interfaces or use lexical --build for staging: it performs a rollout.

Keep .env, credentials, snapshots, memories and private evidence outside contexts and GitHub. New operator/login secrets remain in ignored mode-0600 .env and scoped Kubernetes Secrets; old identities/records stay unchanged.

Historical memory observations are not current capacity. Preflight preserves PVC/data/cache, replica identity/pairing, credentials/cursors, TLS and Scout. A byte-verified cold copy is not logical consistency proof: report the native float32 validator false positive and perform independent logical audit if uncertain. New-image/model compatibility needs its own denied-egress smoke, not old-image results.

Report AR-001, responsiveness and other open gates honestly. Verify the prior image/config can reopen the same canonical data and consume ordinary events before claiming rollback safety. Never replace the DB, discard history or broaden networking to force success.

## Planned verification and gates

Cargo verification runs only in a freshly verified source-only Linux AMD64 Rust/Cargo 1.100 environment; current host Rust 1.97.1 is insufficient. Verified host Python/shell tools may run offline checks against the sanitized tree. No arbitrary host upgrades or whole-private-worktree mounts.

Future commands:

```sh
cargo fmt --all -- --check
cargo test --locked --all-targets
cargo test --locked --manifest-path apps/braindump/Cargo.toml
python3 -m unittest discover -s tests -p 'test_deploy*.py'
bash -n deploy-k8s.sh
shellcheck deploy-k8s.sh
```

Future deployment commands, which do not exist yet:

```sh
./deploy-k8s.sh --profile semantic --with-braindump --dry-run
./deploy-k8s.sh --profile semantic --with-braindump --stage-images
./deploy-k8s.sh --profile semantic --with-braindump
./deploy-k8s.sh --profile semantic --with-braindump --check
```

Offline tests prove secret exclusion, immutable inputs, dry-run/staging separation, scoped admission/drift refusal, exact ingress and narrow policies/resources. Then require fresh capacity/TLS/readiness, cold-copy audit caveat, new-image/cache compatibility, old MCP/auth contracts, accurate search, synthetic authorized transfers/replay, eventual convergence/run-owned cleanup and same-data rollback evidence.

The existing semantic --check passed on 28 November 2026; no fresh recovery or feature rollout is claimed. The plan is approved; the final task checklist is the next gate. Release operations/publication remain later gates; this approval phase starts neither.

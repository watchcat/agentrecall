# Cloud MCP clients

Any number of clients can connect to the cloud AgentRecall endpoint, `https://memory.all-your-base.net/mcp`. Each client gets its own bearer token and client ID, so access can be audited per client and revoked on its own.

## Model

- **One owner for shared memory.** Memories are keyed by owner, namespace and memory ID. Every client that should see the same memories must use the same `AGENTRECALL_OWNER_ID` (currently `jacob`) and the `shared` namespace. Each memory also records the `client_id` that wrote it, so writes stay attributable.
- **One record per client.** Each record stores only the SHA-256 hash of its token, plus its owner, client ID, scopes and namespaces. Revoking a client marks its record inactive, which keeps the audit trail.
- **No redeploy per client.** The service re-reads its token file about every five seconds. The token file is the mounted `agentrecall-runtime` Secret, which kubelet refreshes in place. A change usually takes effect within a minute or two. An invalid file is rejected and the last good credentials stay active.

## Add a client

Run from the repository root, where the git-ignored `.env` lives:

```sh
python3 deploy/k3s/client_tokens.py add --client-id hermes-office --owner-id jacob
```

The owner must be the one that holds the shared memory (currently `jacob`). Set `AGENTRECALL_CLIENT_OWNER_ID=jacob` in `.env` to make it the default. The helper refuses to add a client without an owner. It does not fall back to `AGENTRECALL_OWNER_ID`, which is the legacy base-client owner (`deployment-test`) and does not see the shared memories.

The command prints the token once. Copy it straight into that client's secret store. It is never written to `.env` or to the repository, and it cannot be shown again. To change the defaults, pass `--scopes memory:read` or `--namespaces shared,hermes`. Scopes may be `memory:read`, `memory:write` and `memory:delete`. Default scopes are `memory:read,memory:write`. Delete is for operator clients only.

Client IDs must be unique. A revoked ID cannot be reused, so audit history stays unambiguous.

## List and revoke

```sh
python3 deploy/k3s/client_tokens.py list
python3 deploy/k3s/client_tokens.py revoke --client-id hermes-office
```

`list` prints client IDs, owners, scopes, namespaces and active state. It never prints hashes or tokens. `revoke` deactivates every active record for that client ID. Its token stops working within about a minute and cannot be restored, so issue a new client ID if access is needed again.

## Safety

- Writes use `kubectl replace` with the Secret's resourceVersion. If another change lands first, the command fails and nothing is overwritten.
- Records added by hand survive normal `deploy-k8s.sh` runs, because the deploy script creates the Secret only when it is missing.
- The helper never prints existing hashes, the cursor key, or other clients' tokens.

## Client wiring

Configure each client with the cloud endpoint and its own token:

```
AGENTRECALL_MCP_URL=https://memory.all-your-base.net/mcp
AGENTRECALL_MCP_TOKEN=<that client's token>
AGENTRECALL_NAMESPACE=shared
```

A client must register only one endpoint. A Hermes instance with a local replica should use the local router instead, as described in [deployment.md](deployment.md). Install the [memory policy](memory-policy.md) in every client.

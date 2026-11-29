# Spec: BrainDump Rust web editor

**Module ID:** `braindump-web`  
**Depends on:** [memory-catalog](SPEC-memory-catalog.md), [memory-search](SPEC-memory-search.md), [memory-transfer](SPEC-memory-transfer.md)  
**Status:** approved by the user on 28 November 2026 at 10:08:36 CET  
**Scope:** [approved capability map](CAPABILITIES-braindump.md)

## Objective

Build the private owner-facing editor at `/braindump/`: structured namespace navigation, memory list/detail editing, tags and kind filters, duplication, cross-namespace copy/move and explicit search modes. The companion consumes the provider contracts without opening DuckDB, loading a model or redefining authorization.

Use Rust/Axum for the server with locally bundled HTML, CSS and small ES modules for interactions. This is not a Rust/WASM requirement or a new JavaScript application platform. Keep its manifest/lockfile independent under `apps/braindump/` so it does not link DuckDB or FastEmbed.

## Authentication and browser boundary

Single-owner login uses an operator-generated high-entropy secret, not an arbitrary weak password. Require at least 256 bits of generated entropy in the provisioned secret; reject absent/placeholder configuration and compare verification material in constant time. Do not log or display the secret.

Use bounded opaque in-memory sessions (maximum 64), eight-hour absolute expiry and invalidation on logout or pod restart. Cookie is HttpOnly, Secure, SameSite=Strict, scoped to `/braindump/`. Expired sessions cannot read or mutate memories. Login is rate-limited, with a global cap as well as any trusted-client cap; malformed proxy headers do not bypass it. Do not trust arbitrary browser-supplied forwarding headers as client identity.

Require an exact configured public Origin and CSRF token for authenticated POSTs, including read POSTs. Login itself requires exact same-origin checks to prevent login CSRF; reject missing, null or foreign Origin. Clear sessions on logout. The local-development cookie exception is explicit loopback-only configuration, never inferred as permission to weaken public HTTPS.

Serve private no-store memory responses, a restrictive self-only CSP and framing denial. This is standalone private hosting, not an embedded Manus-managed Preview. Render memory contents as text, not HTML or executable Markdown. No localStorage memory cache, service worker, external analytics or font/icon CDN.

## BFF and upstream contracts

Expose `GET /braindump/api/namespaces` and POST JSON routes `/braindump/api/catalog`, `/get`, `/update`, `/search`, `/transfer`. Forward only their typed, validated payloads to the corresponding private provider endpoints. Use a fixed operator-configured ClusterIP upstream URL with redirect following disabled. Attach the dedicated bearer server-side, never from browser cookies, request fields or URLs. Keep native errors safe and preserve revision, quota and semantic-unavailable meaning.

Use bounded requests, 64 KiB bodies, bounded upstream concurrency and finite timeouts. An upstream timeout can be an unknown mutation outcome, not a rejection. Transfer retry retains the same request ID; edit timeouts require revision/current-state inspection rather than blind replay. Cluster health is unauthenticated only internally, returns no memory content and is not publicly ingressed.

## User interface behavior

Use a three-pane layout: namespace/filter sidebar, paginated/searchable list, selected-item editor. A warm-paper/ink palette and restrained teal accent emphasize readable records rather than dashboard decoration. Namespaces come from server-authorized discovery, initially shared and hermes, including authorized empty namespaces.

Changing namespace scopes all subsequent requests and filters. For dirty edits offer Save, Discard or Cancel; never silently lose the draft or apply it to a different record. Resolve that choice before clearing selection/cursors. Cancel stale requests or ignore responses from an older namespace/filter generation. Selecting another record follows the same dirty-draft guard.

Show title, content, kind, tags, confidence, importance and expiry as editable fields. Identity, namespace, provenance, source client, timestamps and revision are read-only metadata; changing namespace uses Move. Keep field limits consistent with providers. Tag chips show server-normalized names; an empty array clears tags. Explicitly distinguish omitted versus cleared title/expiry. Preserve CJK text and use system fallback fonts.

Save is explicit and displays returned canonical values/new revision. Validation errors appear beside fields; lost-update and replication conflicts preserve the draft and offer reload/inspect/cancel, never force overwrite or automatic resolution. Sidebar conflict counts remain visible even when a canonical record is tombstoned.

Search controls select lexical, semantic or hybrid. Empty query returns catalog mode; a nonempty query uses the provider. Display actual mode and degradation; do not label lexical fallback as semantic. Reset pagination when namespace, filters, query or mode changes.

Duplicate uses same-namespace copy. Copy/Move dialogs show source and authorized destination, with no implicit overwrite matching. Copy says the original stays; Move confirms source tombstoning and a new destination ID. Require saved current source state before transfer, or explicitly resolve a dirty draft first. One operation key persists through transport uncertainty. After replay, fetch current destination state instead of presenting the historical receipt as current data. No standalone delete or bulk actions.

## Tech stack, files and commands

Use Rust 1.100/edition 2024 and compatible locked Axum, reqwest, serde, Tokio, rand, sha2/subtle, uuid and HTTP dependencies. Proposed files: `apps/braindump/Cargo.toml`, Cargo.lock, focused `src/` modules for config, auth, upstream and routes, `static/index.html`, `static/css/app.css`, `static/js/app.mjs`, `static/js/state.mjs`, and Rust/ES-module tests under `tests/`.

Future commands from repository root, after these files exist; no feature build/tests are claimed to have run:

```sh
cargo fmt --manifest-path apps/braindump/Cargo.toml --all -- --check
cargo check --locked --manifest-path apps/braindump/Cargo.toml --all-targets
cargo test --locked --manifest-path apps/braindump/Cargo.toml
cargo clippy --locked --manifest-path apps/braindump/Cargo.toml --all-targets -- -D warnings
cargo run --locked --manifest-path apps/braindump/Cargo.toml
node --test apps/braindump/tests/*.test.mjs
node --check apps/braindump/static/js/app.mjs
node --check apps/braindump/static/js/state.mjs
```

Development configuration must use fixtures or private runtime environment injection; never put credentials in command arguments. Installed tool/dependency availability is verified before use, not assumed.

Example existing-style error handling:

```rust
fn require_origin(actual: Option<&str>, expected: &str) -> Result<(), WebError> {
    if actual != Some(expected) {
        return Err(WebError::Forbidden);
    }
    Ok(())
}
```

This illustrates the intended explicit style; WebError is a proposed app type.

## Assets, testing and success criteria

Self-host selected [Lucide SVGs](https://lucide.dev/license) with ISC/MIT notices and [Inter](https://rsms.me/inter/) with SIL OFL 1.1 notice; system fonts remain fallback, including CJK. These sources were read on 28 November 2026. No decorative generated images are needed. Provide labels, keyboard controls, visible focus, responsive narrow-screen panes and reduced-motion behavior.

Rust/HTTP tests cover auth failure, expiry/capacity/logout/restart, cookies, CSRF/Origin, size/rate limits, redirect refusal, no-store/CSP, escaping and safe error mapping. Mock the upstream and assert no bearer or memory content escapes into logs/browser bundles. Node built-in tests cover dirty-draft guards, selected-namespace binding, stale responses, cursor resets, search feedback and retained transfer keys. No browser automation is included without a later explicit user request.

Success means these secure routes and UI transitions work with the provider contracts, no secret reaches the browser, namespace switching cannot lose/misapply edits, and copy/move/search outcomes are accurately represented.

## Boundaries and remaining verification

**Always:** enforce sessions, Origin/CSRF and provider authorization; escape text; show real errors and preserve revision/key state.

**Ask first:** login model, public access, new UI operations, browser automation or external asset services.

**Never:** add another memory store/model, grant namespaces in the UI, cache private memories persistently in the browser, resolve conflicts automatically or perform blind writes.

Verify dependency/Node availability, final public-origin and upstream configuration, and CSP compatibility with local assets in the implementation plan. Nothing has been implemented or deployed.

## References

[1]: https://lucide.dev/license "Lucide ISC and Feather-derived MIT licensing"
[2]: https://rsms.me/inter/ "Inter official distribution and SIL Open Font License"

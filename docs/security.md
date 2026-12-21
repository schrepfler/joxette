# API-key authentication

Joxette gates state-changing REST calls behind a single shared API key. This
document covers the full picture: what's protected, how each client supplies
the key, and what's deliberately out of scope so far.

## What's protected

`SecurityConfig` (`joxette-service/src/main/java/com/joxette/config/SecurityConfig.java`)
installs a Spring Security filter chain that:

- permits **GET/HEAD unconditionally**, unauthenticated, always;
- requires a matching `X-API-Key` header on **POST/PUT/DELETE/PATCH** when
  `joxette.security.api-key` is set;
- permits mutating requests unauthenticated when the property is blank/unset
  (the default) — a startup `WARN` log flags this so it doesn't go unnoticed
  outside local development.

One mutation is exempt: `POST /v1/timeline/requests/{id}/cancel` (exactly that verb and
pattern, `{id}` one path segment; `SecurityConfig.TIMELINE_CANCEL_PATH`). It only aborts a
running timeline read, and `{id}` is a random UUID the browser generated for that read
and sent only with it, so only its requester knows it; an unknown id is a 204 no-op, so
the endpoint reveals nothing. The browser sends it as a `keepalive` fetch on abort (when a
view moves on or the page is left), which must stay a CORS-simple request and cannot carry
a key the browser does not hold. Every other mutation, including other verbs on that path,
still requires the key (`ApiKeyAuthenticationIT`).

The API-key filter also runs on the async dispatch of a streamed response
(`shouldNotFilterAsyncDispatch` returns false): sessions are stateless, so the dispatch
that completes a POST SSE/NDJSON stream (e.g. `/streams/{id}/replay-to-topic`) carries no
authentication from the original request and would otherwise be denied.

A missing/incorrect key on a mutating request gets a `401` RFC 7807
`application/problem+json` body with `errorCode: ERR_UNAUTHORIZED` (see
[`docs/error-handling.md`](error-handling.md)).

## Configuring the key

Set `joxette.security.api-key` (env `JOXETTE_SECURITY_API-KEY`, Spring relaxed
binding). Via Helm: `security.existingSecret` in
[`deploy/helm/joxette/values.yaml`](../deploy/helm/joxette/values.yaml) — a
Secret name with an `api-key` key, wired to every pod's env the same way
`objectStore.existingSecret` wires S3 credentials.

## Client support

| Client | Status |
|---|---|
| `joxette-operator` | **Supported.** `JoxetteRestClient` sends `X-API-Key` on every mutating call when `joxette.operator.api-key` (env `JOXETTE_OPERATOR_API-KEY`) is configured — see [`deploy/operator/README.md`](../deploy/operator/README.md). GET calls (e.g. the readiness probe) never send it. |
| `ui/` (TanStack Start app) | **Not supported yet.** The UI has no mechanism to attach the header to its requests. Until UI-side auth support is added, either leave `joxette.security.api-key` unset for any backend the UI talks to, or front the UI with a trusted gateway that injects the header. See [`ui/README.md`](../ui/README.md). |
| Direct `curl`/scripts/other integrations | Pass `-H "X-API-Key: <key>"` on mutating calls yourself. |

## Why the operator and not the UI, in this pass

The operator's REST calls all originate server-side from a single trusted
process that already reads its config from Kubernetes Secrets — adding a
header is a small, mechanical change with no new trust boundary. The UI would
need either a server-side proxy/BFF to hold the key (the browser must never
receive it directly) or a per-user auth flow, which is a larger design
exercise deliberately deferred rather than bolted on ad hoc.

## Erasure ledger keys

`joxette.security.erasure-ledger-key` (`<keyId>:<base64 secret>`, key id `[a-z0-9-]{1,32}`, secret at least 32 bytes)
keys the HMAC digests of erased entity ids. Rotate by adding the new key as current and moving the old one to
`joxette.security.erasure-ledger-previous-keys`; keep a key configured as long as ledger rows carry its key id (they
can't be re-keyed: ids are not stored). Every node that serves erasures, previews or re-route jobs needs the keys.
Without a key a built-in derived key is used and a startup WARN says digests are guessable. A configured key that is
malformed (no `<keyId>:` prefix, a key id outside `[a-z0-9-]{1,32}` or `derived`, a secret that is not base64 or shorter
than 32 bytes) fails startup with a message naming the property and the key id, never the secret. Secrets never appear
in `/config/runtime`, logs or `/health` (only key ids).

Example (`application.yml`, or env `JOXETTE_SECURITY_ERASURELEDGERKEY` and, comma-separated,
`JOXETTE_SECURITY_ERASURELEDGERPREVIOUSKEYS` — Spring's relaxed binding, a name a shell can export; generate a secret
with `openssl rand -base64 32`):

```yaml
joxette:
  security:
    erasure-ledger-key: "k2:<base64 secret>"
    erasure-ledger-previous-keys: ["k1:<base64 secret>"]
```

`GET /health` → `erasureLedger` reports `keyConfigured`, `currentKeyId`, `keyIds` and `unknownKeyIds` (ledger key ids no
configured key provides: configure that key again as a previous key, or those erasures can't be checked).

### Entity ids in URLs and telemetry

The GDPR delete carries the erased id in its URL (`DELETE /v1/cassettes/entities/{type}/{id}`), which with OTLP export
on (`joxette.telemetry.otlp.enabled`) would become a span attribute. `ErasedEntityIdObservationFilter` (always
registered) replaces that segment with `{entityId}` in the server request observation (`http.url`, or `url.path` under the OpenTelemetry convention; the route template in
`uri` / `http.route` never held it), so the id reaches neither spans in `joxette-telemetry` nor meters. Other routes are
**not** redacted: replay GETs (`/v1/cassettes/entities/{type}/{id}`, `…/stats`, `…/summary`, `…/storage`),
replay-to-topic and SOL match still carry entity ids in their URLs, and so in `http.url` / `url.path` span attributes
and in any proxy or access log. Treat the trace store like the access logs.

# Error Handling

Joxette serves every error as an **RFC 7807** `application/problem+json`
response with a stable set of extension fields. Clients can rely on the
`type` URI and `errorCode` string as machine-readable identifiers — the
`title` and `detail` strings are human-readable and may change.

---

## Error contract

| Field         | Type     | Source              | Meaning                                                              |
|---------------|----------|---------------------|----------------------------------------------------------------------|
| `type`        | URI      | RFC 7807            | Stable problem-type URI, e.g. `https://joxette.dev/problems/not-found`. |
| `title`       | string   | RFC 7807            | Short, human-readable summary.                                       |
| `status`      | integer  | RFC 7807            | HTTP status code (duplicated for clients that only see the body).    |
| `detail`      | string   | RFC 7807            | Human-readable explanation specific to this occurrence.              |
| `instance`    | URI      | RFC 7807 (optional) | Not currently populated; reserved.                                   |
| `errorCode`   | string   | Joxette extension   | Stable, machine-readable code, e.g. `ERR_NOT_FOUND`.                 |
| `timestamp`   | string   | Joxette extension   | ISO-8601 instant the error response was constructed.                 |
| `path`        | string   | Joxette extension   | Request URI that produced the error.                                 |
| `traceId`     | string   | Joxette extension   | Correlation ID copied from SLF4J MDC when present.                   |
| `errors`      | array    | Joxette extension   | Per-field validation failures: bean validation, and `ValidationException.field(...)` (one entry). |
| `reason`      | string   | Joxette extension   | Machine-readable sub-case of the error, when it has one: `concurrent-write` (412), `sample-expired` (410), `superseded` (409, preview sessions) and `stamp-not-registered` (503) are in use; `truncation-not-recorded` and `erasure-not-recorded` (503, entity truncate and GDPR delete when the deletion ledger can't be written) are in use; the GDPR delete also emits `maintenance-busy` (503: its write-channel work didn't start within `joxette.erasure.request-wait`, or the maintenance queue is full; nothing changed), `erasure-running` (503: the work is still running and will complete; repeat to confirm) and `table-locked` (409: a compaction lock it needs is held), each with a `Retry-After: 5` header, which the UI repeats, as it does a 502/503/504 without a problem body (a proxy's answer) or a network failure, starting no attempt after 3 min; re-route jobs (`/reroute-jobs`) emit, on 409: `multi-process-catalog` (non-embedded catalog), `active-job` (the topic already has a non-terminal job; the detail names it), `erasure-ledger-key-unset`, `erasure-ledger-key-missing`, `not-interrupted` (resume of a job that isn't `INTERRUPTED`), `job-finished` (cancel of a terminal job) and `superseded-rules` (resume after the pinned rules changed); on 412 `stale-expected` (the request's `expected` versions differ from the stored ones; `currentVersion` names the stored one); job-level `error.reason` codes (a job's `error` object, not an HTTP error) are listed with the job model in CLAUDE.md "Rebuild / re-route jobs" and `docs/metadata-index.md` "Rebuild (re-route jobs)"; a missing compaction role is a plain 503, and the pre-ledger confirmation is a 400 on the field `confirmPreLedgerErasures`. Clients match on `errorCode` first, then `reason`. |
| `completeFrom` | string   | Joxette extension   | The 400 on `confirmPreLedgerErasures` (`POST /reroute-jobs`): ISO-8601 instant the erasure ledger was installed; absent when no ledger is installed. Set with `JoxetteException.withExtension(name, value)`, which any typed exception can use for further extensions. |
| `currentVersion` | string   | Joxette extension   | 412 only: the stored rule list's version now (see `If-Match` on the matcher and field `PUT`s). |

The response `Content-Type` is always `application/problem+json`, including
for validation failures and 500 fallbacks. Bodies never contain stack traces
or internal class names — 5xx responses carry a generic `detail` and the full
exception is logged server-side.

### Example: 404 on unknown topic

```http
HTTP/1.1 404 Not Found
Content-Type: application/problem+json

{
  "type": "https://joxette.dev/problems/not-found",
  "title": "Not Found",
  "status": 404,
  "detail": "Topic not found: orders",
  "errorCode": "ERR_NOT_FOUND",
  "timestamp": "2026-04-26T14:02:10.123Z",
  "path": "/topics/orders"
}
```

### Example: 400 with field-level validation errors

```http
HTTP/1.1 400 Bad Request
Content-Type: application/problem+json

{
  "type": "https://joxette.dev/problems/validation",
  "title": "Validation Failed",
  "status": 400,
  "detail": "topic: must not be blank",
  "errorCode": "ERR_VALIDATION",
  "timestamp": "2026-04-26T14:02:10.123Z",
  "path": "/topics",
  "errors": [
    { "field": "topic", "message": "must not be blank" }
  ]
}
```

---

## Error code catalog

| `errorCode`                | `type` URI                                               | HTTP  | Meaning                                                            |
|----------------------------|----------------------------------------------------------|-------|--------------------------------------------------------------------|
| `ERR_NOT_FOUND`            | `https://joxette.dev/problems/not-found`                 | 404   | Resource (topic, entity, matcher, snapshot, …) does not exist.     |
| `ERR_VALIDATION`           | `https://joxette.dev/problems/validation`                | 400   | Request violated a bean-validation constraint or domain rule.      |
| `ERR_MALFORMED_REQUEST`    | `https://joxette.dev/problems/validation`                | 400   | JSON body could not be parsed at all.                              |
| `ERR_MISSING_PARAMETER`    | `https://joxette.dev/problems/validation`                | 400   | Required query/form parameter not supplied.                        |
| `ERR_TYPE_MISMATCH`        | `https://joxette.dev/problems/validation`                | 400   | Query or path parameter had the wrong type (e.g. non-numeric `limit`). |
| `ERR_INVALID_CURSOR`       | `https://joxette.dev/problems/invalid-cursor`            | 400   | Cursor could not be decoded (wrong signature or malformed). No cursor expiry/TTL mechanism exists yet — a cursor signed with a since-rotated or since-restarted key falls under "wrong signature". |
| `ERR_CONFLICT`             | `https://joxette.dev/problems/conflict`                  | 409   | Duplicate resource, violated state transition, or capacity reached. |
| `ERR_PRECONDITION_FAILED`  | `https://joxette.dev/problems/precondition-failed`      | 412   | An `If-Match` version no longer matches the stored rule list (`currentVersion` names the stored one), or a concurrent writer won (`reason: "concurrent-write"`, no `currentVersion`: reload). |
| `ERR_SAMPLE_EXPIRED`       | `https://joxette.dev/problems/sample-expired`           | 410   | A preview `sampleId` this node does not hold (expired after 5 min unused, evicted, or issued by another node); request a new sample. `reason: "sample-expired"`. |
| `ERR_UNAUTHORIZED`         | `https://joxette.dev/problems/unauthorized`              | 401   | Mutating request (POST/PUT/DELETE/PATCH) missing or with an incorrect `X-API-Key` header. |
| `ERR_UPSTREAM_UNAVAILABLE` | `https://joxette.dev/problems/upstream-unavailable`      | 503   | A downstream dependency (broker, object store, DuckDB) is unreachable. |
| `ERR_REQUEST_CANCELLED`    | `https://joxette.dev/problems/request-cancelled`         | 503   | The client cancelled the request (`POST /v1/timeline/requests/{id}/cancel`). Joxette has no 499; the body is best effort, the client has gone. Logged at DEBUG. |
| `ERR_SNAPSHOT_VERIFICATION_FAILED` | `https://joxette.dev/problems/snapshot-verification-failed` | 409 | Snapshot restore completed but restored row counts did not match `snapshots.row_counts`; the catalog was already overwritten (no rollback) — backing Parquet file(s) may be corrupted or truncated. |
| `ERR_STREAM_INTERRUPTED`   | `https://joxette.dev/problems/stream-interrupted`        | 503   | Streaming frames only: the server ended a stream before it finished (`joxette.replay.stream-timeout` elapsed, or the streaming thread was interrupted). The `detail` says which. Records already received are valid; resume after the last one. |
| `ERR_SOL_PARSE`            | `https://joxette.dev/problems/sol-parse`                 | 400   | A SOL query does not parse. Extension `position`: character offset in the query where parsing stopped (start of the offending token, or the end of the last token at end of input), `-1` when unknown. |
| `ERR_SOL_PARAM`            | `https://joxette.dev/problems/sol-param`                 | 400   | A SOL parameter override does not match the declared `param`s (unknown name, wrong type). Extensions: `param`, the offending parameter name; `params`, the query's declarations in order as `{name, type, default}` (`[]` without any), so a client can drop the values that no longer fit. |
| `ERR_INTERNAL`             | `https://joxette.dev/problems/internal`                  | 500   | Uncaught exception; the cause is logged, not returned.             |

---

## Streaming error contract

The HTTP status of a streaming response (SSE or NDJSON) is fixed the moment
the response is committed. Errors encountered **mid-stream** cannot change
the status, so Joxette emits a final framed event that mirrors the
ProblemDetail body.

### SSE (`text/event-stream`)

A terminal event named `error` is written, with a JSON body carrying the
same fields as a ProblemDetail response, followed by a normal `complete()`:

```
event: error
data: {"type":"https://joxette.dev/problems/internal","title":"Internal Server Error","status":500,"detail":"Stream terminated abnormally. See server logs for details.","errorCode":"ERR_INTERNAL","timestamp":"2026-04-26T14:02:10.123Z"}

```

Clients distinguish a normal end-of-stream from an error termination by the
presence of an `error` event.

### NDJSON (`application/x-ndjson`)

A final line is written wrapping the payload under an `_error` key, after
which the stream is closed normally:

```
{"_error":{"type":"https://joxette.dev/problems/internal","title":"Internal Server Error","status":500,"detail":"Stream terminated abnormally. See server logs for details.","errorCode":"ERR_INTERNAL","timestamp":"2026-04-26T14:02:10.123Z"}}
```

Data lines never contain an `_error` key, so the distinction is unambiguous.

### When a stream ends early

The server writes the terminal frame, **best effort**, when it ends a stream
early: a query or transform failure, and for NDJSON also the optional stream
timeout (`joxette.replay.stream-timeout`, default none) or an interrupt of the
streaming thread (`ERR_STREAM_INTERRUPTED`). SSE streams have no timeout. A
timed-out NDJSON stream stops at its next record or heartbeat and writes the
frame; the response is held open for up to 5 s for it. A stream stuck in a
single long call past that, such as a DuckDB page query still running more
than 5 s after the timeout, is completed without a frame. The timeout is measured
from the start of the request, so a scheduled replay's `start_at` /
`start_delay_ms` wait counts toward it: a delay longer than the timeout ends the
stream with `ERR_STREAM_INTERRUPTED` before any record, and the scheduled replay
is marked failed. Each NDJSON line is
flushed as written, so the frame follows a complete line; if a write was cut
part-way, a newline is written first so the frame is a line of its own.

Replay-to-topic SSE streams (`/cassettes/.../replay-to-topic`,
`/streams/{id}/replay-to-topic`, both through `ReplaySseLauncher`) end with the
same `event: error` frame when the replay fails after the stream opened (a
session that cannot be loaded, a sink failure), and the replay is recorded as
failed. A named-stream replay writes a `:heartbeat` SSE comment every 15 s while
it waits for its next message; a failed write stops the replay, so a client that
disconnected during a long pause is noticed within 15 s. A `PRESERVE`
partition-count mismatch on a configured source topic is a `400` before the
stream opens.

A stream without a frame that ends before its data is complete was cut
without one: outside Joxette (client, proxy or network) or in the best-effort
case above. Retry from the last complete record. A client disconnect cancels
the server-side stream at its next record or heartbeat; nothing is written to a
client that is gone.

---

## Adding a new typed exception

Every domain error is a subclass of
`com.joxette.api.error.JoxetteException`. To add a new one:

1. **Pick (or add) a type URI** in
   `com.joxette.api.error.ErrorTypes`. The URI is part of the public API
   contract — choose a stable path under `https://joxette.dev/problems/`
   and never rename it. If no existing URI fits, add a new constant.

2. **Pick (or add) an error code** in
   `com.joxette.api.error.ErrorCodes`. Use the `ERR_…` prefix and keep
   the string in `SCREAMING_SNAKE_CASE`. This is also a stable contract.

3. **Create the exception class** in `com.joxette.api.error`. Extend
   `JoxetteException` and wire the constants through the constructor:

   ```java
   public class RateLimitedException extends JoxetteException {
       public RateLimitedException(String detail) {
           super(HttpStatus.TOO_MANY_REQUESTS, ErrorTypes.RATE_LIMITED,
                 "Rate Limited", detail, ErrorCodes.RATE_LIMITED);
       }

       public static RateLimitedException perClient(String clientId, int limit) {
           return new RateLimitedException(
                   "Client '" + clientId + "' exceeded " + limit + " req/s");
       }
   }
   ```

4. **Throw from the service layer**. Controllers should not catch and
   translate — the `GlobalExceptionHandler` picks up every
   `JoxetteException` automatically and renders it with the full set of
   extension fields.

5. **Update the catalog table above** and, if the new code can appear
   mid-stream, confirm `SseReplayHandler.problemPayload` renders it
   correctly (no changes needed — the helper reflects over any
   `JoxetteException`).

6. **Cover it with a MockMvc test** under
   `joxette-service/src/test/java/com/joxette/api/error/` using the shared
   `ProblemDetailAssertions` helpers, and a parameterized row in
   `GlobalExceptionHandlerTest.joxetteExceptions` so the base mapping
   contract is exercised.

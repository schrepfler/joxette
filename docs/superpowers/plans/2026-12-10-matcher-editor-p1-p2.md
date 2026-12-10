# Matcher Editor (P1 + P2) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Give operators an editor with a live server-side preview for a topic's entity matchers (P1), message tagging rules and indexed fields (P2), with versioned lists (`If-Match`), and record GDPR erasures and entity truncations in a per-process deletion ledger (P1). Spec: `docs/superpowers/specs/2026-12-09-matcher-editor-design.md` at `86a4760` (approved). P3 (re-route job) and P4 (`matcher:<type>` timeline wiring) are out of scope.

**Architecture:** Backend: every rule list gets a stable version (16 hex chars of SHA-256 over canonical JSON) checked by `If-Match` inside one config transaction; `POST /topics/{topic}/index/preview` gains a sampler that keeps one row per Kafka position (`newest` top-N with top-ups, `even` every-k-th), entity-table sampling for `entity_only` topics, a server-side sample cache (`sampleId`), per-session supersede, stored-id compare against the entity tables, suggestions, and (P2) tagging-rule evaluation; `StreamQueryExecutor` gains a shared `Deadline` and a `CancelToken`. The erasure ledger (HMAC digests, keyed) is written before a GDPR delete takes its locks; truncations write a watermark after the delete. P2 rebuilds `topic_message_type_matchers` with ids, ordinals and `labelFrom` (`literal` / `value` / `firstKey`). UI: one generic list editor (`RuleKind` adapters, a pure draft reducer, pragmatic-drag-and-drop reorder), a debounced latest-wins preview hook, the timeline's canvas/lane/legend components for the hits & misses and by-entity views, and three editor routes under `/topics/$topic/…`; the broker playground is retired in P2.

**Tech Stack:** Java 25, Spring Boot 4, DuckDB JDBC 2.0.x + DuckLake, Jackson 3 (`tools.jackson.*`), Jayway JSONPath, JUnit 5 + AssertJ + Awaitility + Mockito; React 19 + TypeScript, TanStack Router/Query, `@atlaskit/pragmatic-drag-and-drop`, Vitest + Testing Library (jsdom), Playwright (mocked API).

## Global Constraints

Project rules (verbatim):

- Java 25 / Spring Boot 4, Maven via `mvn` with JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal (no mvnw); unit tests: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest=<Class> -Dsurefire.failIfNoSpecifiedTests=false`; full suite `mvn -q -pl joxette-service -am test -DskipITs`; OpenAPI regenerated via SpringDocIT (`mvn -q -pl joxette-service verify -Dit.test=SpringDocIT -Dtest=NoSuchTest -Dsurefire.failIfNoSpecifiedTests=false -Dfailsafe.failIfNoSpecifiedTests=false`).
- UI: pnpm only (never npm/package-lock); `cd ui && pnpm vitest run <file>`; type check `pnpm exec tsc -b` then delete ui/tsconfig.tsbuildinfo (never commit it, test-results, playwright-report); mocked Playwright e2e on port 5179 (see ui/playwright config); drag-and-drop with @atlaskit/pragmatic-drag-and-drop only.
- DuckDB: all statements on the shared Connection inside synchronized(duckDB); object-storage-reaching work on duplicate() connections (timeline: StreamQueryExecutor), never the shared monitor; every request value bound; RFC 7807 errors via typed JoxetteException subclasses; no entity ids/offsets/keys as metric tags; Awaitility not Thread.sleep; @ParameterizedTest where cases repeat; tests close any duplicate() connections they create (StreamQueryExecutor.close() doesn't close its base connection).
- Commits: explicit `git add <paths>`; message ends with exactly "Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>" and "Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"; never commit claude-session.txt, claude_session.txt, docs/superpowers/plans/2026-12-06-otel-telemetry-deploy.md.
- Never touch ports 5173 or 8080 or a running Joxette (e2e uses 5179 only).

Spec values (verbatim from the spec; every task's requirements include these):

- **Version:** "`version` = the first 16 lower-case hex characters of SHA-256 over the UTF-8 **canonical JSON** of the stored list." Canonical JSON: "an array in evaluation (or display) order, one object per rule; every key always present, `null` for an absent value, keys in lexicographic order, no insignificant whitespace, strings escaped as Jackson's default writer does, integers without sign or leading zeros; ordinals are not included". Keys: entity matcher `{id, idExpression, idSource, messageType}`; tagging rule `{id, idExpression, idSource, labelFrom, messageType}`; indexed field `{expression, name, source, type}`.
- **If-Match:** "A mismatch is `412` with a new error code `ERR_PRECONDITION_FAILED` … and the extension `currentVersion`. Without `If-Match` the `PUT` is unconditional." Read, compare and replace "in **one** DuckDB transaction on the config connection (`ConfigTransactions.run`)". "`DELETE` keeps answering `204` without a body and carries it as `ETag` only." Amended 2026-12-10 (user decisions): `PUT` responses keep their array body and carry the new version as `ETag` only (the UI reads the `ETag`); `POST`/`PATCH` bodies carry `listVersion`; every version a response names is computed in the same critical section as the write; a conditional write that loses to a concurrent writer (DuckDB's "Conflict on …" / "write-write conflict", or a constraint violation while `If-Match` is present) is `412` with `reason: "concurrent-write"` and no `currentVersion`.
- **CORS:** "`WebConfig` adds `PATCH` to `allowedMethods` … and `exposedHeaders("ETag")`".
- **Fields 503:** "`503 ERR_UPSTREAM_UNAVAILABLE` from the fields `PUT` **with** `reason: "stamp-not-registered"`".
- **Generic `reason`:** "A generic `reason` extension on `JoxetteException` / ProblemDetail for machine-readable sub-cases (`superseded`, `sample-expired`, `stamp-not-registered`, `erasure-ledger-key-unset`, `erasure-ledger-key-missing`, …)".
- **Preview limits:** `sample` ≤ 2000, `messages` ≤ 100 (1 MiB each); 64 MiB of sampled values (`truncatedReason: "bytes"`); 10 s evaluation (`truncatedReason: "time"`); Latest 500 = `sample: 500, spread: "newest"`, no window; Timeline window = `sample: 2000, spread: "even"`; "`newest`: … reads the newest `sample × 1.1` rows … up to 3 top-ups"; "`even`: … keeps every k-th row with k = ⌈total / sample⌉"; "`windowTotal` … number of **rows** in the window … Omitted for `newest`".
- **Sample cache:** "kept in memory on the node for 5 min after last use, LRU, within `joxette.index.preview.sample-cache-bytes` (default 256 MiB of message bytes)"; unknown/evicted id: "`410` with a new error code `ERR_SAMPLE_EXPIRED`"; "A `sampleId` is bound to its topic, sample source (`general` / `entity`) … a request for another topic or source with it is a `400`."
- **Supersede:** header `X-Joxette-Preview-Session: <uuid>`; "The older request answers `409 ERR_CONFLICT` with `reason: "superseded"`".
- **Compare:** `compare: {status, perType: {<type>: {changed, gained, lost}}}`, status `"timeout" | "unavailable"` on failure; per message `stored: {messageType, entities: {<type>: [ids]}}`.
- **Suggestions (entity):** "present (non-null, non-blank) in ≥ 90 % of the group; every value a JSON string or integer of 1–128 characters …; at least 2 distinct values in groups of ≥ 5 messages; values are not all ISO-8601 timestamps"; "at most 3 per group and 10 in total"; "agrees with matcher 1" at ≥ 95 %; skipped when less than 1 s of the budget is left (`suggestionsTruncated: true`).
- **Discriminators (P2):** "present in ≥ 90 % of all sampled messages with 2–50 distinct values"; purity ≥ 0.95 with ≥ 2 stored types; else normalised entropy ≥ 0.5, ranked by fewest distinct values; "At most 5."
- **Tagging labels (P2):** "1–128 characters of `[A-Za-z0-9._:/-]`"; `firstKey`: "`id_source` must be `value` and `id_expression` is empty (`400` otherwise)"; at most 32 rules per topic.
- **Ledger:** `joxette.security.erasure-ledger-key` (`<keyId>:<secret>`, secret ≥ 32 bytes base64), `joxette.security.erasure-ledger-previous-keys`; key ids `[a-z0-9-]{1,32}`; derived key id `derived`, "secret = SHA-256 of the constant `joxette-erasure-ledger-v1`"; digest "HMAC-SHA-256(key, entity_type || 0x00 || entity_id)". "When no key is set, erasures are **never blocked**". Erasure "inserts its row (`ON CONFLICT DO NOTHING`, shared connection) **before** taking compaction locks". Truncation watermark written "**after** the delete succeeded …; if that write fails, the truncate answers `503` with `reason: "truncation-not-recorded"`". "On a **single-process** deployment, 'an erased id is never re-created' holds …. On a **clustered** deployment it is best-effort per node."
- **Ledger keys:** a malformed configured key fails startup (message names the property and key id, never the secret); an unset key falls back to `derived` with a WARN. Entity-type delete writes no `entity_truncations` watermark (§11.8; spec §16 amended).
- **Editor window:** `data=window` uses the app's current time window when one is set (a fixed window, or a live span the user chose), else the last 24 h clipped to `/timeline/range` — one shared helper (`ui/src/components/rules/editorWindow.ts`), never per-route copies.
- **UI:** draft in `sessionStorage` under `joxette:rule-draft:<kind>:<topic>[:<type>]`; preview debounce 400 ms; lanes: at most 12 message-type lanes plus "other"; by entity: at most 20 lanes, then "+ N more", then "No <type> id"; Alt+↑/Alt+↓ reorder with `aria-keyshortcuts="Alt+ArrowUp Alt+ArrowDown"`; below 1100 px the columns stack via container queries.

Plan-specific rules (from the code as it is at `86a4760`):

- Jackson 3: `tools.jackson.databind.json.JsonMapper`, `JsonNode.isString()`, `stringValue()`, `asString()`, `properties()`. Annotations stay `com.fasterxml.jackson.annotation.*`.
- `ConfigRepository`, `IndexConfigRepository` and the new `ErasureLedger` run on the shared connection inside `synchronized (duckDB)`; list rewrites use `ConfigTransactions.run`.
- New config DDL lives in `SchemaManager` constants that `DuckDBTestSupport.initSchema` reuses, and is mirrored in `joxette-service/src/main/resources/db/init.sql` and `db/jooq-codegen-schema.sql`.
- UI test files under `ui/src/routes/**` start with `-` (TanStack's route generator ignores them); `pnpm build` regenerates `ui/src/routeTree.gen.ts`.
- Vitest files that render need `// @vitest-environment jsdom` as their first line; there is no `@testing-library/user-event`, use `fireEvent`.

---

## Test commands

| What | Command |
|---|---|
| One backend test class | `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest=<Class> -Dsurefire.failIfNoSpecifiedTests=false` |
| Full backend unit suite | `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -DskipITs` |
| OpenAPI regeneration | `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service verify -Dit.test=SpringDocIT -Dtest=NoSuchTest -Dsurefire.failIfNoSpecifiedTests=false -Dfailsafe.failIfNoSpecifiedTests=false && git diff --stat docs/openapi.json` |
| One UI test file | `cd ui && pnpm vitest run <file>` |
| UI type check | `cd ui && pnpm exec tsc -b; rm -f tsconfig.tsbuildinfo` |
| UI build (regenerates the route tree) | `cd ui && pnpm build` |
| UI e2e | `cd ui && pnpm exec playwright test e2e/matcher-editor.e2e.ts` |

## File structure

| Path | C/M | Responsibility |
|---|---|---|
| `joxette-service/src/main/java/com/joxette/api/error/JoxetteException.java` | M | Generic `reason` extension |
| `…/api/error/ErrorCodes.java`, `ErrorTypes.java` | M | `ERR_PRECONDITION_FAILED`, `ERR_SAMPLE_EXPIRED` |
| `…/api/error/PreconditionFailedException.java` | C | 412 with `currentVersion` |
| `…/api/error/SampleExpiredException.java` | C | 410 for an unknown or evicted `sampleId` |
| `…/api/error/ValidationException.java` | M | `at(field, original)`: same detail, indexed `field` |
| `…/api/error/GlobalExceptionHandler.java` | M | Renders `reason` and `currentVersion` |
| `…/management/RuleListVersion.java` | C | Canonical JSON + version of each rule-list kind |
| `…/management/IfMatch.java` | C | Parses an `If-Match` header to a bare version |
| `…/db/ConfigTransactions.java` | M | `isWriteConflict(SQLException)` |
| `…/management/ConfigRepository.java` | M | Conditional matcher replace; P2 tagging-rule CRUD |
| `…/management/EntitySourceConfig.java` | M | `matchersVersion` on each source |
| `…/management/EntityController.java` | M | `GET …/matchers`, `If-Match`, `ETag`, `listVersion` |
| `…/management/MatcherResponse.java` | C | POST/PATCH matcher body with `listVersion` |
| `…/config/WebConfig.java` | M | CORS `PATCH`, `exposedHeaders("ETag")` |
| `…/index/IndexConfigRepository.java` | M | Conditional field replace, `versionedFields` |
| `…/index/TopicIndexController.java` | M | `fieldsVersion`, `storedFields`, `If-Match`, `ETag`, 503 `reason` |
| `…/timeline/Deadline.java`, `CancelToken.java`, `QueryCancelledException.java` | C | Executor deadline and cancel |
| `…/timeline/StreamQueryExecutor.java` | M | `query(q, mapper, deadline, token)` |
| `…/index/PreviewSampler.java` | C | `newest` / `even` sampling, one row per position, general and entity sources |
| `…/index/PreviewSampleCache.java` | C | `sampleId` cache (LRU, TTL, byte cap) |
| `…/index/PreviewSessions.java` | C | Supersede per `X-Joxette-Preview-Session` |
| `…/index/PreviewCompare.java` | C | Stored entity ids per position |
| `…/index/PreviewSuggester.java` | C | Id suggestions (P1) and discriminators (P2) |
| `…/index/IndexPreviewService.java`, `TopicIndexPreviewController.java` | M | New request/response members, wiring |
| `…/index/IndexValidation.java` | M | Indexed error `field` names |
| `…/config/JoxetteProperties.java` | M | `joxette.index.preview.sample-cache-bytes`, ledger keys |
| `…/erasure/ErasureLedgerKeys.java` | C | Key parsing, derived key, HMAC digests |
| `…/erasure/ErasureLedger.java` | C | Ledger tables: erasures, truncations, rebuilds, `installed_at` |
| `…/erasure/NodeCapabilities.java` | C | This node's `node_capabilities` row |
| `…/db/SchemaManager.java` | M | Ledger DDL; P2 tagging table rebuild |
| `…/replay/CassetteLifecycleService.java` | M | Ledger write before locks; truncation watermark; rebuild markers |
| `…/cluster/InstanceRegistry.java` | M | Refreshes `node_capabilities` with each heartbeat |
| `…/management/HealthController.java` | M | `erasureLedger` in `/health` |
| `…/management/LabelFrom.java`, `TaggingLabels.java` (P2) | C | Tagging label sources and evaluation |
| `…/management/TopicMatcherConfig.java`, `TopicController.java` (P2) | M | Tagging rules with ids, ordinals, `labelFrom`, versions |
| `…/replay/MessageRouter.java` (P2) | M | Label evaluation through `TaggingLabels` |
| `joxette-service/src/test/java/com/joxette/support/DuckDBTestSupport.java` | M | Reuses the new DDL constants |
| `joxette-service/src/main/resources/db/init.sql`, `db/jooq-codegen-schema.sql` | M | Mirror the new DDL |
| `ui/src/api/ruleEditor.ts` | C | Typed problem errors, versioned rule lists, preview call |
| `ui/src/lib/ruleKinds.ts` | C | `RuleKind` adapters (entity P1; tagging, fields P2) and client validation |
| `ui/src/lib/ruleDraft.ts` | C | Pure draft reducer, dirty tracking, session storage, rebase |
| `ui/src/lib/rulePaths.ts` | C | Path → expression, field suggestions, type/name proposal, peeked values |
| `ui/src/lib/previewRequest.ts`, `ui/src/hooks/useIndexPreview.ts` | C | Request builder and latest-wins preview hook |
| `ui/src/lib/previewModel.ts` | C | Lanes, coverage rows, by-entity lanes, summaries |
| `ui/src/components/stream/StreamLanes.tsx`, `StreamLegend.tsx`, `StreamCanvas.tsx`, `streamDraw.ts` | M | Optional props for the preview; hollow/outlined marks |
| `ui/src/components/rules/*.tsx`, `rules.css` | C | List, preview panels, dialogs, editor shell |
| `ui/src/routes/topics/$topic_.matchers.$entityType.tsx` | C | Entity matcher editor (P1) |
| `ui/src/routes/topics/$topic_.tagging.tsx`, `$topic_.index-fields.tsx` | C | Tagging and indexed-field editors (P2) |
| `ui/src/routes/entities/$entityType/index.tsx`, `ui/src/routes/topics/$topic.tsx` | M | Read-only lists with "Edit …" links |
| `ui/src/routes/brokers/$brokerId_.topics.$topic.tsx`, `…playground.tsx` | M | "Build a rule from this message…", redirect (P2) |
| `ui/e2e/matcher-editor.e2e.ts` | C | Mocked end-to-end flows |
| `docs/error-handling.md`, `docs/metadata-index.md`, `docs/security.md`, `CLAUDE.md`, `docs/openapi.json` | M | Contract and release notes |

---

# Phase P1

### Task P1-1: Problem `reason` extension, 412 and 410 exceptions

**Files:**
- Modify: `joxette-service/src/main/java/com/joxette/api/error/JoxetteException.java`
- Modify: `joxette-service/src/main/java/com/joxette/api/error/ErrorCodes.java`
- Modify: `joxette-service/src/main/java/com/joxette/api/error/ErrorTypes.java`
- Modify: `joxette-service/src/main/java/com/joxette/api/error/ValidationException.java`
- Modify: `joxette-service/src/main/java/com/joxette/api/error/GlobalExceptionHandler.java`
- Create: `joxette-service/src/main/java/com/joxette/api/error/PreconditionFailedException.java`
- Create: `joxette-service/src/main/java/com/joxette/api/error/SampleExpiredException.java`
- Modify: `docs/error-handling.md`
- Test: `joxette-service/src/test/java/com/joxette/api/error/ProblemReasonExtensionTest.java`

**Interfaces:**
- Consumes: nothing new.
- Produces:
  - `JoxetteException#withReason(String reason): JoxetteException` (returns `this`), `JoxetteException#reason(): String` (null when unset).
  - `PreconditionFailedException(String detail, String currentVersion)`, `currentVersion(): String` (null for a concurrent write), `static PreconditionFailedException listChanged(String what, String expected, String current)`, `static JoxetteException concurrentWrite(String what)` (412, `reason: "concurrent-write"`, no `currentVersion`).
  - `SampleExpiredException(String sampleId)` (410, `reason = "sample-expired"`).
  - `ValidationException.at(String field, ValidationException original): ValidationException` (same `detail`, one `errors[]` entry for `field` with the original message).
  - `ErrorCodes.PRECONDITION_FAILED = "ERR_PRECONDITION_FAILED"`, `ErrorCodes.SAMPLE_EXPIRED = "ERR_SAMPLE_EXPIRED"`; `ErrorTypes.PRECONDITION_FAILED`, `ErrorTypes.SAMPLE_EXPIRED`.
  - Problem bodies carry `reason` when set, and `currentVersion` for 412.

- [ ] **Step 1: Write the failing test**

```java
package com.joxette.api.error;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class ProblemReasonExtensionTest {

    @RestController
    static class Throwing {
        @GetMapping("/superseded")
        void superseded() {
            throw new ConflictException("A newer preview replaced this one").withReason("superseded");
        }

        @GetMapping("/precondition")
        void precondition() {
            throw PreconditionFailedException.listChanged("matchers of fixture/feed", "aaaa", "bbbb");
        }

        @GetMapping("/concurrent")
        void concurrent() {
            throw PreconditionFailedException.concurrentWrite("matchers of fixture/feed");
        }

        @GetMapping("/expired")
        void expired() {
            throw new SampleExpiredException("s-1");
        }

        @GetMapping("/plain")
        void plain() {
            throw new ConflictException("plain");
        }

        @GetMapping("/indexed")
        void indexed() {
            throw ValidationException.at("entities.fixture[1].idExpression",
                    ValidationException.field("idExpression", "an expression is required for source value"));
        }
    }

    MockMvc mvc;

    @BeforeEach
    void setUp() {
        mvc = MockMvcBuilders.standaloneSetup(new Throwing()).setControllerAdvice(new GlobalExceptionHandler()).build();
    }

    @Test
    void reasonIsRenderedWhenSet() throws Exception {
        mvc.perform(get("/superseded"))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.errorCode").value("ERR_CONFLICT"))
                .andExpect(jsonPath("$.reason").value("superseded"));
    }

    @Test
    void reasonIsAbsentWhenUnset() throws Exception {
        mvc.perform(get("/plain"))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.reason").doesNotExist());
    }

    @Test
    void preconditionFailedCarriesTheCurrentVersion() throws Exception {
        mvc.perform(get("/precondition"))
                .andExpect(status().isPreconditionFailed())
                .andExpect(jsonPath("$.errorCode").value("ERR_PRECONDITION_FAILED"))
                .andExpect(jsonPath("$.type").value("https://joxette.dev/problems/precondition-failed"))
                .andExpect(jsonPath("$.currentVersion").value("bbbb"));
    }

    @Test
    void aConcurrentWriteIs412WithItsReasonAndNoCurrentVersion() throws Exception {
        mvc.perform(get("/concurrent"))
                .andExpect(status().isPreconditionFailed())
                .andExpect(jsonPath("$.reason").value("concurrent-write"))
                .andExpect(jsonPath("$.currentVersion").doesNotExist());
    }

    @Test
    void sampleExpiredIs410WithItsReason() throws Exception {
        mvc.perform(get("/expired"))
                .andExpect(status().isGone())
                .andExpect(jsonPath("$.errorCode").value("ERR_SAMPLE_EXPIRED"))
                .andExpect(jsonPath("$.reason").value("sample-expired"));
    }

    @Test
    void anIndexedFieldKeepsTheOriginalDetailAndMessage() throws Exception {
        ValidationException original = ValidationException.field("idExpression", "an expression is required for source value");
        assertThat(ValidationException.at("x", original).detail()).isEqualTo(original.detail());
        mvc.perform(get("/indexed"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.detail").value(original.detail()))
                .andExpect(jsonPath("$.errors[0].field").value("entities.fixture[1].idExpression"))
                .andExpect(jsonPath("$.errors[0].message").value("an expression is required for source value"));
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest=ProblemReasonExtensionTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: compilation FAILS (`withReason`, `PreconditionFailedException`, `SampleExpiredException`, `ValidationException.at` do not exist).

- [ ] **Step 3: Implement**

In `JoxetteException.java`, add below the `errorCode` field and after `errorCode()`:

```java
    /** Machine-readable sub-case rendered as the {@code reason} problem extension; null when unset. */
    private String reason;

    public String reason() {
        return reason;
    }

    /**
     * Sets the {@code reason} extension ({@code superseded}, {@code sample-expired}, {@code stamp-not-registered}, …) and
     * returns this exception, so {@code throw new ConflictException("…").withReason("superseded")} reads as one statement.
     */
    public JoxetteException withReason(String reason) {
        this.reason = reason;
        return this;
    }
```

In `ErrorCodes.java` add:

```java
    public static final String PRECONDITION_FAILED  = "ERR_PRECONDITION_FAILED";
    public static final String SAMPLE_EXPIRED       = "ERR_SAMPLE_EXPIRED";
```

In `ErrorTypes.java` add:

```java
    public static final URI PRECONDITION_FAILED  = URI.create("https://joxette.dev/problems/precondition-failed");
    public static final URI SAMPLE_EXPIRED       = URI.create("https://joxette.dev/problems/sample-expired");
```

Create `PreconditionFailedException.java`:

```java
package com.joxette.api.error;

import org.springframework.http.HttpStatus;

/** 412: an {@code If-Match} version no longer matches the stored rule list (spec 5.6). */
public class PreconditionFailedException extends JoxetteException {

    private final String currentVersion;

    public PreconditionFailedException(String detail, String currentVersion) {
        super(HttpStatus.PRECONDITION_FAILED, ErrorTypes.PRECONDITION_FAILED, "Precondition Failed", detail,
                ErrorCodes.PRECONDITION_FAILED);
        this.currentVersion = currentVersion;
    }

    /** The stored list's version now (the {@code currentVersion} extension). */
    public String currentVersion() {
        return currentVersion;
    }

    public static PreconditionFailedException listChanged(String what, String expected, String current) {
        return new PreconditionFailedException("The " + what + " changed: If-Match \"" + expected
                + "\" no longer matches the stored version \"" + current + "\"", current);
    }

    /**
     * A conditional write that lost to a concurrent writer of the same config database (DuckDB write-write conflict or a
     * constraint violation). The winner may not have committed yet, so no {@code currentVersion}: the client reloads.
     */
    public static JoxetteException concurrentWrite(String what) {
        return new PreconditionFailedException("The " + what + " were changed by a concurrent writer; reload and retry", null)
                .withReason("concurrent-write");
    }
}
```

Create `SampleExpiredException.java`:

```java
package com.joxette.api.error;

import org.springframework.http.HttpStatus;

/** 410: a preview {@code sampleId} this node does not hold (never issued here, expired or evicted); re-sample. */
public class SampleExpiredException extends JoxetteException {

    public SampleExpiredException(String sampleId) {
        super(HttpStatus.GONE, ErrorTypes.SAMPLE_EXPIRED, "Sample Expired",
                "Preview sample '" + sampleId + "' is not held by this node (expired or evicted); request a new sample",
                ErrorCodes.SAMPLE_EXPIRED);
        withReason("sample-expired");
    }
}
```

In `ValidationException.java` add:

```java
    /**
     * {@code original} reported for an indexed {@code field} ({@code fields[2].expression},
     * {@code entities.fixture[1].idExpression}): the detail and the message stay {@code original}'s.
     */
    public static ValidationException at(String field, ValidationException original) {
        String message = original.errors().isEmpty() ? original.detail() : original.errors().getFirst().get("message");
        return new ValidationException(original.detail(), List.of(Map.of("field", field, "message", message)));
    }
```

In `GlobalExceptionHandler.handleJoxette`, directly after the `errors` block, add:

```java
        if (ex.reason() != null) {
            body.setProperty("reason", ex.reason());
        }
        if (ex instanceof PreconditionFailedException p && p.currentVersion() != null) {
            body.setProperty("currentVersion", p.currentVersion());
        }
```

In `docs/error-handling.md`:
- in the "Error contract" table, after the `errors` row, add:
  `| \`reason\`      | string   | Joxette extension   | Machine-readable sub-case of the error, when it has one: \`superseded\`, \`sample-expired\`, \`stamp-not-registered\`, \`truncation-not-recorded\`, \`erasure-ledger-key-unset\`, \`erasure-ledger-key-missing\`. Clients match on \`errorCode\` first, then \`reason\`. Also \`concurrent-write\` (412) and \`erasure-not-recorded\` (503). |`
  `| \`currentVersion\` | string | Joxette extension | 412 only: the stored rule list's version now (see \`If-Match\` on the matcher and field \`PUT\`s). |`
- in the "Error code catalog" table, after `ERR_CONFLICT`, add:
  `| \`ERR_PRECONDITION_FAILED\`  | \`https://joxette.dev/problems/precondition-failed\`     | 412   | An \`If-Match\` version no longer matches the stored rule list (\`currentVersion\` names the stored one), or a concurrent writer won (\`reason: "concurrent-write"\`, no \`currentVersion\`: reload). |`
  `| \`ERR_SAMPLE_EXPIRED\`       | \`https://joxette.dev/problems/sample-expired\`          | 410   | A preview \`sampleId\` this node does not hold (expired after 5 min unused, evicted, or issued by another node); request a new sample. \`reason: "sample-expired"\`. |`

- [ ] **Step 4: Run test to verify it passes**

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest='ProblemReasonExtensionTest,GlobalExceptionHandlerTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS (6 new tests, existing handler tests unchanged).

- [ ] **Step 5: Commit**

```bash
git add joxette-service/src/main/java/com/joxette/api/error/JoxetteException.java \
  joxette-service/src/main/java/com/joxette/api/error/ErrorCodes.java \
  joxette-service/src/main/java/com/joxette/api/error/ErrorTypes.java \
  joxette-service/src/main/java/com/joxette/api/error/ValidationException.java \
  joxette-service/src/main/java/com/joxette/api/error/GlobalExceptionHandler.java \
  joxette-service/src/main/java/com/joxette/api/error/PreconditionFailedException.java \
  joxette-service/src/main/java/com/joxette/api/error/SampleExpiredException.java \
  joxette-service/src/test/java/com/joxette/api/error/ProblemReasonExtensionTest.java \
  docs/error-handling.md
git commit -m "Problem details: generic reason extension, 412 ERR_PRECONDITION_FAILED and 410 ERR_SAMPLE_EXPIRED

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task P1-2: Rule list versions (canonical JSON)

**Files:**
- Create: `joxette-service/src/main/java/com/joxette/management/RuleListVersion.java`
- Create: `joxette-service/src/main/java/com/joxette/management/IfMatch.java`
- Test: `joxette-service/src/test/java/com/joxette/management/RuleListVersionTest.java`

**Interfaces:**
- Consumes: `EntitySourceConfig.MatcherConfig`, `com.joxette.index.IndexedFieldConfig`.
- Produces:
  - `RuleListVersion.entityMatchers(List<EntitySourceConfig.MatcherConfig>): String`
  - `RuleListVersion.indexedFields(List<IndexedFieldConfig>): String`
  - `RuleListVersion.canonicalEntityMatchers(List<…>): String` and `canonicalIndexedFields(List<…>): String` (the canonical JSON, for tests and docs)
  - `static String RuleListVersion.version(ArrayNode canonical)` (package-visible building block; P2-1 adds `taggingRules`)
  - `IfMatch.parse(String header): String` — `null` for absent, blank or `*`; strips `W/` and quotes.

- [ ] **Step 1: Write the failing test**

```java
package com.joxette.management;

import com.joxette.index.IndexedFieldConfig;
import com.joxette.index.IndexedFieldType;
import com.joxette.management.EntitySourceConfig.MatcherConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/** Golden vectors: the format is fixed (spec 5.6); a change needs a new prefix. Computed independently with Python json.dumps. */
class RuleListVersionTest {

    static final MatcherConfig MARKET = new MatcherConfig(7, 0, "marketSet", IdSource.VALUE, "$.marketSet.fixtureId");
    static final MatcherConfig HEADER = new MatcherConfig(null, 1, null, IdSource.HEADER, "fixture-id");

    static Stream<Arguments> entityVectors() {
        return Stream.of(
                Arguments.of("empty", List.of(), "[]", "4f53cda18c2baa0c"),
                Arguments.of("two matchers", List.of(MARKET, HEADER),
                        "[{\"id\":7,\"idExpression\":\"$.marketSet.fixtureId\",\"idSource\":\"value\",\"messageType\":\"marketSet\"},"
                                + "{\"id\":null,\"idExpression\":\"fixture-id\",\"idSource\":\"header\",\"messageType\":null}]",
                        "1f72bd56c27016f0"),
                Arguments.of("renamed", List.of(new MatcherConfig(7, 0, "marketSet v2", IdSource.VALUE, "$.marketSet.fixtureId"), HEADER),
                        "[{\"id\":7,\"idExpression\":\"$.marketSet.fixtureId\",\"idSource\":\"value\",\"messageType\":\"marketSet v2\"},"
                                + "{\"id\":null,\"idExpression\":\"fixture-id\",\"idSource\":\"header\",\"messageType\":null}]",
                        "4aeadac2268fa0eb"),
                Arguments.of("reordered", List.of(HEADER, MARKET),
                        "[{\"id\":null,\"idExpression\":\"fixture-id\",\"idSource\":\"header\",\"messageType\":null},"
                                + "{\"id\":7,\"idExpression\":\"$.marketSet.fixtureId\",\"idSource\":\"value\",\"messageType\":\"marketSet\"}]",
                        "2cb6d5e5aa8db9a6"),
                Arguments.of("escaping", List.of(new MatcherConfig(3, 0, "quo\"te é", IdSource.KEY, null)),
                        "[{\"id\":3,\"idExpression\":null,\"idSource\":\"key\",\"messageType\":\"quo\\\"te é\"}]",
                        "13d2770d03432d28"));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("entityVectors")
    void entityMatcherVectors(String name, List<MatcherConfig> list, String canonical, String version) {
        assertThat(RuleListVersion.canonicalEntityMatchers(list)).isEqualTo(canonical);
        assertThat(RuleListVersion.entityMatchers(list)).isEqualTo(version);
    }

    @Test
    void ordinalsAreNotPartOfTheVersion() {
        MatcherConfig sameButOrdinal = new MatcherConfig(7, 5, "marketSet", IdSource.VALUE, "$.marketSet.fixtureId");
        assertThat(RuleListVersion.entityMatchers(List.of(sameButOrdinal))).isEqualTo(RuleListVersion.entityMatchers(List.of(MARKET)));
    }

    @Test
    void indexedFieldVector() {
        List<IndexedFieldConfig> fields = List.of(
                new IndexedFieldConfig("status", IdSource.VALUE, "$.status", IndexedFieldType.STRING),
                new IndexedFieldConfig("traceId", IdSource.HEADER, "x-trace-id", IndexedFieldType.STRING),
                new IndexedFieldConfig("k", IdSource.KEY, null, IndexedFieldType.LONG));
        assertThat(RuleListVersion.canonicalIndexedFields(fields)).isEqualTo(
                "[{\"expression\":\"$.status\",\"name\":\"status\",\"source\":\"value\",\"type\":\"string\"},"
                        + "{\"expression\":\"x-trace-id\",\"name\":\"traceId\",\"source\":\"header\",\"type\":\"string\"},"
                        + "{\"expression\":null,\"name\":\"k\",\"source\":\"key\",\"type\":\"long\"}]");
        assertThat(RuleListVersion.indexedFields(fields)).isEqualTo("03a89523e19c8920");
    }

    @ParameterizedTest(name = "[{0}] -> [{1}]")
    @CsvSource(value = {
            "'\"abc\"',abc",
            "'W/\"abc\"',abc",
            "abc,abc",
            "'*',NULL",
            "'  ',NULL",
            "NULL,NULL"}, nullValues = "NULL")
    void ifMatchParsing(String header, String expected) {
        assertThat(IfMatch.parse(header)).isEqualTo(expected);
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest=RuleListVersionTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: compilation FAILS (`RuleListVersion`, `IfMatch` missing).

- [ ] **Step 3: Implement**

`RuleListVersion.java`:

```java
package com.joxette.management;

import com.joxette.index.IndexedFieldConfig;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;

/**
 * Spec 5.6: a rule list's optimistic version, the first 16 lower-case hex characters of SHA-256 over the UTF-8 canonical
 * JSON of the stored list (array in evaluation/display order; every key present, null for absent, keys in lexicographic
 * order, Jackson's default writer, no ordinals). Unlike the stamp it covers names. The format is fixed: golden vectors in
 * {@code RuleListVersionTest} pin it; a change would need a new prefix.
 */
public final class RuleListVersion {

    private static final JsonMapper JSON = JsonMapper.builder().build();

    private RuleListVersion() {}

    public static String entityMatchers(List<EntitySourceConfig.MatcherConfig> list) {
        return version(entityArray(list));
    }

    public static String canonicalEntityMatchers(List<EntitySourceConfig.MatcherConfig> list) {
        return JSON.writeValueAsString(entityArray(list));
    }

    public static String indexedFields(List<IndexedFieldConfig> list) {
        return version(fieldArray(list));
    }

    public static String canonicalIndexedFields(List<IndexedFieldConfig> list) {
        return JSON.writeValueAsString(fieldArray(list));
    }

    private static ArrayNode entityArray(List<EntitySourceConfig.MatcherConfig> list) {
        ArrayNode array = JSON.createArrayNode();
        for (EntitySourceConfig.MatcherConfig m : list) {
            ObjectNode o = array.addObject();   // keys in lexicographic order
            putInt(o, "id", m.id());
            putText(o, "idExpression", m.idExpression());
            putText(o, "idSource", m.idSource() == null ? null : m.idSource().getValue());
            putText(o, "messageType", m.messageType());
        }
        return array;
    }

    private static ArrayNode fieldArray(List<IndexedFieldConfig> list) {
        ArrayNode array = JSON.createArrayNode();
        for (IndexedFieldConfig f : list) {
            ObjectNode o = array.addObject();
            putText(o, "expression", f.expression());
            putText(o, "name", f.name());
            putText(o, "source", f.source() == null ? null : f.source().getValue());
            putText(o, "type", f.type() == null ? null : f.type().wire());
        }
        return array;
    }

    static void putInt(ObjectNode o, String key, Integer value) {
        if (value == null) o.putNull(key);
        else o.put(key, value.intValue());
    }

    static void putText(ObjectNode o, String key, String value) {
        if (value == null) o.putNull(key);
        else o.put(key, value);
    }

    static String version(ArrayNode canonical) {
        byte[] json = JSON.writeValueAsString(canonical).getBytes(StandardCharsets.UTF_8);
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(json);
            return HexFormat.of().formatHex(digest).substring(0, 16);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    static ArrayNode newArray() {
        return JSON.createArrayNode();
    }
}
```

`IfMatch.java`:

```java
package com.joxette.management;

/** Parses an {@code If-Match} header into a bare rule-list version (spec 5.6). */
public final class IfMatch {

    private IfMatch() {}

    /** Null when the header is absent, blank or {@code *} (unconditional); otherwise the tag without {@code W/} and quotes. */
    public static String parse(String header) {
        if (header == null) return null;
        String v = header.trim();
        if (v.isEmpty() || v.equals("*")) return null;
        if (v.startsWith("W/")) v = v.substring(2).trim();
        if (v.length() >= 2 && v.startsWith("\"") && v.endsWith("\"")) v = v.substring(1, v.length() - 1);
        return v.isEmpty() ? null : v;
    }
}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest=RuleListVersionTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS (5 + 1 + 1 + 6 cases).

- [ ] **Step 5: Commit**

```bash
git add joxette-service/src/main/java/com/joxette/management/RuleListVersion.java \
  joxette-service/src/main/java/com/joxette/management/IfMatch.java \
  joxette-service/src/test/java/com/joxette/management/RuleListVersionTest.java
git commit -m "Rule list versions: canonical JSON with golden vectors, If-Match parsing

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task P1-3: Entity matcher list versions, `If-Match`, `ETag`, CORS

**Files:**
- Modify: `joxette-service/src/main/java/com/joxette/db/ConfigTransactions.java`
- Modify: `joxette-service/src/main/java/com/joxette/management/ConfigRepository.java`
- Modify: `joxette-service/src/main/java/com/joxette/management/EntitySourceConfig.java`
- Modify: `joxette-service/src/main/java/com/joxette/management/EntityController.java`
- Create: `joxette-service/src/main/java/com/joxette/management/MatcherResponse.java`
- Modify: `joxette-service/src/main/java/com/joxette/config/WebConfig.java`
- Modify: `docs/metadata-index.md`, `CLAUDE.md`, `docs/openapi.json` (regenerated)
- Test: `joxette-service/src/test/java/com/joxette/management/EntityControllerVersionsTest.java`
- Test: `joxette-service/src/test/java/com/joxette/management/ConfigRepositoryConditionalReplaceTest.java`
- Test: `joxette-service/src/test/java/com/joxette/config/WebConfigCorsTest.java`

**Interfaces:**
- Consumes: `RuleListVersion.entityMatchers`, `IfMatch.parse`, `PreconditionFailedException.listChanged` (P1-1, P1-2).
- Produces:
  - `ConfigTransactions.isWriteConflict(SQLException): boolean` (only DuckDB's "Conflict on …" / "write-write conflict"), `ConfigTransactions.isConstraintViolation(SQLException): boolean`, `ConfigTransactions.lostRace(SQLException): boolean` (either)
  - `ConfigRepository.VersionedMatchers(String version, List<EntitySourceConfig.MatcherConfig> matchers)` (record)
  - `ConfigRepository#versionedMatchers(String entityType, String topic): VersionedMatchers`
  - `ConfigRepository#replaceMatchers(String entityType, String topic, List<MatcherConfig> matchers, String ifMatch): VersionedMatchers` (the 3-arg form delegates with `null`)
  - `EntitySourceConfig#matchersVersion(): String` (serialized as `matchersVersion`, read-only)
  - `MatcherResponse(Integer id, Integer ordinal, String messageType, IdSource idSource, String idExpression, String listVersion)`
  - REST: `GET /v1/entities/{type}/sources/{topic}/matchers` → `{version, matchers}` + `ETag`; `PUT` accepts `If-Match`, answers the list + `ETag`; `POST`/`PATCH` bodies gain `listVersion` + `ETag`; `DELETE` → `204` + `ETag`.

- [ ] **Step 1: Write the failing tests**

`EntityControllerVersionsTest.java`:

```java
package com.joxette.management;

import com.joxette.api.error.GlobalExceptionHandler;
import com.joxette.config.JoxetteProperties;
import com.joxette.config.events.ConfigEventBus;
import com.joxette.db.SchemaManager;
import com.joxette.management.EntitySourceConfig.MatcherConfig;
import com.joxette.replay.KnownEntitiesRepository;
import com.joxette.support.DuckDBTestSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.sql.Connection;
import java.util.List;

import static org.mockito.Mockito.mock;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

class EntityControllerVersionsTest {

    Connection conn;
    ConfigRepository repo;
    MockMvc mvc;

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newConnection();
        repo = new ConfigRepository(conn, new JoxetteProperties());
        repo.upsertEntityType("fixture", 16);
        repo.upsertSource("fixture", "feed", "both", List.of(
                new MatcherConfig("marketSet", IdSource.VALUE, "$.marketSet.fixtureId"),
                new MatcherConfig("resultSet", IdSource.VALUE, "$.resultSet.fixtureId")));
        EntityController controller = new EntityController(repo, mock(SchemaManager.class), mock(ConfigEventBus.class),
                mock(KnownEntitiesRepository.class), conn, null, null);
        mvc = MockMvcBuilders.standaloneSetup(controller).setControllerAdvice(new GlobalExceptionHandler()).build();
    }

    @AfterEach
    void tearDown() throws Exception {
        conn.close();
    }

    String version() throws Exception {
        return RuleListVersion.entityMatchers(repo.listMatchers("fixture", "feed"));
    }

    @Test
    void getReturnsTheListWithItsVersionAndETag() throws Exception {
        String v = version();
        mvc.perform(get("/entities/fixture/sources/feed/matchers"))
                .andExpect(status().isOk())
                .andExpect(header().string("ETag", "\"" + v + "\""))
                .andExpect(jsonPath("$.version").value(v))
                .andExpect(jsonPath("$.matchers[0].messageType").value("marketSet"))
                .andExpect(jsonPath("$.matchers[1].ordinal").value(1));
    }

    @Test
    void getOfAnUnknownSourceIs404() throws Exception {
        mvc.perform(get("/entities/fixture/sources/nope/matchers")).andExpect(status().isNotFound());
    }

    @Test
    void sourcesCarryTheirMatchersVersion() throws Exception {
        mvc.perform(get("/entities/fixture/sources"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].matchersVersion").value(version()));
    }

    @ParameterizedTest(name = "If-Match {0}")
    @CsvSource({"current,200", "stale,412", "absent,200", "weak,200"})
    void putChecksIfMatch(String which, int expected) throws Exception {
        String v = version();
        String body = "[{\"idSource\":\"header\",\"idExpression\":\"fixture-id\"}]";
        var request = put("/entities/fixture/sources/feed/matchers").contentType(MediaType.APPLICATION_JSON).content(body);
        switch (which) {
            case "current" -> request.header("If-Match", "\"" + v + "\"");
            case "stale" -> request.header("If-Match", "\"0000000000000000\"");
            case "weak" -> request.header("If-Match", "W/\"" + v + "\"");
            default -> { }
        }
        var result = mvc.perform(request).andExpect(status().is(expected));
        if (expected == 200) {
            String after = version();
            result.andExpect(header().string("ETag", "\"" + after + "\""))
                    .andExpect(jsonPath("$[0].idExpression").value("fixture-id"));
        } else {
            result.andExpect(jsonPath("$.errorCode").value("ERR_PRECONDITION_FAILED"))
                    .andExpect(jsonPath("$.currentVersion").value(v));
            org.assertj.core.api.Assertions.assertThat(version()).isEqualTo(v);
        }
    }

    @Test
    void postAndPatchCarryTheListVersion() throws Exception {
        String afterPost = mvc.perform(post("/entities/fixture/sources/feed/matchers").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"idSource\":\"key\"}"))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.listVersion").value(version()))
                .andExpect(header().string("ETag", "\"" + version() + "\""))
                .andReturn().getResponse().getContentAsString();
        int id = repo.listMatchers("fixture", "feed").get(2).id();
        mvc.perform(patch("/entities/fixture/sources/feed/matchers/" + id).contentType(MediaType.APPLICATION_JSON)
                        .content("{\"messageType\":\"byKey\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.messageType").value("byKey"))
                .andExpect(jsonPath("$.listVersion").value(version()));
        org.assertj.core.api.Assertions.assertThat(afterPost).contains("listVersion");
    }

    @Test
    void deleteAnswers204WithTheNewVersionAsETag() throws Exception {
        int id = repo.listMatchers("fixture", "feed").getFirst().id();
        mvc.perform(delete("/entities/fixture/sources/feed/matchers/" + id))
                .andExpect(status().isNoContent())
                .andExpect(header().string("ETag", "\"" + version() + "\""));
    }
}
```

`ConfigRepositoryConditionalReplaceTest.java`:

```java
package com.joxette.management;

import com.joxette.api.error.PreconditionFailedException;
import com.joxette.config.JoxetteProperties;
import com.joxette.db.ConfigTransactions;
import com.joxette.management.EntitySourceConfig.MatcherConfig;
import com.joxette.support.DuckDBTestSupport;
import org.duckdb.DuckDBConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Two connections to one database stand for two writers of the config database ("simulated nodes", spec 16). */
class ConfigRepositoryConditionalReplaceTest {

    final JoxetteProperties props = new JoxetteProperties();
    Connection a;
    Connection b;
    ConfigRepository repoA;
    ConfigRepository repoB;

    @BeforeEach
    void setUp() throws Exception {
        a = DuckDBTestSupport.newConnection();
        b = ((DuckDBConnection) a).duplicate();
        repoA = new ConfigRepository(a, props);
        repoB = new ConfigRepository(b, props);
        repoA.upsertEntityType("fixture", 16);
        repoA.upsertSource("fixture", "feed", "both", List.of(new MatcherConfig("m1", IdSource.VALUE, "$.a")));
    }

    @AfterEach
    void tearDown() throws Exception {
        b.close();
        a.close();
    }

    @Test
    void twoConditionalReplacesOfTheSameVersion_exactlyOneSucceeds() throws Exception {
        String v0 = repoA.versionedMatchers("fixture", "feed").version();
        AtomicReference<Throwable> loser = new AtomicReference<>();
        ConfigTransactions.run(b, () -> {
            repoB.replaceMatchers("fixture", "feed", List.of(new MatcherConfig("fromB", IdSource.VALUE, "$.b")), v0);
            try {   // B has not committed yet: A read v0 too, and its delete collides with B's
                repoA.replaceMatchers("fixture", "feed", List.of(new MatcherConfig("fromA", IdSource.VALUE, "$.c")), v0);
            } catch (Throwable t) {
                loser.set(t);
            }
        });
        assertThat(loser.get()).isInstanceOfSatisfying(PreconditionFailedException.class, e -> {
            assertThat(e.reason()).isEqualTo("concurrent-write");
            assertThat(e.currentVersion()).isNull();
        });
        assertThat(repoA.listMatchers("fixture", "feed")).extracting(MatcherConfig::messageType).containsExactly("fromB");
    }

    @Test
    void twoConditionalWritersStartingFromAnEmptyList_exactlyOneSucceeds() throws Exception {
        repoA.upsertSource("fixture", "empty", "both", List.of());
        String v0 = repoA.versionedMatchers("fixture", "empty").version();
        AtomicReference<Throwable> loser = new AtomicReference<>();
        ConfigTransactions.run(b, () -> {
            repoB.replaceMatchers("fixture", "empty", List.of(new MatcherConfig("fromB", IdSource.VALUE, "$.b")), v0);
            try {   // both insert ordinal 0 of the pair: no rows to conflict on, the UNIQUE constraint decides
                repoA.replaceMatchers("fixture", "empty", List.of(new MatcherConfig("fromA", IdSource.VALUE, "$.c")), v0);
            } catch (Throwable t) {
                loser.set(t);
            }
        });
        assertThat(loser.get()).isInstanceOfSatisfying(PreconditionFailedException.class,
                e -> assertThat(e.reason()).isEqualTo("concurrent-write"));
        assertThat(repoA.listMatchers("fixture", "empty")).extracting(MatcherConfig::messageType).containsExactly("fromB");
    }

    @Test
    void aStaleVersionIsRefusedAndNamesTheCurrentOne() throws Exception {
        String v0 = repoA.versionedMatchers("fixture", "feed").version();
        ConfigRepository.VersionedMatchers after =
                repoB.replaceMatchers("fixture", "feed", List.of(new MatcherConfig("fromB", IdSource.VALUE, "$.b")), v0);
        assertThatThrownBy(() -> repoA.replaceMatchers("fixture", "feed",
                List.of(new MatcherConfig("fromA", IdSource.VALUE, "$.c")), v0))
                .isInstanceOfSatisfying(PreconditionFailedException.class,
                        e -> assertThat(e.currentVersion()).isEqualTo(after.version()));
    }

    @Test
    void withoutIfMatchTheReplaceIsUnconditional() throws Exception {
        repoB.replaceMatchers("fixture", "feed", List.of(new MatcherConfig("fromB", IdSource.VALUE, "$.b")), null);
        repoA.replaceMatchers("fixture", "feed", List.of(new MatcherConfig("fromA", IdSource.VALUE, "$.c")), null);
        assertThat(repoA.listMatchers("fixture", "feed")).extracting(MatcherConfig::messageType).containsExactly("fromA");
    }
}
```

`WebConfigCorsTest.java`:

```java
package com.joxette.config;

import org.junit.jupiter.api.Test;
import org.springframework.web.cors.CorsConfiguration;
import org.springframework.web.servlet.config.annotation.CorsRegistry;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class WebConfigCorsTest {

    static class Probe extends CorsRegistry {
        Map<String, CorsConfiguration> configs() {
            return getCorsConfigurations();
        }
    }

    @Test
    void patchIsAllowedAndTheETagIsExposed() {
        Probe registry = new Probe();
        new WebConfig(List.of("http://localhost:5173")).addCorsMappings(registry);
        CorsConfiguration c = registry.configs().get("/**");
        assertThat(c.getAllowedMethods()).contains("PATCH", "PUT", "DELETE");
        assertThat(c.getExposedHeaders()).contains("ETag");
    }
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest='EntityControllerVersionsTest,ConfigRepositoryConditionalReplaceTest,WebConfigCorsTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: compilation FAILS (`versionedMatchers`, 4-arg `replaceMatchers` missing).

- [ ] **Step 3: Implement**

`ConfigTransactions.java` — add:

```java
    /**
     * True when {@code e} is DuckDB's write-write conflict: another transaction (another connection to the same config
     * database) changed or deleted the same rows and has not committed, or committed first.
     */
    public static boolean isWriteConflict(SQLException e) {
        return messageContains(e, "Conflict on", "write-write conflict");
    }

    /** A PRIMARY KEY / UNIQUE violation, e.g. two writers that both started from an empty list inserting ordinal 0. */
    public static boolean isConstraintViolation(SQLException e) {
        return messageContains(e, "Constraint Error", "Duplicate key", "violates primary key", "violates unique");
    }

    /** Under {@code If-Match}, both mean a concurrent writer won: 412 {@code concurrent-write}. */
    public static boolean lostRace(SQLException e) {
        return isWriteConflict(e) || isConstraintViolation(e);
    }

    private static boolean messageContains(Throwable e, String... needles) {
        for (Throwable t = e; t != null; t = t.getCause()) {
            String m = t.getMessage();
            if (m == null) continue;
            for (String n : needles) if (m.contains(n)) return true;
        }
        return false;
    }
```

`ConfigRepository.java` — add the imports `com.joxette.api.error.PreconditionFailedException` and `com.joxette.db.ConfigTransactions`, then replace the existing `replaceMatchers(String, String, List)` with:

```java
    /** A pair's stored list with its version (spec 5.6). */
    public record VersionedMatchers(String version, List<EntitySourceConfig.MatcherConfig> matchers) {}

    public VersionedMatchers versionedMatchers(String entityType, String topic) throws SQLException {
        List<EntitySourceConfig.MatcherConfig> list = listMatchers(entityType, topic);
        return new VersionedMatchers(RuleListVersion.entityMatchers(list), list);
    }

    /**
     * Replaces the pair's matchers by {@code matchers}, ordinal = list index. An entry carrying one of the pair's ids
     * keeps it; an entry without one gets a new id; the pair's other matchers are deleted. This is also the reorder
     * operation.
     */
    public List<EntitySourceConfig.MatcherConfig> replaceMatchers(String entityType, String topic,
            List<EntitySourceConfig.MatcherConfig> matchers) throws SQLException {
        return replaceMatchers(entityType, topic, matchers, null).matchers();
    }

    /**
     * As {@link #replaceMatchers(String, String, List)}, conditional on {@code ifMatch} (null: unconditional). The read,
     * the version check and the rewrite run in ONE transaction on this repository's connection, so the check holds
     * against every writer of this config database: a version mismatch, or DuckDB's write-write conflict with a
     * concurrent transaction on another connection (a write-write conflict, or a constraint violation when both started
     * from the same list), is a 412 and nothing changes: a mismatch names {@code currentVersion}, a lost race answers
     * {@code reason: "concurrent-write"} without one (the winner may not have committed yet).
     */
    public VersionedMatchers replaceMatchers(String entityType, String topic,
            List<EntitySourceConfig.MatcherConfig> matchers, String ifMatch) throws SQLException {
        validateMatchers(matchers);
        synchronized (duckDB) {
            try {
                inTransaction(() -> {
                    List<EntitySourceConfig.MatcherConfig> current = listMatchers(entityType, topic);
                    String version = RuleListVersion.entityMatchers(current);
                    if (ifMatch != null && !ifMatch.equals(version)) {
                        throw PreconditionFailedException.listChanged("matchers of " + entityType + "/" + topic, ifMatch, version);
                    }
                    Set<Integer> own = new HashSet<>();
                    for (EntitySourceConfig.MatcherConfig m : current) own.add(m.id());
                    Set<Integer> listed = new HashSet<>();
                    for (EntitySourceConfig.MatcherConfig m : matchers) {
                        if (m.id() == null) continue;
                        if (!own.contains(m.id())) {
                            throw ValidationException.field("matchers",
                                    "matcher id " + m.id() + " does not belong to " + entityType + "/" + topic);
                        }
                        if (!listed.add(m.id())) {
                            throw ValidationException.field("matchers", "matcher id " + m.id() + " is listed more than once");
                        }
                    }
                    rewriteMatchers(entityType, topic, matchers);
                });
            } catch (SQLException e) {
                if (ifMatch != null && ConfigTransactions.lostRace(e)) {
                    throw PreconditionFailedException.concurrentWrite("matchers of " + entityType + "/" + topic);
                }
                throw e;
            }
            return versionedMatchers(entityType, topic);
        }
    }
```

`EntitySourceConfig.java` — add the imports `com.fasterxml.jackson.annotation.JsonProperty` and, inside the record body (after `MatcherConfig`):

```java
    /** The matcher list's version (spec 5.6): send it as {@code If-Match} on {@code PUT …/matchers}. */
    @JsonProperty(value = "matchersVersion", access = JsonProperty.Access.READ_ONLY)
    public String matchersVersion() {
        return RuleListVersion.entityMatchers(matchers);
    }
```

`MatcherResponse.java`:

```java
package com.joxette.management;

import com.fasterxml.jackson.annotation.JsonInclude;

/** A matcher as {@code POST}/{@code PATCH …/matchers} answer it: the stored matcher plus its list's new version. */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record MatcherResponse(Integer id, Integer ordinal, String messageType, IdSource idSource, String idExpression,
                              String listVersion) {

    public static MatcherResponse of(EntitySourceConfig.MatcherConfig m, String listVersion) {
        return new MatcherResponse(m.id(), m.ordinal(), m.messageType(), m.idSource(), m.idExpression(), listVersion);
    }
}
```

`EntityController.java`:
1. Add the GET endpoint (above `replaceMatchers`):

```java
    @GetMapping(value = "/{type}/sources/{topic}/matchers", produces = MediaType.APPLICATION_JSON_VALUE)
    @Operation(summary = "The pair's ordered matchers with their list version",
            description = "`{version, matchers}`; the version is also the `ETag`. Send it as `If-Match` on `PUT …/matchers`.")
    public ResponseEntity<ConfigRepository.VersionedMatchers> getMatchers(@PathVariable String type,
                                                                          @PathVariable String topic) throws SQLException {
        requireSource(type, topic);
        ConfigRepository.VersionedMatchers v = config.versionedMatchers(type, topic);
        return ResponseEntity.ok().eTag(v.version()).body(v);
    }
```

2. Replace `replaceMatchers` with:

```java
    @PutMapping(value = "/{type}/sources/{topic}/matchers",
                consumes = MediaType.APPLICATION_JSON_VALUE,
                produces = MediaType.APPLICATION_JSON_VALUE)
    @Operation(summary = "Replace the ordered matcher list (also reorders)",
            description = "With `If-Match: \"<version>\"` the replace is conditional: a stored list whose version differs "
                    + "answers 412 ERR_PRECONDITION_FAILED with `currentVersion`. The new version is the `ETag`.")
    public ResponseEntity<List<EntitySourceConfig.MatcherConfig>> replaceMatchers(
            @PathVariable String type,
            @PathVariable String topic,
            @RequestHeader(value = "If-Match", required = false) String ifMatch,
            @RequestBody List<ReplaceMatcherEntry> body) throws SQLException {
        if (body.contains(null)) throw ValidationException.field("matchers", "entries must not be null");
        List<EntitySourceConfig.MatcherConfig> list = body.stream()
                .map(e -> new EntitySourceConfig.MatcherConfig(e.id(), null, e.messageType(), parseSource(e.idSource()),
                        e.idExpression()))
                .toList();
        ConfigRepository.VersionedMatchers stored;
        synchronized (duckDB) {
            requireSource(type, topic);
            stored = config.replaceMatchers(type, topic, list, IfMatch.parse(ifMatch));
        }
        publish(type, "source_updated");
        return ResponseEntity.ok().eTag(stored.version()).body(stored.matchers());
    }
```

3. In `addMatcher`, change the return type to `ResponseEntity<MatcherResponse>`; declare `String listVersion;` next to `stored` and, as the last statement inside the existing `synchronized (duckDB)` block (right after `stored = …`), add `listVersion = config.versionedMatchers(type, topic).version();` so the version describes exactly this write's list. Then change the two returns to:

```java
        if (!inPlace) {
            publish(type, "source_added");
            return ResponseEntity.status(201).eTag(listVersion).body(MatcherResponse.of(stored, listVersion));
        }
        int id = stored.id();
        warnDeprecated("POST", type, topic, "Deprecated: POST …/matchers with existing messageType '{}' updated matcher "
                + "{} of {}/{} in place; use PATCH …/matchers/{} (the next release always inserts)",
                label, id, type, topic, id);
        publish(type, "source_updated");
        return ResponseEntity.status(201).eTag(listVersion).header("Deprecation", "true")
                .header("Link", successorLink(type, topic, id)).body(MatcherResponse.of(stored, listVersion));
```

4. Replace `patchMatcher`'s signature and body end:

```java
    public ResponseEntity<MatcherResponse> patchMatcher(
            @PathVariable String type,
            @PathVariable String topic,
            @PathVariable int id,
            @RequestBody PatchMatcherRequest body) throws SQLException {
        config.findEntityType(type).orElseThrow(() -> ResourceNotFoundException.entityType(type));
        EntitySourceConfig.MatcherConfig updated;
        String listVersion;
        synchronized (duckDB) {   // the version read in the same critical section as the write
            updated = config.updateMatcher(type, topic, id, body.messageType(), parseSource(body.idSource()), body.idExpression());
            listVersion = config.versionedMatchers(type, topic).version();
        }
        publish(type, "source_updated");
        return ResponseEntity.ok().eTag(listVersion).body(MatcherResponse.of(updated, listVersion));
    }
```

5. In `deleteMatcher`, read the version inside the same `synchronized (duckDB)` as the delete. The numeric branch becomes:

```java
        if (segment.matches("[0-9]{1,9}")) {
            String version;
            synchronized (duckDB) {
                if (!config.deleteMatcherById(type, topic, Integer.parseInt(segment))) {
                    throw new ResourceNotFoundException("No matcher " + segment + " for " + type + "/" + topic);
                }
                version = config.versionedMatchers(type, topic).version();
            }
            publish(type, "source_deleted");
            return ResponseEntity.noContent().eTag(version).build();
        }
```
and in the deprecated label branch declare `String version;`, add `version = config.versionedMatchers(type, topic).version();` as the last statement inside its existing `synchronized (duckDB)` block, and end with:
```java
        publish(type, "source_deleted");
        return ResponseEntity.noContent().eTag(version).header("Deprecation", "true")
                .header("Link", successorLink(type, topic, id)).build();
```

6. Update the class Javadoc's endpoint list with `GET    /entities/{type}/sources/{t}/matchers        the ordered list and its version (ETag)`.

`WebConfig.addCorsMappings` — replace the body with:

```java
        registry.addMapping("/**")
                .allowedOrigins(allowedOrigins.toArray(String[]::new))
                .allowedMethods("GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "HEAD")
                .allowedHeaders("*")
                .exposedHeaders("ETag")
                .allowCredentials(false)
                .maxAge(3600);
```

`docs/metadata-index.md` — append at the end:

```markdown
## Matcher editor (P1)

### Rule list versions and `If-Match`

Every rule list has a version: the first 16 hex characters of SHA-256 over its canonical JSON (an array in evaluation
order; keys in lexicographic order, every key present, `null` for absent; ordinals excluded). Entity matchers hash
`{id, idExpression, idSource, messageType}`, so a rename changes the version but not the stamp.

- `GET /v1/entities/{type}/sources/{topic}/matchers` → `{version, matchers}` and `ETag: "<version>"`;
  `GET /v1/entities/{type}/sources` adds `matchersVersion` per source.
- `PUT …/matchers` accepts `If-Match: "<version>"`: read, compare and replace run in one transaction on the config
  connection; a mismatch is `412 ERR_PRECONDITION_FAILED` with `currentVersion`; losing to a concurrent writer of the
  same config database (write-write conflict, or a constraint violation when both started from the same list) is `412`
  with `reason: "concurrent-write"` and no `currentVersion`: reload. Without `If-Match` the `PUT` is unconditional.
- `PUT` answers the list with the new version as `ETag`; `POST`/`PATCH` bodies add `listVersion`; `DELETE` answers `204`
  with the new version as `ETag`.
- The config database is per process in multi-node deployments, so the check is per node until the config tables are
  shared (spec 19).
```

`CLAUDE.md` — in "Entity Type Management", after the `DELETE /entities/{entity_type}/sources/{topic}` row add:
`| GET | \`/entities/{entity_type}/sources/{topic}/matchers\` | Ordered matchers with their list \`version\` (\`ETag\`); \`PUT\` takes \`If-Match\` (412 on a stale version) |`

- [ ] **Step 4: Run tests to verify they pass**

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest='EntityControllerVersionsTest,ConfigRepositoryConditionalReplaceTest,WebConfigCorsTest,EntityControllerMatchersTest,ConfigRepositoryMatchersTest,ConfigRepositoryMatcherOrdinalTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS.

- [ ] **Step 5: Regenerate the OpenAPI document**

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service verify -Dit.test=SpringDocIT -Dtest=NoSuchTest -Dsurefire.failIfNoSpecifiedTests=false -Dfailsafe.failIfNoSpecifiedTests=false && git diff --stat docs/openapi.json`
Expected: BUILD SUCCESS; `docs/openapi.json` changed (new `getMatchers` operation, `VersionedMatchers`, `MatcherResponse`, `matchersVersion`, `If-Match` parameter).

- [ ] **Step 6: Commit**

```bash
git add joxette-service/src/main/java/com/joxette/db/ConfigTransactions.java \
  joxette-service/src/main/java/com/joxette/management/ConfigRepository.java \
  joxette-service/src/main/java/com/joxette/management/EntitySourceConfig.java \
  joxette-service/src/main/java/com/joxette/management/EntityController.java \
  joxette-service/src/main/java/com/joxette/management/MatcherResponse.java \
  joxette-service/src/main/java/com/joxette/config/WebConfig.java \
  joxette-service/src/test/java/com/joxette/management/EntityControllerVersionsTest.java \
  joxette-service/src/test/java/com/joxette/management/ConfigRepositoryConditionalReplaceTest.java \
  joxette-service/src/test/java/com/joxette/config/WebConfigCorsTest.java \
  docs/metadata-index.md CLAUDE.md docs/openapi.json
git commit -m "Entity matchers: list versions, If-Match in one transaction, ETag, CORS PATCH

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task P1-4: Indexed field list versions, `If-Match`, and the `stamp-not-registered` reason

**Files:**
- Modify: `joxette-service/src/main/java/com/joxette/index/IndexConfigRepository.java`
- Modify: `joxette-service/src/main/java/com/joxette/index/TopicIndexController.java`
- Modify: `docs/metadata-index.md`, `docs/openapi.json` (regenerated)
- Test: `joxette-service/src/test/java/com/joxette/index/TopicIndexControllerVersionsTest.java`

**Interfaces:**
- Consumes: `RuleListVersion.indexedFields`, `IfMatch.parse`, `PreconditionFailedException.listChanged/concurrentWrite`, `ConfigTransactions.lostRace`, `JoxetteException#withReason` (P1-1..P1-3); `TopicIndexControllerTest.FlakyIndexConfigRepository` (existing test helper, same package).
- Produces:
  - `IndexConfigRepository.VersionedFields(String version, List<IndexedFieldConfig> fields)` (record), `versionedFields(String topic)`, `replaceFields(String topic, List<IndexedFieldConfig> fields, String ifMatch)` (the 2-arg form delegates with `null`).
  - `TopicIndexController.IndexPlanResponse` gains `String fieldsVersion` and `List<IndexedFieldConfig> storedFields` (the stored list the version covers; equal to `fields` unless this node's plan failed).
  - `TopicIndexController.FieldResponse(String name, IdSource source, String expression, IndexedFieldType type, String listVersion)`.
  - REST: `PUT /v1/topics/{topic}/index/fields` takes `If-Match`, answers the list + `ETag`; `POST`/`PATCH` bodies gain `listVersion` + `ETag`; `DELETE` → `204` + `ETag`; the plan-not-applied `503` carries `reason: "stamp-not-registered"`.

- [ ] **Step 1: Write the failing test**

```java
package com.joxette.index;

import com.joxette.api.error.GlobalExceptionHandler;
import com.joxette.config.JoxetteProperties;
import com.joxette.config.events.ConfigEventBus;
import com.joxette.db.SchemaManager;
import com.joxette.management.ConfigRepository;
import com.joxette.management.IdSource;
import com.joxette.management.RuleListVersion;
import com.joxette.metrics.JoxetteMetrics;
import com.joxette.replay.EntityIdExtractor;
import com.joxette.replay.MessageRouter;
import com.joxette.support.DuckDBTestSupport;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.sql.Connection;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

class TopicIndexControllerVersionsTest {

    Connection conn;
    TopicIndexControllerTest.FlakyIndexConfigRepository index;
    MockMvc mvc;

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newConnection();
        JoxetteProperties props = new JoxetteProperties();
        ConfigRepository config = new ConfigRepository(conn, props);
        index = new TopicIndexControllerTest.FlakyIndexConfigRepository(conn, props);
        config.upsertTopic("feed", "general", false);
        index.replaceFields("feed", List.of(new IndexedFieldConfig("status", IdSource.VALUE, "$.status", IndexedFieldType.STRING)));
        MessageRouter router = new MessageRouter(config, new EntityIdExtractor(), new JoxetteMetrics(new SimpleMeterRegistry()), index, props);
        router.reload();
        TopicIndexController controller = new TopicIndexController(config, index, router, mock(ConfigEventBus.class),
                mock(SchemaManager.class), props);
        mvc = MockMvcBuilders.standaloneSetup(controller).setControllerAdvice(new GlobalExceptionHandler()).build();
    }

    @AfterEach
    void tearDown() throws Exception {
        conn.close();
    }

    String version() throws Exception {
        return RuleListVersion.indexedFields(index.listFields("feed"));
    }

    @Test
    void thePlanCarriesTheStoredFieldsAndTheirVersion() throws Exception {
        mvc.perform(get("/topics/feed/index"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.fieldsVersion").value(version()))
                .andExpect(jsonPath("$.storedFields[0].name").value("status"));
    }

    @ParameterizedTest(name = "If-Match {0}")
    @CsvSource({"current,200", "stale,412", "absent,200"})
    void putChecksIfMatch(String which, int expected) throws Exception {
        String v = version();
        var request = put("/topics/feed/index/fields").contentType(MediaType.APPLICATION_JSON)
                .content("[{\"name\":\"code\",\"source\":\"value\",\"expression\":\"$.code\",\"type\":\"long\"}]");
        if (which.equals("current")) request.header("If-Match", "\"" + v + "\"");
        if (which.equals("stale")) request.header("If-Match", "\"ffffffffffffffff\"");
        var result = mvc.perform(request).andExpect(status().is(expected));
        if (expected == 200) {
            result.andExpect(header().string("ETag", "\"" + version() + "\"")).andExpect(jsonPath("$[0].name").value("code"));
        } else {
            result.andExpect(jsonPath("$.currentVersion").value(v));
            assertThat(version()).isEqualTo(v);
        }
    }

    @Test
    void postPatchAndDeleteCarryTheNewVersion() throws Exception {
        mvc.perform(post("/topics/feed/index/fields").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"code\",\"source\":\"value\",\"expression\":\"$.code\",\"type\":\"long\"}"))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.listVersion").value(version()))
                .andExpect(header().string("ETag", "\"" + version() + "\""));
        mvc.perform(patch("/topics/feed/index/fields/code").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"expression\":\"$.c\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.expression").value("$.c"))
                .andExpect(jsonPath("$.listVersion").value(version()));
        mvc.perform(delete("/topics/feed/index/fields/code"))
                .andExpect(status().isNoContent())
                .andExpect(header().string("ETag", "\"" + version() + "\""));
    }

    @Test
    void aStoredListWhoseStampCannotBeRegisteredIs503WithItsReason() throws Exception {
        index.failRegistration = true;
        mvc.perform(put("/topics/feed/index/fields").contentType(MediaType.APPLICATION_JSON)
                        .content("[{\"name\":\"code\",\"source\":\"value\",\"expression\":\"$.code\",\"type\":\"long\"}]"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.errorCode").value("ERR_UPSTREAM_UNAVAILABLE"))
                .andExpect(jsonPath("$.reason").value("stamp-not-registered"));
        assertThat(index.listFields("feed")).extracting(IndexedFieldConfig::name).containsExactly("code");
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest=TopicIndexControllerVersionsTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: FAIL (no `fieldsVersion`, no `If-Match` handling, no `reason`).

- [ ] **Step 3: Implement**

`IndexConfigRepository.java` — add imports `com.joxette.api.error.PreconditionFailedException` and `com.joxette.management.RuleListVersion`, then replace `replaceFields` with:

```java
    /** A topic's stored fields with their list version (spec 5.6). */
    public record VersionedFields(String version, List<IndexedFieldConfig> fields) {}

    public VersionedFields versionedFields(String topic) throws SQLException {
        List<IndexedFieldConfig> fields = listFields(topic);
        return new VersionedFields(RuleListVersion.indexedFields(fields), fields);
    }

    /** Replaces the topic's fields; ordinal = list index. Callers validate first (the API layer). */
    public void replaceFields(String topic, List<IndexedFieldConfig> fields) throws SQLException {
        replaceFields(topic, fields, null);
    }

    /**
     * As {@link #replaceFields(String, List)}, conditional on {@code ifMatch} (null: unconditional): read, compare and
     * replace in ONE transaction on the config connection; a mismatch is 412 with {@code currentVersion}, losing to a
     * concurrent writer is 412 {@code concurrent-write}; nothing changes.
     */
    public void replaceFields(String topic, List<IndexedFieldConfig> fields, String ifMatch) throws SQLException {
        synchronized (duckDB) {
            try {
                ConfigTransactions.run(duckDB, () -> {
                    if (ifMatch != null) {
                        String current = RuleListVersion.indexedFields(listFields(topic));
                        if (!ifMatch.equals(current)) {
                            throw PreconditionFailedException.listChanged("indexed fields of topic '" + topic + "'", ifMatch, current);
                        }
                    }
                    try (PreparedStatement del = duckDB.prepareStatement("DELETE FROM topic_indexed_fields WHERE topic = ?")) {
                        del.setString(1, topic);
                        del.executeUpdate();
                    }
                    if (fields.isEmpty()) return;
                    try (PreparedStatement ins = duckDB.prepareStatement("""
                            INSERT INTO topic_indexed_fields (topic, name, ordinal, source, expression, type)
                            VALUES (?, ?, ?, ?, ?, ?)""")) {
                        for (int i = 0; i < fields.size(); i++) {
                            IndexedFieldConfig f = fields.get(i);
                            ins.setString(1, topic);
                            ins.setString(2, f.name());
                            ins.setInt(3, i);
                            ins.setString(4, f.source().getValue());
                            ins.setString(5, f.source() == IdSource.KEY ? null : f.expression());
                            ins.setString(6, f.type().wire());
                            ins.addBatch();
                        }
                        ins.executeBatch();
                    }
                });
            } catch (SQLException e) {
                if (ifMatch != null && ConfigTransactions.lostRace(e)) {
                    throw PreconditionFailedException.concurrentWrite("indexed fields of topic '" + topic + "'");
                }
                throw e;
            }
        }
    }
```

`TopicIndexController.java`:
1. Add imports `com.fasterxml.jackson.annotation.JsonInclude`, `com.joxette.management.IfMatch`.
2. Replace the `IndexPlanResponse` record and add `FieldResponse`:

```java
    public record IndexPlanResponse(boolean enabled, String stamp, List<IndexedFieldConfig> fields,
                                    List<EntityPlan> entities, boolean variantShredding,
                                    String fieldsVersion, List<IndexedFieldConfig> storedFields) {}

    /** A field as {@code POST}/{@code PATCH …/fields} answer it: the stored field and its list's new version. */
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record FieldResponse(String name, IdSource source, String expression, IndexedFieldType type, String listVersion) {
        static FieldResponse of(IndexedFieldConfig f, String listVersion) {
            return new FieldResponse(f.name(), f.source(), f.expression(), f.type(), listVersion);
        }
    }
```

3. `getIndexPlan` body:

```java
        requireTopic(topic);
        TopicIndexPlan plan = router.snapshot().plan(topic);
        IndexConfigRepository.VersionedFields stored = index.versionedFields(topic);
        return new IndexPlanResponse(properties.getIndex().isEnabled(), plan.isEmpty() ? null : plan.stamp(), plan.fields(),
                plan.entities().stream().map(r -> new EntityPlan(r.entityType(), r.matchers())).toList(),
                schemaManager.isVariantShredding(), stored.version(), stored.fields());
```

4. `replaceIndexFields`:

```java
    @Operation(summary = "Replace the ordered list of indexed fields (also reorders)",
            description = "With `If-Match: \"<version>\"` (the plan's `fieldsVersion`) the replace is conditional: 412 "
                    + "ERR_PRECONDITION_FAILED with `currentVersion` when the stored list changed. The new version is the "
                    + "`ETag`. A 503 with `reason: \"stamp-not-registered\"` means the list WAS stored but this node "
                    + "records the topic without metadata until its next reload.")
    @PutMapping(value = "/fields", consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<List<IndexedFieldConfig>> replaceIndexFields(@PathVariable String topic,
            @RequestHeader(value = "If-Match", required = false) String ifMatch,
            @RequestBody List<FieldRequest> body) throws SQLException {
        requireTopic(topic);
        if (body.stream().anyMatch(Objects::isNull)) {
            throw ValidationException.field("fields", "must not contain null entries");
        }
        List<IndexedFieldConfig> stored = write(topic, body.stream().map(TopicIndexController::toField).toList(),
                IfMatch.parse(ifMatch));
        return ResponseEntity.ok().eTag(RuleListVersion.indexedFields(stored)).body(stored);
    }
```
(add `import com.joxette.management.RuleListVersion;`)

5. Every version a response names is computed under the controller's `writeLock`, from the list the write itself
re-read (no other field write of this node can run in between). Replace `edit(...)` and the three single-field
endpoints with:

```java
    /** Read-modify-write of the stored list under the write lock; returns the new list's version (read in the lock). */
    private String edit(String topic, Consumer<List<IndexedFieldConfig>> change) throws SQLException {
        writeLock.lock();
        try {
            List<IndexedFieldConfig> list = new ArrayList<>(index.listFields(topic));
            change.accept(list);
            return RuleListVersion.indexedFields(write(topic, list, null));
        } finally {
            writeLock.unlock();
        }
    }

    @Operation(summary = "Add one indexed field (optional 0-based position, default: append)")
    @PostMapping(value = "/fields", consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<FieldResponse> addIndexField(@PathVariable String topic, @RequestBody FieldRequest body) throws SQLException {
        requireTopic(topic);
        IndexedFieldConfig field = toField(body);
        String listVersion = edit(topic, list -> {
            int at = body.position() == null ? list.size() : body.position();
            if (at < 0 || at > list.size()) throw ValidationException.field("position", "must be between 0 and " + list.size());
            list.add(at, field);
        });
        return ResponseEntity.status(201).eTag(listVersion).body(FieldResponse.of(field, listVersion));
    }

    @Operation(summary = "Change an indexed field's source or expression (its type can't change)")
    @PatchMapping(value = "/fields/{name}", consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<FieldResponse> patchIndexField(@PathVariable String topic, @PathVariable String name,
                                                         @RequestBody FieldPatch body) throws SQLException {
        requireTopic(topic);
        IndexedFieldConfig[] updated = new IndexedFieldConfig[1];
        String listVersion = edit(topic, list -> {
            int i = indexOf(list, name);
            if (i < 0) throw new ResourceNotFoundException("No indexed field '" + name + "' on topic " + topic);
            IndexedFieldConfig old = list.get(i);
            IdSource source = body.source() == null ? old.source() : parseSource(body.source());
            String expression = body.expression() != null ? body.expression()
                    : source == old.source() ? old.expression() : null;
            updated[0] = normalize(new IndexedFieldConfig(name, source, expression, old.type()));
            list.set(i, updated[0]);
        });
        return ResponseEntity.ok().eTag(listVersion).body(FieldResponse.of(updated[0], listVersion));
    }

    @Operation(summary = "Remove one indexed field (rows that carry it keep it)")
    @DeleteMapping("/fields/{name}")
    public ResponseEntity<Void> deleteIndexField(@PathVariable String topic, @PathVariable String name) throws SQLException {
        requireTopic(topic);
        String listVersion = edit(topic, list -> {
            int i = indexOf(list, name);
            if (i < 0) throw new ResourceNotFoundException("No indexed field '" + name + "' on topic " + topic);
            list.remove(i);
        });
        return ResponseEntity.noContent().eTag(listVersion).build();
    }
```

6. Rename `write(String, List)` to `write(String topic, List<IndexedFieldConfig> fields, String ifMatch)` (it keeps
returning the re-read stored list), call `index.replaceFields(topic, fields, ifMatch)` in place of
`index.replaceFields(topic, fields)`, and change the 503 throw to:

```java
                throw new UpstreamUnavailableException("The indexed fields of topic '" + topic + "' were stored, but its "
                        + "index plan could not be applied on this node (the plan could not be built or its config stamp "
                        + "could not be registered; see the joxette.index.plan.failures metric and the log). The topic "
                        + "records without metadata until a later reload applies it; the next config change or periodic "
                        + "reload retries.").withReason("stamp-not-registered");
```

`docs/metadata-index.md` — under "### Rule list versions and `If-Match`" append:

```markdown
- Indexed fields: `GET /v1/topics/{topic}/index` adds `fieldsVersion` and `storedFields` (the stored list the version
  covers; `fields` is this node's applied plan) in the body only. `PUT …/index/fields` takes `If-Match`; `POST`/`PATCH`
  add `listVersion`; `DELETE` carries `ETag`. A `503` with `reason: "stamp-not-registered"` means the list was stored and
  this node records the topic without metadata until its next reload; any other `503` may mean nothing was stored.
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest='TopicIndexControllerVersionsTest,TopicIndexControllerTest,IndexConfigRepositoryTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS.

- [ ] **Step 5: Regenerate the OpenAPI document**

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service verify -Dit.test=SpringDocIT -Dtest=NoSuchTest -Dsurefire.failIfNoSpecifiedTests=false -Dfailsafe.failIfNoSpecifiedTests=false && git diff --stat docs/openapi.json`
Expected: BUILD SUCCESS; `docs/openapi.json` gains `fieldsVersion`, `storedFields`, `FieldResponse`, `If-Match`.

- [ ] **Step 6: Commit**

```bash
git add joxette-service/src/main/java/com/joxette/index/IndexConfigRepository.java \
  joxette-service/src/main/java/com/joxette/index/TopicIndexController.java \
  joxette-service/src/test/java/com/joxette/index/TopicIndexControllerVersionsTest.java \
  docs/metadata-index.md docs/openapi.json
git commit -m "Indexed fields: list versions, If-Match, ETag and the stamp-not-registered 503 reason

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task P1-5: `StreamQueryExecutor` shared deadline and cancel token

**Files:**
- Create: `joxette-service/src/main/java/com/joxette/timeline/Deadline.java`
- Create: `joxette-service/src/main/java/com/joxette/timeline/CancelToken.java`
- Create: `joxette-service/src/main/java/com/joxette/timeline/QueryCancelledException.java`
- Modify: `joxette-service/src/main/java/com/joxette/timeline/StreamQueryExecutor.java`
- Test: `joxette-service/src/test/java/com/joxette/timeline/StreamQueryExecutorDeadlineTest.java`

**Interfaces:**
- Consumes: nothing new.
- Produces:
  - `record Deadline(long atNanos, Duration budget)`: `static Deadline in(Duration budget)`, `long remainingNanos()`, `Duration remaining()`, `boolean expired()`.
  - `final class CancelToken`: `void cancel()`, `boolean isCancelled()`, `Runnable onCancel(Runnable listener)` (runs at once when already cancelled; returns the unregister action).
  - `QueryCancelledException extends RuntimeException` (thrown when the token cancels a query; not a `JoxetteException`: callers translate it).
  - `<T> T StreamQueryExecutor#query(SqlQuery q, RowMapper<T> mapper, Deadline deadline, CancelToken token)`; the 2-arg form is `query(q, mapper, Deadline.in(timeout), new CancelToken())`.

- [ ] **Step 1: Write the failing test**

```java
package com.joxette.timeline;

import com.joxette.api.error.UpstreamUnavailableException;
import com.joxette.support.DuckDBTestSupport;
import org.duckdb.DuckDBConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

class StreamQueryExecutorDeadlineTest {

    static final SqlQuery SLOW = StreamQueryExecutorTest.SLOW;

    Connection shared;
    Connection base;

    @BeforeEach
    void setUp() throws Exception {
        shared = DuckDBTestSupport.newConnection();
        base = ((DuckDBConnection) shared).duplicate();
    }

    @AfterEach
    void tearDown() throws Exception {
        base.close();
        shared.close();
    }

    @Test
    void statementsShareOneCallerDeadline() {
        try (var executor = new StreamQueryExecutor(base, Duration.ofSeconds(30), 2)) {
            Deadline deadline = Deadline.in(Duration.ofMillis(500));
            assertThat(executor.query(new SqlQuery("SELECT 1", List.of()), rs -> rs.next(), deadline, new CancelToken())).isTrue();
            long start = System.nanoTime();
            // the executor's own 30 s timeout does not apply: what is left of the caller's 500 ms does
            assertThatThrownBy(() -> executor.query(SLOW, rs -> rs.next(), deadline, new CancelToken()))
                    .isInstanceOf(UpstreamUnavailableException.class)
                    .hasMessageContaining("timed out after 500 ms");
            assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(5));
        }
    }

    @Test
    void anExpiredDeadlineFailsAtOnce() {
        try (var executor = new StreamQueryExecutor(base, Duration.ofSeconds(30), 2)) {
            Deadline gone = new Deadline(System.nanoTime() - 1, Duration.ofMillis(10));
            assertThat(gone.expired()).isTrue();
            assertThatThrownBy(() -> executor.query(new SqlQuery("SELECT 1", List.of()), rs -> rs.next(), gone, new CancelToken()))
                    .isInstanceOf(UpstreamUnavailableException.class);
        }
    }

    @Test
    void theCancelTokenCancelsARunningStatement() throws Exception {
        try (var executor = new StreamQueryExecutor(base, Duration.ofSeconds(30), 2)) {
            CancelToken token = new CancelToken();
            CompletableFuture<Throwable> running = CompletableFuture.supplyAsync(() -> {
                try {
                    executor.query(SLOW, rs -> rs.next(), Deadline.in(Duration.ofSeconds(30)), token);
                    return null;
                } catch (Throwable t) {
                    return t;
                }
            });
            await().atMost(Duration.ofSeconds(5)).until(() -> executor.activeQueries() == 1);
            token.cancel();
            assertThat(running.get(5, TimeUnit.SECONDS)).isInstanceOf(QueryCancelledException.class);
        }
    }

    @Test
    void aTokenCancelledBeforehandRunsNothing() {
        try (var executor = new StreamQueryExecutor(base, Duration.ofSeconds(30), 2)) {
            CancelToken token = new CancelToken();
            token.cancel();
            assertThatThrownBy(() -> executor.query(new SqlQuery("SELECT 1", List.of()), rs -> rs.next(),
                    Deadline.in(Duration.ofSeconds(1)), token)).isInstanceOf(QueryCancelledException.class);
            assertThat(executor.activeQueries()).isZero();
        }
    }

    @Test
    void listenersRunOnceAndCanUnregister() {
        CancelToken token = new CancelToken();
        int[] calls = {0, 0};
        token.onCancel(() -> calls[0]++);
        Runnable unregister = token.onCancel(() -> calls[1]++);
        unregister.run();
        token.cancel();
        token.cancel();
        assertThat(calls).containsExactly(1, 0);
        token.onCancel(() -> calls[1]++);   // already cancelled: runs at once
        assertThat(calls[1]).isEqualTo(1);
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest=StreamQueryExecutorDeadlineTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: compilation FAILS.

- [ ] **Step 3: Implement**

`Deadline.java`:

```java
package com.joxette.timeline;

import java.time.Duration;

/** One caller deadline shared by several statements (spec 7.2: both sampling queries and compare share 10 s). */
public record Deadline(long atNanos, Duration budget) {

    public static Deadline in(Duration budget) {
        return new Deadline(System.nanoTime() + budget.toNanos(), budget);
    }

    public long remainingNanos() {
        return atNanos - System.nanoTime();
    }

    public Duration remaining() {
        return Duration.ofNanos(Math.max(0, remainingNanos()));
    }

    public boolean expired() {
        return remainingNanos() <= 0;
    }
}
```

`CancelToken.java`:

```java
package com.joxette.timeline;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

/** Cancels a caller's queries from another thread (a newer preview of the same session, spec 7.2 Supersede). */
public final class CancelToken {

    private final AtomicBoolean cancelled = new AtomicBoolean();
    private final List<Runnable> listeners = new CopyOnWriteArrayList<>();

    public void cancel() {
        if (cancelled.compareAndSet(false, true)) {
            for (Runnable r : listeners) r.run();
        }
    }

    public boolean isCancelled() {
        return cancelled.get();
    }

    /** Runs {@code listener} on cancel (at once when already cancelled); the returned action unregisters it. */
    public Runnable onCancel(Runnable listener) {
        listeners.add(listener);
        if (cancelled.get()) listener.run();
        return () -> listeners.remove(listener);
    }
}
```

`QueryCancelledException.java`:

```java
package com.joxette.timeline;

/** A stream query stopped by its {@link CancelToken}; callers translate it (the preview answers 409 superseded). */
public final class QueryCancelledException extends RuntimeException {

    public QueryCancelledException() {
        super("stream query cancelled");
    }
}
```

`StreamQueryExecutor.java` — replace `query(SqlQuery, RowMapper)` and `timedOut(...)` with:

```java
    public <T> T query(SqlQuery q, RowMapper<T> mapper) {
        return query(q, mapper, Deadline.in(timeout), new CancelToken());
    }

    /**
     * Runs {@code q} within the caller's {@code deadline} (queue wait included; several calls may share one deadline) and
     * stops it when {@code token} is cancelled ({@link QueryCancelledException}). The executor's own timeout does not
     * apply to this form.
     */
    public <T> T query(SqlQuery q, RowMapper<T> mapper, Deadline deadline, CancelToken token) {
        if (closed) throw UpstreamUnavailableException.database("stream query executor is closed", null);
        if (token.isCancelled()) throw new QueryCancelledException();
        long deadlineNs = deadline.atNanos();
        Duration budget = deadline.budget();
        Run run = new Run();
        live.add(run);
        Future<T> future;
        try {
            future = executor.submit(() -> {
                if (run.cancelled.get() || System.nanoTime() - deadlineNs >= 0) throw new TimeoutException("queued");
                run.running.set(true);
                active.incrementAndGet();
                try {
                    return execute(q, mapper, run, budget);
                } finally {
                    active.decrementAndGet();
                    run.finished.set(true);
                    run.closeConnection();
                }
            });
        } catch (RejectedExecutionException e) {
            live.remove(run);
            throw UpstreamUnavailableException.database("stream query executor is closed", e);
        }
        run.future = future;
        Runnable unregister = token.onCancel(() -> run.abort(budget));
        try {
            long remainingNs = Math.max(0, deadlineNs - System.nanoTime());
            return future.get(remainingNs, TimeUnit.NANOSECONDS);
        } catch (TimeoutException e) {
            boolean wasRunning = run.running.get();
            run.abort(budget);
            if (token.isCancelled()) throw new QueryCancelledException();
            log.warn("stream query timed out after {} ms ({}): {}", budget.toMillis(), wasRunning ? "running" : "queued", q.sql());
            throw timedOut(budget, wasRunning, e);
        } catch (ExecutionException e) {
            if (token.isCancelled()) throw new QueryCancelledException();
            Throwable cause = e.getCause() == null ? e : e.getCause();
            if (cause instanceof JoxetteException typed) throw typed;
            if (cause instanceof TimeoutException) throw timedOut(budget, false, cause);
            log.warn("stream query failed: {} -- {}", firstLine(cause), q.sql(), cause);
            throw UpstreamUnavailableException.database("stream query failed", cause);
        } catch (CancellationException e) {
            if (token.isCancelled()) throw new QueryCancelledException();
            throw UpstreamUnavailableException.database("stream query cancelled", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            run.abort(budget);
            throw UpstreamUnavailableException.database("stream query interrupted", e);
        } finally {
            unregister.run();
            live.remove(run);
        }
    }

    private UpstreamUnavailableException timedOut(Duration budget, boolean wasRunning, Throwable cause) {
        return UpstreamUnavailableException.database("stream query timed out after " + budget.toMillis() + " ms ("
                + (wasRunning ? "running" : "queued") + ")", cause);
    }
```

and change `execute` to take the budget for `http_timeout`:

```java
    private <T> T execute(SqlQuery q, RowMapper<T> mapper, Run run, Duration budget) throws SQLException {
        Connection conn = base.duplicate();
        run.connection.set(conn);
        if (run.cancelled.get() || Thread.currentThread().isInterrupted()) throw new SQLException("cancelled");
        try (Statement set = conn.createStatement()) {
            // SET is per connection, so each duplicate needs its own.
            set.execute("SET TimeZone = 'UTC'");
            set.execute("SET http_retries = 1");
            set.execute("SET http_timeout = " + Math.max(1, (budget.toMillis() + 999) / 1000));
        }
        try (PreparedStatement ps = conn.prepareStatement(q.sql())) {
            run.statement.set(ps);
            if (run.cancelled.get()) throw new SQLException("cancelled");
            q.bind(ps);
            try (ResultSet rs = ps.executeQuery()) {
                return mapper.map(rs);
            }
        }
    }
```

In `close()`, `r.abort(timeout)` stays.

- [ ] **Step 4: Run tests to verify they pass**

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest='StreamQueryExecutorDeadlineTest,StreamQueryExecutorTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS (the existing executor tests are unchanged: the 2-arg form keeps the "timed out after N ms" message).

- [ ] **Step 5: Commit**

```bash
git add joxette-service/src/main/java/com/joxette/timeline/Deadline.java \
  joxette-service/src/main/java/com/joxette/timeline/CancelToken.java \
  joxette-service/src/main/java/com/joxette/timeline/QueryCancelledException.java \
  joxette-service/src/main/java/com/joxette/timeline/StreamQueryExecutor.java \
  joxette-service/src/test/java/com/joxette/timeline/StreamQueryExecutorDeadlineTest.java
git commit -m "StreamQueryExecutor: one caller deadline across statements and a cancel token

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task P1-6a: Preview sampler — `newest` without a window, `spread=even`, one row per position

**Files:**
- Create: `joxette-service/src/main/java/com/joxette/index/PreviewSampler.java`
- Test: `joxette-service/src/test/java/com/joxette/index/PreviewSamplerTest.java`

**Interfaces:**
- Consumes: `Deadline`, `CancelToken`, `QueryCancelledException`, `StreamQueryExecutor#query(q, mapper, deadline, token)` (P1-5); `DuckLakeManager.CATALOG_NAME`.
- Produces (all in `com.joxette.index`):
  - `PreviewSampler(StreamQueryExecutor executor, long maxBytes, Clock clock)`
  - `record PreviewSampler.Part(String name, boolean filterTopic, boolean generalRow, String storedIn)`; `record PreviewSampler.Source(String kind, String topic, List<Part> parts)` with `static Source general(String topic)`, `Source withParts(List<Part>)`, `String relation(boolean payload, List<Object> params)`
  - `record PreviewSampler.Pos(int partition, long offset)`
  - `record PreviewSampler.SampledMessage(KafkaMessage message, String storedMessageType, String storedIn, boolean recorded)` with `long bytes()`, `Pos pos()`
  - `record PreviewSampler.Sample(List<SampledMessage> messages, boolean bytesTruncated, Long windowTotal, String sampledFrom, Instant sampledAt)`
  - `Sample newest(Source, Instant from, Instant to, int sample, Deadline, CancelToken)` (`from`/`to` may both be null), `Sample even(Source, Instant from, Instant to, int sample, Deadline, CancelToken)`
  - `static SqlQuery newestNarrow(Source, Instant from, Instant to, Long boundaryMicros, int limit, int offset)`
  - Every value is bound, `stored_in` included; the catalog is `DuckLakeManager.CATALOG_NAME`; the byte cap is strict (a
    sample never exceeds it, except that a single value larger than the cap is taken alone); payloads are fetched in
    batches of {@code FETCH_BATCH} = 500 rows with a `kafka_timestamp IN (…)` predicate of the batch's own timestamps,
    so an `even` sample over a long window doesn't scan every value of the window.

- [ ] **Step 1: Write the failing sampler test**

```java
package com.joxette.index;

import com.joxette.support.DuckDBTestSupport;
import com.joxette.timeline.CancelToken;
import com.joxette.timeline.Deadline;
import com.joxette.timeline.SqlQuery;
import com.joxette.timeline.StreamQueryExecutor;
import org.duckdb.DuckDBConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class PreviewSamplerTest {

    static final Instant T0 = Instant.parse("2026-12-07T10:00:00Z");

    Connection conn;
    Connection executorBase;
    StreamQueryExecutor executor;

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newConnection();
        DuckDBTestSupport.createGeneralCassetteTable(conn, "feed");
        executorBase = ((DuckDBConnection) conn).duplicate();
        executor = new StreamQueryExecutor(executorBase, Duration.ofSeconds(5), 2);
    }

    @AfterEach
    void tearDown() throws Exception {
        executor.close();
        executorBase.close();
        conn.close();
    }

    PreviewSampler sampler(long maxBytes) {
        return new PreviewSampler(executor, maxBytes, Clock.systemUTC());
    }

    void row(int partition, long offset, Instant ts, Instant recordedAt, String value) throws Exception {
        DuckDBTestSupport.insertCassetteRow(conn, "feed", partition, offset, ts, recordedAt, "k" + offset,
                value.getBytes(StandardCharsets.UTF_8), "type-" + offset);
    }

    static Deadline deadline() {
        return Deadline.in(Duration.ofSeconds(5));
    }

    static List<Long> offsets(PreviewSampler.Sample s) {
        return s.messages().stream().map(m -> m.message().offset()).toList();
    }

    @Test
    void newestWithoutAWindowTakesTheNewestPositions() throws Exception {
        for (int i = 0; i < 6; i++) row(0, i, T0.plusSeconds(i), T0, "v" + i);

        PreviewSampler.Sample s = sampler(1 << 20).newest(PreviewSampler.Source.general("feed"), null, null, 3, deadline(), new CancelToken());

        assertThat(offsets(s)).containsExactly(5L, 4L, 3L);
        assertThat(s.windowTotal()).isNull();
        assertThat(s.sampledFrom()).isEqualTo("general");
        assertThat(s.messages().getFirst().storedMessageType()).isEqualTo("type-5");
        assertThat(s.messages().getFirst().recorded()).isTrue();
    }

    @Test
    void newestKeepsTheNewestRecordedCopyOfAPosition() throws Exception {
        row(0, 1, T0, T0, "old copy");
        row(0, 1, T0, T0.plusSeconds(30), "new copy");
        row(0, 0, T0.minusSeconds(1), T0, "other");

        PreviewSampler.Sample s = sampler(1 << 20).newest(PreviewSampler.Source.general("feed"), null, null, 5, deadline(), new CancelToken());

        assertThat(offsets(s)).containsExactly(1L, 0L);
        assertThat(new String(s.messages().getFirst().message().value(), StandardCharsets.UTF_8)).isEqualTo("new copy");
    }

    @Test
    void newestTopsUpWhenCopiesLeaveTheSampleShort() throws Exception {
        for (int c = 0; c < 6; c++) row(0, 9, T0.plusSeconds(10), T0.plusSeconds(c), "copy" + c);   // 6 copies of one position
        row(0, 8, T0.plusSeconds(9), T0, "p8");
        row(0, 7, T0.plusSeconds(8), T0, "p7");
        row(0, 6, T0.plusSeconds(7), T0, "p6");

        // sample 3 reads ceil(3 * 1.1) = 4 rows per page: the first page holds copies only
        PreviewSampler.Sample s = sampler(1 << 20).newest(PreviewSampler.Source.general("feed"), null, null, 3, deadline(), new CancelToken());

        assertThat(offsets(s)).containsExactly(9L, 8L, 7L);
        assertThat(new String(s.messages().getFirst().message().value(), StandardCharsets.UTF_8)).isEqualTo("copy5");
    }

    @Test
    void newestStopsAtTheByteCapNewestFirst() throws Exception {
        for (int i = 0; i < 5; i++) row(0, i, T0.plusSeconds(i), T0, "0123456789");   // 10 bytes each

        PreviewSampler.Sample s = sampler(25).newest(PreviewSampler.Source.general("feed"), null, null, 5, deadline(), new CancelToken());

        assertThat(offsets(s)).containsExactly(4L, 3L);   // 10 + 10; a third would pass 25
        assertThat(s.bytesTruncated()).isTrue();
    }

    @Test
    void evenKeepsEveryKthRowAndCountsTheWindowsRows() throws Exception {
        for (int i = 0; i < 10; i++) row(0, i, T0.plusSeconds(i), T0, "v" + i);

        PreviewSampler.Sample s = sampler(1 << 20).even(PreviewSampler.Source.general("feed"), T0, T0.plusSeconds(60), 5,
                deadline(), new CancelToken());

        assertThat(offsets(s)).containsExactly(0L, 2L, 4L, 6L, 8L);
        assertThat(s.windowTotal()).isEqualTo(10L);
        assertThat(s.bytesTruncated()).isFalse();
    }

    @Test
    void evenKeepsOneCopyPerPosition_theNewestRecorded() throws Exception {
        row(0, 0, T0, T0, "old");
        row(0, 0, T0, T0.plusSeconds(5), "new");
        row(0, 1, T0.plusSeconds(1), T0, "a");
        row(0, 2, T0.plusSeconds(2), T0, "b");

        PreviewSampler.Sample s = sampler(1 << 20).even(PreviewSampler.Source.general("feed"), T0, T0.plusSeconds(60), 4,
                deadline(), new CancelToken());

        assertThat(offsets(s)).containsExactly(0L, 1L, 2L);
        assertThat(new String(s.messages().getFirst().message().value(), StandardCharsets.UTF_8)).isEqualTo("new");
        assertThat(s.windowTotal()).as("rows, copies included").isEqualTo(4L);
    }

    @Test
    void evenThinsEvenlyAtTheByteCap() throws Exception {
        for (int i = 0; i < 8; i++) row(0, i, T0.plusSeconds(i), T0, "0123456789");

        PreviewSampler.Sample s = sampler(35).even(PreviewSampler.Source.general("feed"), T0, T0.plusSeconds(60), 8,
                deadline(), new CancelToken());

        assertThat(offsets(s)).containsExactly(0L, 4L);
        assertThat(s.bytesTruncated()).isTrue();
    }

    @Test
    void aSingleValueLargerThanTheCapIsTakenAlone() throws Exception {
        row(0, 0, T0, T0, "0123456789");
        row(0, 1, T0.plusSeconds(1), T0, "0123456789");
        PreviewSampler.Sample s = sampler(5).newest(PreviewSampler.Source.general("feed"), null, null, 5, deadline(), new CancelToken());
        assertThat(offsets(s)).containsExactly(1L);
        assertThat(s.bytesTruncated()).isTrue();
    }

    @Test
    void aFetchLargerThanOneBatchKeepsTheOrder() throws Exception {
        for (int i = 0; i < PreviewSampler.FETCH_BATCH + 20; i++) row(0, i, T0.plusMillis(i), T0, "v");
        PreviewSampler.Sample s = sampler(1 << 20).even(PreviewSampler.Source.general("feed"), T0, T0.plusSeconds(60),
                PreviewSampler.FETCH_BATCH + 20, deadline(), new CancelToken());
        assertThat(offsets(s)).hasSize(PreviewSampler.FETCH_BATCH + 20).isSorted();
    }

    @Test
    void storedInIsBoundNotInlined() {
        java.util.List<Object> params = new java.util.ArrayList<>();
        String relation = PreviewSampler.Source.general("feed").relation(false, params);
        assertThat(relation).doesNotContain("'").contains("CAST(? AS VARCHAR) AS stored_in");
        assertThat(params).containsExactly((Object) null);
    }

    @Test
    void aTopicWithoutATableSamplesNothing() {
        PreviewSampler.Sample s = sampler(1 << 20).newest(PreviewSampler.Source.general("nothing.here"), null, null, 5,
                deadline(), new CancelToken());
        assertThat(s.messages()).isEmpty();
    }

    @Test
    void theNewestQueryIsATopN() throws Exception {
        SqlQuery q = PreviewSampler.newestNarrow(PreviewSampler.Source.general("feed"), null, null, null, 550, 0);
        try (PreparedStatement ps = conn.prepareStatement("EXPLAIN " + q.sql())) {
            q.bind(ps);
            StringBuilder plan = new StringBuilder();
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) plan.append(rs.getString(2));
            }
            assertThat(plan.toString()).contains("TOP_N");
        }
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest=PreviewSamplerTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: compilation FAILS (`PreviewSampler` missing).

- [ ] **Step 3: Implement `PreviewSampler`**

```java
package com.joxette.index;

import com.joxette.db.DuckLakeManager;
import com.joxette.db.SchemaManager;
import com.joxette.replay.CassetteRecord;
import com.joxette.replay.KafkaMessage;
import com.joxette.replay.TopicReplayService;
import com.joxette.timeline.CancelToken;
import com.joxette.timeline.Deadline;
import com.joxette.timeline.SqlQuery;
import com.joxette.timeline.StreamQueryExecutor;
import com.joxette.timeline.StreamSql;

import java.nio.charset.StandardCharsets;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.StringJoiner;

/**
 * Spec 7.2 sampling for the index preview, on the stream timeline's pool (never the shared connection). A sample keeps
 * one row per (topic, kafka_partition, kafka_offset), the newest-recorded copy, without a window function over the
 * window: {@code newest} reads a narrow top-N of {@code sample × 1.1} rows with up to {@link #MAX_TOP_UPS} top-ups;
 * {@code even} counts the window's rows and reads its narrow columns in (timestamp, partition, offset, recorded_at DESC)
 * order, keeping every k-th row (copies of a position are adjacent, so the kept row is replaced by its position's first,
 * newest-recorded copy) and doubling k until the kept values fit the byte cap. Payloads are fetched by
 * (partition, offset, recorded_at) in a second query. Every statement of one sample shares the caller's deadline.
 */
final class PreviewSampler {

    static final double OVERREAD = 1.1;
    static final int MAX_TOP_UPS = 3;
    /** Rows per payload query; each query is bounded by its own rows' timestamps. */
    static final int FETCH_BATCH = 500;

    /** One table a sample reads: a general table, or an entity table filtered to the topic ({@code storedIn} = its type). */
    record Part(String name, boolean filterTopic, boolean generalRow, String storedIn) {
        String table() {
            return DuckLakeManager.CATALOG_NAME + ".main." + name;
        }
    }

    /** What a sample reads: {@code general} (the topic's general table) or {@code entity} (entity tables, spec 7.2). */
    record Source(String kind, String topic, List<Part> parts) {

        static Source general(String topic) {
            return new Source("general", topic, List.of(new Part("general_" + SchemaManager.normalize(topic), false, true, null)));
        }

        Source withParts(List<Part> kept) {
            return new Source(kind, topic, kept);
        }

        /** Every part as one relation; table names come from validated names, {@code stored_in} and the topic are bound. */
        String relation(boolean payload, List<Object> params) {
            StringJoiner union = new StringJoiner(" UNION ALL ", "(", ")");
            for (Part p : parts) {
                String columns = payload
                        ? "kafka_timestamp, kafka_partition, kafka_offset, recorded_at, " + StreamSql.KEY_TEXT + " AS key_text, "
                          + "kafka_value, headers, " + (p.generalRow() ? "message_type" : "CAST(NULL AS VARCHAR)")
                          + " AS stored_message_type"
                        : "kafka_timestamp, kafka_partition, kafka_offset, recorded_at, "
                          + "COALESCE(octet_length(kafka_value), 0) AS len";
                StringBuilder sb = new StringBuilder("SELECT ").append(columns)
                        .append(", CAST(? AS VARCHAR) AS stored_in FROM ").append(p.table());
                params.add(p.storedIn());
                if (p.filterTopic()) {
                    sb.append(" WHERE topic = CAST(? AS VARCHAR)");
                    params.add(topic);
                }
                union.add(sb);
            }
            return union.toString();
        }
    }

    record Pos(int partition, long offset) {}

    record Narrow(int partition, long offset, long tsMicros, long recMicros, long len, String storedIn) {
        Pos pos() {
            return new Pos(partition, offset);
        }
    }

    /** A sampled (recorded) or supplied ({@code recorded = false}) message with what is stored about it. */
    record SampledMessage(KafkaMessage message, String storedMessageType, String storedIn, boolean recorded) {
        long bytes() {
            long n = message.value() == null ? 0 : message.value().length;
            if (message.key() != null) n += message.key().length();
            for (KafkaMessage.Header h : message.headers()) n += h.key().length() + (h.value() == null ? 0 : h.value().length);
            return n;
        }

        Pos pos() {
            return new Pos(message.partition(), message.offset());
        }
    }

    record Sample(List<SampledMessage> messages, boolean bytesTruncated, Long windowTotal, String sampledFrom, Instant sampledAt) {}

    private record Kept(long index, Narrow row) {}

    private final StreamQueryExecutor executor;
    private final long maxBytes;
    private final Clock clock;

    PreviewSampler(StreamQueryExecutor executor, long maxBytes, Clock clock) {
        this.executor = executor;
        this.maxBytes = maxBytes;
        this.clock = clock;
    }

    /** The newest {@code sample} positions (of the window when {@code from}/{@code to} are set), newest first. */
    Sample newest(Source source, Instant from, Instant to, int sample, Deadline d, CancelToken t) {
        Instant at = clock.instant();
        Source src = existing(source, d, t);
        if (src.parts().isEmpty()) return new Sample(List.of(), false, null, source.kind(), at);
        int batch = (int) Math.ceil(sample * OVERREAD);
        LinkedHashMap<Pos, Narrow> kept = new LinkedHashMap<>();
        Long boundary = null;
        int atBoundary = 0;
        for (int round = 0; round <= MAX_TOP_UPS; round++) {
            List<Narrow> rows = executor.query(newestNarrow(src, from, to, boundary, batch, atBoundary),
                    PreviewSampler::narrowRows, d, t);
            for (Narrow r : rows) kept.merge(r.pos(), r, (a, b) -> b.recMicros() > a.recMicros() ? b : a);
            if (rows.size() < batch || kept.size() >= sample) break;
            long last = rows.getLast().tsMicros();
            if (boundary != null && last == boundary) {
                atBoundary += rows.size();   // the whole page sat on the boundary timestamp
            } else {
                boundary = last;
                atBoundary = (int) rows.stream().filter(r -> r.tsMicros() == last).count();
            }
        }
        List<Narrow> chosen = new ArrayList<>();
        long bytes = 0;
        boolean truncated = false;
        for (Narrow r : kept.values()) {
            if (chosen.size() == sample) break;
            if (!chosen.isEmpty() && bytes + r.len() > maxBytes) {
                truncated = true;   // newest first: the sample is a prefix within the cap
                break;
            }
            chosen.add(r);
            bytes += r.len();
            if (bytes > maxBytes) {   // a single value larger than the cap is taken alone
                truncated = true;
                break;
            }
        }
        return new Sample(fetch(src, chosen, d, t), truncated, null, source.kind(), at);
    }

    /** About {@code sample} positions spread evenly over [from, to), oldest first; {@code windowTotal} = the window's rows. */
    Sample even(Source source, Instant from, Instant to, int sample, Deadline d, CancelToken t) {
        Instant at = clock.instant();
        Source src = existing(source, d, t);
        if (src.parts().isEmpty()) return new Sample(List.of(), false, 0L, source.kind(), at);
        long total = executor.query(evenCount(src, from, to), rs -> rs.next() ? rs.getLong(1) : 0L, d, t);
        if (total == 0) return new Sample(List.of(), false, 0L, source.kind(), at);
        final long k = Math.max(1, (total + sample - 1) / sample);
        List<Kept> kept = executor.query(evenNarrow(src, from, to), rs -> {
            List<Kept> out = new ArrayList<>();
            long index = 0;
            Narrow first = null;
            while (rs.next()) {
                Narrow r = narrow(rs);
                if (first == null || !first.pos().equals(r.pos())) first = r;   // newest-recorded copy comes first
                if (index % k == 0 && (out.isEmpty() || !out.getLast().row().pos().equals(first.pos()))) {
                    out.add(new Kept(index, first));
                }
                index++;
            }
            return out;
        }, d, t);
        long step = k;
        List<Kept> chosen = kept;
        boolean thinned = false;
        while (chosen.size() > 1 && keptBytes(chosen) > maxBytes) {
            step *= 2;   // multiples of 2k are a subset of the multiples of k: the sample thins evenly
            final long s = step;
            chosen = kept.stream().filter(x -> x.index() % s == 0).toList();
            thinned = true;
        }
        return new Sample(fetch(src, chosen.stream().map(Kept::row).toList(), d, t), thinned, total, source.kind(), at);
    }

    private static long keptBytes(List<Kept> kept) {
        long n = 0;
        for (Kept k : kept) n += k.row().len();
        return n;
    }

    /** The source's parts whose tables exist; none when nothing was recorded yet. */
    Source existing(Source src, Deadline d, CancelToken t) {
        if (src.parts().isEmpty()) return src;
        List<Object> params = new ArrayList<>();
        StringJoiner in = new StringJoiner(", ");
        for (Part p : src.parts()) {
            in.add("CAST(? AS VARCHAR)");
            params.add(p.name());
        }
        List<Object> all = new ArrayList<>();
        all.add(DuckLakeManager.CATALOG_NAME);
        all.addAll(params);
        Set<String> found = executor.query(new SqlQuery("SELECT table_name FROM duckdb_tables() WHERE database_name = "
                + "CAST(? AS VARCHAR) AND schema_name = 'main' AND table_name IN (" + in + ")", all), rs -> {
            Set<String> out = new HashSet<>();
            while (rs.next()) out.add(rs.getString(1));
            return out;
        }, d, t);
        return src.withParts(src.parts().stream().filter(p -> found.contains(p.name())).toList());
    }

    /**
     * The narrow newest-first page. LIMIT/OFFSET are inlined integers computed here (never request text): DuckDB plans a
     * TOP_N only for a constant limit, and a parameterised one would sort the whole topic.
     */
    static SqlQuery newestNarrow(Source src, Instant from, Instant to, Long boundaryMicros, int limit, int offset) {
        List<Object> params = new ArrayList<>();
        StringBuilder sql = new StringBuilder("SELECT kafka_partition, kafka_offset, epoch_us(kafka_timestamp) AS ts_us, "
                + "epoch_us(recorded_at) AS rec_us, len, stored_in FROM ").append(src.relation(false, params)).append(" s WHERE true");
        window(sql, params, from, to);
        if (boundaryMicros != null) {
            sql.append(" AND kafka_timestamp <= make_timestamptz(CAST(? AS BIGINT))");
            params.add(boundaryMicros);
        }
        sql.append(" ORDER BY kafka_timestamp DESC, kafka_partition, kafka_offset, recorded_at DESC LIMIT ")
                .append(Math.max(1, limit)).append(" OFFSET ").append(Math.max(0, offset));
        return new SqlQuery(sql.toString(), params);
    }

    static SqlQuery evenCount(Source src, Instant from, Instant to) {
        List<Object> params = new ArrayList<>();
        StringBuilder sql = new StringBuilder("SELECT count(*) FROM ").append(src.relation(false, params)).append(" s WHERE true");
        window(sql, params, from, to);
        return new SqlQuery(sql.toString(), params);
    }

    static SqlQuery evenNarrow(Source src, Instant from, Instant to) {
        List<Object> params = new ArrayList<>();
        StringBuilder sql = new StringBuilder("SELECT kafka_partition, kafka_offset, epoch_us(kafka_timestamp) AS ts_us, "
                + "epoch_us(recorded_at) AS rec_us, len, stored_in FROM ").append(src.relation(false, params)).append(" s WHERE true");
        window(sql, params, from, to);
        sql.append(" ORDER BY kafka_timestamp, kafka_partition, kafka_offset, recorded_at DESC");
        return new SqlQuery(sql.toString(), params);
    }

    private static void window(StringBuilder sql, List<Object> params, Instant from, Instant to) {
        if (from != null) {
            sql.append(" AND kafka_timestamp >= make_timestamptz(CAST(? AS BIGINT))");
            params.add(StreamSql.micros(from));
        }
        if (to != null) {
            sql.append(" AND kafka_timestamp < make_timestamptz(CAST(? AS BIGINT))");
            params.add(StreamSql.micros(to));
        }
    }

    private static List<Narrow> narrowRows(ResultSet rs) throws SQLException {
        List<Narrow> out = new ArrayList<>();
        while (rs.next()) out.add(narrow(rs));
        return out;
    }

    private static Narrow narrow(ResultSet rs) throws SQLException {
        return new Narrow(rs.getInt("kafka_partition"), rs.getLong("kafka_offset"), rs.getLong("ts_us"), rs.getLong("rec_us"),
                rs.getLong("len"), rs.getString("stored_in"));
    }

    /**
     * The payloads of {@code rows}, by (partition, offset, recorded_at), in {@code rows} order. Fetched in batches of
     * {@link #FETCH_BATCH} rows, each bounded by {@code kafka_timestamp IN (…)} of its own rows, so row groups holding
     * none of those timestamps are skipped (an {@code even} sample is spread over the whole window).
     */
    private List<SampledMessage> fetch(Source src, List<Narrow> rows, Deadline d, CancelToken t) {
        Map<Pos, SampledMessage> byPos = new HashMap<>();
        for (int from = 0; from < rows.size(); from += FETCH_BATCH) {
            byPos.putAll(fetchBatch(src, rows.subList(from, Math.min(rows.size(), from + FETCH_BATCH)), d, t));
        }
        List<SampledMessage> ordered = new ArrayList<>(rows.size());
        for (Narrow r : rows) {
            SampledMessage m = byPos.get(r.pos());
            if (m != null) ordered.add(m);   // a copy deleted between the two queries is dropped
        }
        return ordered;
    }

    private Map<Pos, SampledMessage> fetchBatch(Source src, List<Narrow> rows, Deadline d, CancelToken t) {
        List<Object> params = new ArrayList<>();
        StringBuilder sql = new StringBuilder("SELECT s.kafka_partition, s.kafka_offset, epoch_ms(s.kafka_timestamp) AS ts_ms, "
                + "s.key_text, s.kafka_value, s.headers, s.stored_message_type, s.stored_in FROM ")
                .append(src.relation(true, params)).append(" s JOIN (VALUES ");
        Set<Long> timestamps = new java.util.LinkedHashSet<>();
        for (int i = 0; i < rows.size(); i++) {
            Narrow r = rows.get(i);
            if (i > 0) sql.append(", ");
            sql.append("(CAST(? AS INTEGER), CAST(? AS BIGINT), CAST(? AS BIGINT))");
            params.add(r.partition());
            params.add(r.offset());
            params.add(r.recMicros());
            timestamps.add(r.tsMicros());
        }
        sql.append(") AS k(p, o, r) ON s.kafka_partition = k.p AND s.kafka_offset = k.o AND epoch_us(s.recorded_at) = k.r")
                .append(" WHERE s.kafka_timestamp IN (");
        StringJoiner in = new StringJoiner(", ");
        for (Long ts : timestamps) {
            in.add("make_timestamptz(CAST(? AS BIGINT))");
            params.add(ts);
        }
        sql.append(in).append(')');
        return executor.query(new SqlQuery(sql.toString(), params), rs -> {
            Map<Pos, SampledMessage> out = new HashMap<>();
            while (rs.next()) {
                Pos pos = new Pos(rs.getInt("kafka_partition"), rs.getLong("kafka_offset"));
                if (out.containsKey(pos)) continue;   // identical copies, or one copy per entity table
                List<KafkaMessage.Header> headers = new ArrayList<>();
                // stored header values are text (base64 when the original bytes weren't UTF-8)
                for (CassetteRecord.Header h : TopicReplayService.mapHeaders(rs.getObject("headers"))) {
                    headers.add(new KafkaMessage.Header(h.key(),
                            h.value() == null ? new byte[0] : h.value().getBytes(StandardCharsets.UTF_8)));
                }
                out.put(pos, new SampledMessage(new KafkaMessage(src.topic(), pos.partition(), pos.offset(), rs.getLong("ts_ms"),
                        rs.getString("key_text"), rs.getBytes("kafka_value"), headers), rs.getString("stored_message_type"),
                        rs.getString("stored_in"), true));
            }
            return out;
        }, d, t);
    }
}
```

- [ ] **Step 4: Run the sampler test**

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest=PreviewSamplerTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS (12 tests).

- [ ] **Step 5: Commit**

```bash
git add joxette-service/src/main/java/com/joxette/index/PreviewSampler.java \
  joxette-service/src/test/java/com/joxette/index/PreviewSamplerTest.java
git commit -m "Index preview sampler: newest top-N with top-ups, even spread, one row per position, bound and batched

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task P1-6b: Index preview service on the sampler — request/response shapes, `winners`, `stored.messageType`

**Files:**
- Modify: `joxette-service/src/main/java/com/joxette/index/IndexPreviewService.java` (full replacement below)
- Modify: `joxette-service/src/main/java/com/joxette/index/TopicIndexPreviewController.java` (description)
- Modify: `joxette-service/src/test/java/com/joxette/index/IndexPreviewServiceTest.java` (one test replaced, two added)
- Modify: `docs/metadata-index.md`, `docs/openapi.json` (regenerated)

**Interfaces:**
- Consumes: `PreviewSampler` and its records (P1-6a); `Deadline`, `CancelToken` (P1-5).
- Produces (all in `com.joxette.index`):
  - `IndexPreviewService` public records (final P1 shapes; later P1 tasks fill the members): `SuggestRequest(String type, String kind)`; `PreviewRequest(fields, entities, messages, from, to, sample, String spread, String sampleId, Boolean compare, SuggestRequest suggest)` plus the old 6-arg constructor; `StoredView(String messageType, Map<String, List<String>> entities)`; `MessageResult(…, boolean indexFailed, Map<String, Integer> winners, StoredView stored, String storedIn)`; `CompareTotals(long changed, long gained, long lost)`; `CompareView(String status, Map<String, CompareTotals> perType)`; `Agreement(int ordinal, int agreeing, int compared)`; `Suggestion(String source, String expression, String group, int groupSize, int present, int distinct, Agreement agreesWith, boolean nameHint)`; `PreviewResponse(…, List<Warning> warnings, Long windowTotal, String sampleId, String sampledFrom, Instant sampledAt, CompareView compare, List<Suggestion> suggestions, boolean suggestionsTruncated)`
  - `IndexPreviewService.Evaluated(List<MessageResult> messages, List<MatcherHits> matcherHits, Map<String, Long> fieldSkips, boolean timedOut, List<ParsedValue> parsed, long remainingMillis)`; `Evaluated evaluate(TopicIndexPlan, List<PreviewSampler.SampledMessage>, CancelToken)` and the old `evaluate(TopicIndexPlan, List<KafkaMessage>)`
  - `static JoxetteException IndexPreviewService.superseded()` (409, `reason: "superseded"`)
  - `IndexPreviewService.SPREAD_NEWEST = "newest"`, `SPREAD_EVEN = "even"`, `SAMPLING_BUDGET = 10 s`

  - `IndexPreviewService.SampleSpec(String spread, Instant from, Instant to, int sample)` with `key(String sourceKind)`; `SampleSpec spec(PreviewRequest)`; `PreviewSampler.Sample sampleWith(PreviewSampler.Source, SampleSpec, Deadline, CancelToken)` (the one dispatch on the spread); `PreviewSampler.Sample sampled(String topic, TopicConfig, PreviewRequest, Deadline, CancelToken)`; `PreviewSampler.Source source(String topic, TopicConfig)`.
  - The `StreamQueryExecutor executor` field stays (P1-10 uses it).

- [ ] **Step 1: Update the service tests**

In `IndexPreviewServiceTest.java`, replace `sampling_needsAWindow_andAtMost2000` with:

```java
    @Test
    void sampling_withoutAWindowTakesTheNewest_evenNeedsAWindow_andAtMost2000() throws Exception {
        IndexPreviewService.PreviewResponse r = service.preview("feed", new IndexPreviewService.PreviewRequest(null, null, null,
                null, null, 10, "newest", null, null, null));
        assertThat(r.messages()).extracting(IndexPreviewService.MessageResult::offset).containsExactly(2L, 1L);
        assertThat(r.windowTotal()).isNull();
        assertThat(r.sampledFrom()).isEqualTo("general");
        assertThat(r.sampledAt()).isNotNull();
        assertThatThrownBy(() -> service.preview("feed", new IndexPreviewService.PreviewRequest(null, null, null,
                null, null, 10, "even", null, null, null))).hasMessageContaining("from");
        assertThatThrownBy(() -> service.preview("feed", new IndexPreviewService.PreviewRequest(null, null, null,
                T0, T0.plusSeconds(1), 2001))).hasMessageContaining("2000");
        assertThatThrownBy(() -> service.preview("feed", new IndexPreviewService.PreviewRequest(null, null, null,
                null, null, 10, "random", null, null, null))).hasMessageContaining("spread");
    }

    @Test
    void evenSampling_reportsTheWindowsRows_andEveryMessageCarriesItsWinnerAndStoredType() throws Exception {
        DuckDBTestSupport.insertCassetteRow(conn, "feed", 0, 3, T0.plusSeconds(2), T0, "k3",
                "{\"fixtureId\":\"7\"}".getBytes(StandardCharsets.UTF_8), "marketSet");
        IndexPreviewService.PreviewResponse r = service.preview("feed", new IndexPreviewService.PreviewRequest(null, null, null,
                T0, T0.plusSeconds(60), 2000, "even", null, null, null));
        assertThat(r.windowTotal()).isEqualTo(3L);
        assertThat(r.messages()).extracting(IndexPreviewService.MessageResult::offset).containsExactly(1L, 2L, 3L);
        IndexPreviewService.MessageResult third = r.messages().get(2);
        assertThat(third.winners()).containsEntry("fixture", 0);
        assertThat(third.stored().messageType()).isEqualTo("marketSet");
        assertThat(third.storedIn()).isNull();
    }

    @Test
    void suppliedMessagesHaveNoStoredView() throws Exception {
        IndexPreviewService.PreviewResponse r = service.preview("feed", new IndexPreviewService.PreviewRequest(null, null,
                List.of(new IndexPreviewService.PreviewMessage(null, "{\"fixtureId\":\"9\"}", null)), null, null, null));
        assertThat(r.messages().getFirst().stored()).isNull();
        assertThat(r.sampledFrom()).isNull();
        assertThat(r.messages().getFirst().winners()).containsEntry("fixture", 0);
    }
```

- [ ] **Step 2: Run them to verify they fail**

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest=IndexPreviewServiceTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: compilation FAILS (the 10-argument `PreviewRequest`, `windowTotal()`, `winners()`, `stored()` don't exist).

- [ ] **Step 3: Replace `IndexPreviewService.java`**

```java
package com.joxette.index;

import com.joxette.api.error.ConflictException;
import com.joxette.api.error.JoxetteException;
import com.joxette.api.error.ResourceNotFoundException;
import com.joxette.api.error.ValidationException;
import com.joxette.config.JoxetteProperties;
import com.joxette.management.ConfigRepository;
import com.joxette.management.EntitySourceConfig;
import com.joxette.management.EntityTypeConfig;
import com.joxette.management.IdSource;
import com.joxette.management.TopicConfig;
import com.joxette.management.TopicMode;
import com.joxette.replay.EntityIdExtractor;
import com.joxette.replay.KafkaMessage;
import com.joxette.replay.MessageRouter;
import com.joxette.timeline.CancelToken;
import com.joxette.timeline.Deadline;
import com.joxette.timeline.StreamQueryExecutor;
import io.swagger.v3.oas.annotations.media.Schema;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * Spec 6.4 / matcher-editor spec 7.2 preview: evaluates a candidate index config (fields and/or per-type matcher lists,
 * the current config for anything omitted) against supplied messages or sampled recorded ones. Writes nothing.
 *
 * <p>Sampling ({@link PreviewSampler}) runs on the stream timeline's pool, never the shared connection: {@code newest}
 * (a top-N, with or without a window) or {@code even} (every k-th row of a window), one row per Kafka position, all
 * statements under one {@link #SAMPLING_BUDGET} deadline. Evaluation has its own wall-clock budget
 * ({@link #EVALUATION_BUDGET}) checked before each message; when it runs out, or the sample stops at the byte cap, the
 * response carries what was evaluated with {@code truncated} and its reason.
 *
 * <p>Omitted parts of the candidate come from the stored config (what ingest routes), not from the router's index plan.
 * Conflicts are always checked in mode {@code all} on every message.
 */
@Service
public class IndexPreviewService {

    public static final int MAX_MESSAGES = 100;
    public static final int MAX_SAMPLE = 2000;
    public static final int DEFAULT_SAMPLE = 200;
    /** Per supplied message value. */
    public static final int MAX_VALUE_CHARS = 1 << 20;
    /** The sample's values stop (newest) or thin (even) at this many bytes. */
    public static final long MAX_SAMPLE_BYTES = 64L << 20;
    /** Wall-clock budget for evaluating the messages. */
    public static final Duration EVALUATION_BUDGET = Duration.ofSeconds(10);
    /** One caller deadline for the sampling queries and the stored-id compare. */
    public static final Duration SAMPLING_BUDGET = Duration.ofSeconds(10);
    public static final String TRUNCATED_TIME = "time";
    public static final String TRUNCATED_BYTES = "bytes";
    public static final String SPREAD_NEWEST = "newest";
    public static final String SPREAD_EVEN = "even";

    // schema names: the matcher preview (MatcherPreviewController) already owns PreviewRequest/PreviewResponse

    @Schema(name = "IndexPreviewHeader")
    public record PreviewHeader(String key, String value) {}
    @Schema(name = "IndexPreviewMessage")
    public record PreviewMessage(String key, String value, List<PreviewHeader> headers) {}
    /** A candidate matcher; {@code id} (optional) is an existing matcher's id, kept in {@code matched} and the stamp. */
    @Schema(name = "IndexPreviewMatcher")
    public record PreviewMatcher(Integer id, String messageType, String idSource, String idExpression) {
        public PreviewMatcher(String messageType, String idSource, String idExpression) {
            this(null, messageType, idSource, idExpression);
        }
    }
    /** {@code type}: id suggestions for that entity type (P1); {@code kind: "messageType"}: discriminators (P2). */
    @Schema(name = "IndexPreviewSuggest")
    public record SuggestRequest(String type, String kind) {}
    @Schema(name = "IndexPreviewRequest")
    public record PreviewRequest(List<TopicIndexController.FieldRequest> fields, Map<String, List<PreviewMatcher>> entities,
                                 List<PreviewMessage> messages, Instant from, Instant to, Integer sample, String spread,
                                 String sampleId, Boolean compare, SuggestRequest suggest) {
        public PreviewRequest(List<TopicIndexController.FieldRequest> fields, Map<String, List<PreviewMatcher>> entities,
                              List<PreviewMessage> messages, Instant from, Instant to, Integer sample) {
            this(fields, entities, messages, from, to, sample, null, null, null, null);
        }
    }
    @Schema(name = "IndexPreviewConflict")
    public record ConflictView(String type, int winnerOrdinal, String winnerId, int ordinal, String id) {}
    /** What is stored for a sampled message: its general row's message_type, and (compare) its entity ids per type. */
    @Schema(name = "IndexPreviewStored")
    public record StoredView(String messageType, Map<String, List<String>> entities) {}
    @Schema(name = "IndexPreviewMessageResult")
    public record MessageResult(int partition, long offset, Instant timestamp, Map<String, String> entities,
                                Map<String, Long> matched, Map<String, Object> fields, List<String> skipped,
                                List<ConflictView> conflicts, boolean indexFailed, Map<String, Integer> winners,
                                StoredView stored, String storedIn) {}
    @Schema(name = "IndexPreviewMatcherHits")
    public record MatcherHits(String type, int ordinal, long hits) {}
    /** A condition the write would refuse (409) or that makes ingest ignore part of the candidate; preview still answers 200. */
    @Schema(name = "IndexPreviewWarning")
    public record Warning(String field, String reason) {}
    @Schema(name = "IndexPreviewCompareTotals")
    public record CompareTotals(long changed, long gained, long lost) {}
    /** {@code status}: ok | timeout | unavailable; {@code perType} only for types compared. */
    @Schema(name = "IndexPreviewCompare")
    public record CompareView(String status, Map<String, CompareTotals> perType) {}
    @Schema(name = "IndexPreviewAgreement")
    public record Agreement(int ordinal, int agreeing, int compared) {}
    @Schema(name = "IndexPreviewSuggestion")
    public record Suggestion(String source, String expression, String group, int groupSize, int present, int distinct,
                             Agreement agreesWith, boolean nameHint) {}
    @Schema(name = "IndexPreviewResponse")
    public record PreviewResponse(String stamp, List<MessageResult> messages, List<MatcherHits> matcherHits,
                                  Map<String, Long> fieldSkips, boolean truncated, String truncatedReason,
                                  boolean indexEnabled, boolean currentPlanUsable, String conflictCheck,
                                  List<Warning> warnings, Long windowTotal, String sampleId, String sampledFrom,
                                  Instant sampledAt, CompareView compare, List<Suggestion> suggestions,
                                  boolean suggestionsTruncated) {}

    /** {@code parsed[i]} is the parse of {@code messages[i]}; {@code remainingMillis} is what is left of the budget. */
    record Evaluated(List<MessageResult> messages, List<MatcherHits> matcherHits, Map<String, Long> fieldSkips,
                     boolean timedOut, List<ParsedValue> parsed, long remainingMillis) {}

    private final ConfigRepository config;
    private final IndexConfigRepository index;
    private final MessageRouter router;
    private final MessageIndexer indexer;
    private final StreamQueryExecutor executor;
    private final JoxetteProperties properties;
    private final Clock clock;
    private final Duration budget;
    private final PreviewSampler sampler;

    @Autowired
    public IndexPreviewService(ConfigRepository config, IndexConfigRepository index, MessageRouter router,
                               EntityIdExtractor extractor,
                               @Qualifier("streamQueryExecutor") StreamQueryExecutor executor, JoxetteProperties properties) {
        this(config, index, router, extractor, executor, properties, Clock.systemUTC(), EVALUATION_BUDGET, MAX_SAMPLE_BYTES);
    }

    /** Tests: an injectable clock, evaluation budget and sample byte cap. */
    IndexPreviewService(ConfigRepository config, IndexConfigRepository index, MessageRouter router, EntityIdExtractor extractor,
                        StreamQueryExecutor executor, JoxetteProperties properties, Clock clock, Duration budget,
                        long maxSampleBytes) {
        this.config = config;
        this.index = index;
        this.router = router;
        this.indexer = new MessageIndexer(extractor, false);   // a failed build is flagged per message, never logged
        this.executor = executor;
        this.properties = properties;
        this.clock = clock;
        this.budget = budget;
        this.sampler = new PreviewSampler(executor, maxSampleBytes, clock);
    }

    public PreviewResponse preview(String topic, PreviewRequest req) throws SQLException {
        TopicConfig tc = config.findTopic(topic).orElseThrow(() -> ResourceNotFoundException.topic(topic));
        if (req == null) throw ValidationException.field("body", "is required");
        boolean supplied = req.messages() != null;
        if (supplied && (req.from() != null || req.to() != null || req.sample() != null || req.spread() != null)) {
            throw ValidationException.field("messages", "send either messages or from/to/sample/spread, not both");
        }
        TopicIndexPlan candidate = candidate(topic, tc, req);
        List<Warning> warnings = warnings(topic, tc, candidate);
        PreviewSampler.Sample sample = supplied
                ? new PreviewSampler.Sample(supplied(topic, req.messages()), false, null, null, null)
                : sampled(topic, tc, req, Deadline.in(SAMPLING_BUDGET), new CancelToken());
        Evaluated ev = evaluate(candidate, sample.messages(), new CancelToken());
        return response(candidate, topic, sample, ev, warnings, null, null, List.of(), false);
    }

    private PreviewResponse response(TopicIndexPlan candidate, String topic, PreviewSampler.Sample sample, Evaluated ev,
                                     List<Warning> warnings, String sampleId, CompareView compare,
                                     List<Suggestion> suggestions, boolean suggestionsTruncated) {
        String reason = ev.timedOut() ? TRUNCATED_TIME : sample.bytesTruncated() ? TRUNCATED_BYTES : null;
        JoxetteProperties.Index cfg = properties.getIndex();
        return new PreviewResponse(candidate.stamp(), ev.messages(), ev.matcherHits(), ev.fieldSkips(), reason != null,
                reason, cfg.isEnabled(), router.snapshot().hasPlan(topic), cfg.getConflictCheck().name().toLowerCase(Locale.ROOT),
                warnings, sample.windowTotal(), sampleId, sample.sampledFrom(), sample.sampledAt(), compare, suggestions,
                suggestionsTruncated);
    }

    /** A newer preview of the same session replaced this one (spec 7.2 Supersede); the UI ignores it. */
    static JoxetteException superseded() {
        return new ConflictException("A newer preview of this editor session replaced this request").withReason("superseded");
    }

    /** Supplied messages (no stored view). */
    Evaluated evaluate(TopicIndexPlan candidate, List<KafkaMessage> messages) {
        return evaluate(candidate, messages.stream().map(m -> new PreviewSampler.SampledMessage(m, null, null, false)).toList(),
                new CancelToken());
    }

    /** Evaluates in order until done, the budget runs out (checked before each message) or {@code token} is cancelled. */
    Evaluated evaluate(TopicIndexPlan candidate, List<PreviewSampler.SampledMessage> messages, CancelToken token) {
        long start = clock.millis();
        long budgetMs = budget.toMillis();
        boolean timedOut = false;
        List<MessageResult> results = new ArrayList<>(messages.size());
        List<ParsedValue> parsedValues = new ArrayList<>(messages.size());
        Map<String, TreeMap<Integer, Long>> hits = new TreeMap<>();
        Map<String, Long> skips = new TreeMap<>();
        for (PreviewSampler.SampledMessage s : messages) {
            if (token.isCancelled()) throw superseded();
            if (clock.millis() - start >= budgetMs) {
                timedOut = true;
                break;
            }
            KafkaMessage m = s.message();
            ParsedValue parsed = new ParsedValue(m.value());
            // ALL with a cadence of 1: every later matcher runs, so every conflict in the sample is reported
            MessageIndexer.Evaluation ev = indexer.evaluate(m, parsed, candidate,
                    JoxetteProperties.Index.ConflictCheck.ALL, 1, true, null);
            Map<String, String> entities = new TreeMap<>();
            Map<String, Long> matched = new TreeMap<>();
            Map<String, Integer> winners = new TreeMap<>();
            ev.winners().forEach((type, w) -> {
                hits.computeIfAbsent(type, t -> new TreeMap<>()).merge(w.ordinal(), 1L, Long::sum);
                entities.put(type, w.id());
                winners.put(type, w.ordinal());
                if (w.matcher().id() != null) matched.put(type, w.matcher().id().longValue());
            });
            IndexedMetadata md = ev.metadata();
            Map<String, Object> fields = md == null ? Map.of() : md.jsonFields();
            List<String> skipped = md == null ? List.of() : md.skipped();
            skipped.forEach(f -> skips.merge(f, 1L, Long::sum));
            StoredView stored = s.recorded() ? new StoredView(s.storedMessageType(), null) : null;
            results.add(new MessageResult(m.partition(), m.offset(), Instant.ofEpochMilli(m.timestampMs()), entities,
                    matched, fields, skipped, ev.conflicts().stream()
                    .map(c -> new ConflictView(c.entityType(), c.winnerOrdinal(), c.winnerId(), c.ordinal(), c.id()))
                    .toList(), ev.indexFailed(), winners, stored, s.storedIn()));
            parsedValues.add(parsed);
        }
        List<MatcherHits> matcherHits = new ArrayList<>();
        hits.forEach((type, byOrdinal) -> byOrdinal.forEach((ordinal, n) -> matcherHits.add(new MatcherHits(type, ordinal, n))));
        return new Evaluated(results, matcherHits, skips, timedOut, parsedValues, budgetMs - (clock.millis() - start));
    }

    /**
     * Non-fatal: the write's 409 conditions for the candidate's fields (type stability, sibling types; same context as
     * {@code PUT …/index/fields}) and entity rules on a topic whose mode writes no entity rows.
     */
    private List<Warning> warnings(String topic, TopicConfig tc, TopicIndexPlan candidate) throws SQLException {
        List<Warning> out = new ArrayList<>();
        if (!tc.mode().writesEntities() && !candidate.entities().isEmpty()) {
            out.add(new Warning("entities", "topic '" + topic + "' has mode " + tc.mode().getValue()
                    + ", which writes no entity rows: ingest routes none of the candidate's entity types "
                    + candidate.entityTypes() + " from it"));
        }
        for (IndexValidation.Conflict c : IndexValidation.conflicts(candidate.fields(),
                IndexValidation.context(topic, config, index, properties))) {
            out.add(new Warning("fields." + c.field(), c.reason()));
        }
        return out;
    }

    /** What ingest routes for the topic now, from the stored config (the router's own builder rules). */
    private List<TopicIndexPlan.EntityRule> storedRules(String topic, TopicConfig tc) throws SQLException {
        List<TopicIndexPlan.EntityRule> rules = new ArrayList<>();
        if (!tc.mode().writesEntities()) return rules;
        for (EntityTypeConfig etc : config.listEntityTypes()) {
            for (EntitySourceConfig src : config.listSources(etc.entityType())) {
                if (src.topic().equals(topic)) rules.add(new TopicIndexPlan.EntityRule(etc.entityType(), src.matchers()));
            }
        }
        return rules;
    }

    private TopicIndexPlan candidate(String topic, TopicConfig tc, PreviewRequest req) throws SQLException {
        List<IndexedFieldConfig> fields;
        if (req.fields() == null) {
            fields = index.listFields(topic);
        } else {
            if (req.fields().stream().anyMatch(f -> f == null)) {
                throw ValidationException.field("fields", "must not contain null entries");
            }
            fields = req.fields().stream().map(TopicIndexController::toField).toList();
        }
        Map<String, List<EntitySourceConfig.MatcherConfig>> rules = new TreeMap<>();
        for (TopicIndexPlan.EntityRule r : storedRules(topic, tc)) rules.put(r.entityType(), r.matchers());
        if (req.entities() != null) {
            for (Map.Entry<String, List<PreviewMatcher>> e : req.entities().entrySet()) {
                String type = e.getKey();
                List<PreviewMatcher> list = e.getValue();
                if (type == null || !TopicIndexPlan.ENTITY_TYPE.matcher(type).matches()) {
                    throw ValidationException.field("entities", "entity type must match " + TopicIndexPlan.ENTITY_TYPE.pattern()
                            + " (got '" + type + "')");
                }
                if (list == null || list.isEmpty()) {
                    rules.remove(type);
                    continue;
                }
                if (list.stream().anyMatch(p -> p == null)) {
                    throw ValidationException.field("entities", "matcher lists must not contain null entries");
                }
                List<EntitySourceConfig.MatcherConfig> matchers = list.stream()
                        .map(p -> new EntitySourceConfig.MatcherConfig(p.id(), null, p.messageType(), source(p.idSource()),
                                p.idExpression()))
                        .toList();
                ConfigRepository.validateMatchers(matchers);
                checkIds(type, topic, matchers);
                rules.put(type, matchers);
            }
        }
        IndexValidation.validate(fields, new IndexValidation.Context(List.of(), List.of(), rules.keySet(), Map.of(),
                properties.getIndex().getMaxFieldsPerTopic(), properties.getIndex().getMaxMembers()));
        List<TopicIndexPlan.EntityRule> entityRules = new ArrayList<>();
        rules.forEach((type, matchers) -> entityRules.add(new TopicIndexPlan.EntityRule(type, matchers)));
        try {
            return TopicIndexPlan.build(topic, entityRules, fields);
        } catch (IllegalArgumentException e) {
            // the checks above cover build()'s rules; this keeps any future one a 400, never a 500
            throw ValidationException.field("entities", e.getMessage());
        }
    }

    /** A candidate's ids must be the (type, topic) pair's own existing matchers, each listed once. */
    private void checkIds(String type, String topic, List<EntitySourceConfig.MatcherConfig> matchers) throws SQLException {
        if (matchers.stream().allMatch(m -> m.id() == null)) return;
        Set<Integer> own = new HashSet<>();
        for (EntitySourceConfig.MatcherConfig m : config.listMatchers(type, topic)) own.add(m.id());
        Set<Integer> listed = new HashSet<>();
        for (EntitySourceConfig.MatcherConfig m : matchers) {
            if (m.id() == null) continue;
            if (!own.contains(m.id())) {
                throw ValidationException.field("entities", "matcher id " + m.id() + " does not belong to " + type + "/" + topic);
            }
            if (!listed.add(m.id())) {
                throw ValidationException.field("entities", "matcher id " + m.id() + " is listed more than once");
            }
        }
    }

    private static IdSource source(String raw) {
        try {
            return raw == null ? IdSource.VALUE : IdSource.fromValue(raw);
        } catch (IllegalArgumentException e) {
            throw ValidationException.field("idSource", "must be key, value or header (got '" + raw + "')");
        }
    }

    private static List<PreviewSampler.SampledMessage> supplied(String topic, List<PreviewMessage> messages) {
        if (messages.size() > MAX_MESSAGES) throw ValidationException.field("messages", "at most " + MAX_MESSAGES);
        List<PreviewSampler.SampledMessage> out = new ArrayList<>(messages.size());
        long now = System.currentTimeMillis();
        for (int i = 0; i < messages.size(); i++) {
            PreviewMessage p = messages.get(i);
            if (p == null) throw ValidationException.field("messages", "must not contain null entries");
            if (p.value() != null && p.value().length() > MAX_VALUE_CHARS) {
                throw ValidationException.field("messages", "message " + i + ": value longer than " + MAX_VALUE_CHARS + " characters");
            }
            List<KafkaMessage.Header> headers = new ArrayList<>();
            if (p.headers() != null) {
                for (PreviewHeader h : p.headers()) {
                    if (h == null || h.key() == null) throw ValidationException.field("messages", "message " + i + ": header without a key");
                    headers.add(new KafkaMessage.Header(h.key(), h.value() == null ? new byte[0] : h.value().getBytes(StandardCharsets.UTF_8)));
                }
            }
            out.add(new PreviewSampler.SampledMessage(new KafkaMessage(topic, 0, i, now, p.key(),
                    p.value() == null ? null : p.value().getBytes(StandardCharsets.UTF_8), headers), null, null, false));
        }
        return out;
    }

    /** The sample source of {@code topic}: its general table (entity tables for entity_only, Task P1-7). */
    PreviewSampler.Source source(String topic, TopicConfig tc) {
        if (tc.mode() == TopicMode.ENTITY_ONLY) {
            throw ValidationException.field("messages", "topic '" + topic + "' has no general cassette to sample; supply messages");
        }
        return PreviewSampler.Source.general(topic);
    }

    /** The spec of a sampling request: spread, window and size (also the sample cache's key part). */
    record SampleSpec(String spread, Instant from, Instant to, int sample) {
        String key(String sourceKind) {
            return sourceKind + "|" + spread + "|" + from + "|" + to + "|" + sample;
        }
    }

    SampleSpec spec(PreviewRequest req) {
        String spread = req.spread() == null ? SPREAD_NEWEST : req.spread();
        if (!spread.equals(SPREAD_NEWEST) && !spread.equals(SPREAD_EVEN)) {
            throw ValidationException.field("spread", "must be newest or even (got '" + spread + "')");
        }
        int sample = req.sample() == null ? DEFAULT_SAMPLE : req.sample();
        if (sample < 1 || sample > MAX_SAMPLE) throw ValidationException.field("sample", "must be between 1 and " + MAX_SAMPLE);
        boolean window = req.from() != null || req.to() != null;
        if (window && (req.from() == null || req.to() == null || !req.from().isBefore(req.to()))) {
            throw ValidationException.field("from", "from and to (from < to) are both required when either is set");
        }
        if (spread.equals(SPREAD_EVEN) && !window) {
            throw ValidationException.field("from", "from and to are required for spread even");
        }
        return new SampleSpec(spread, req.from(), req.to(), sample);
    }

    PreviewSampler.Sample sampled(String topic, TopicConfig tc, PreviewRequest req, Deadline deadline, CancelToken token) {
        return sampleWith(source(topic, tc), spec(req), deadline, token);
    }

    /** The one dispatch on the spread (the session's shared sampling uses it too, Task P1-9). */
    PreviewSampler.Sample sampleWith(PreviewSampler.Source source, SampleSpec spec, Deadline deadline, CancelToken token) {
        return spec.spread().equals(SPREAD_EVEN)
                ? sampler.even(source, spec.from(), spec.to(), spec.sample(), deadline, token)
                : sampler.newest(source, spec.from(), spec.to(), spec.sample(), deadline, token);
    }
}
```

In `TopicIndexPreviewController`, replace the `description` with:

```java
            description = "Body: {fields?, entities?: {<type>: [{id?, messageType?, idSource, idExpression}]}, "
                    + "messages?: [{key, value, headers}] (<= 100, values <= 1 MiB) | from?, to?, sample (<= 2000, default "
                    + "200), spread (newest (default) | even)}. newest without from/to samples the newest messages of the "
                    + "whole topic; even needs from/to, keeps every k-th row of the window and reports windowTotal (rows). "
                    + "The sample keeps one row per (partition, offset), the newest recorded copy. Omitted fields/entities "
                    + "default to the stored config. Per message: entities, matched, winners (deciding matcher positions), "
                    + "fields, skipped, conflicts (mode all), indexFailed, stored.messageType (sampled messages); totals: "
                    + "per-matcher wins, per-field skips, the candidate's stamp, indexEnabled, currentPlanUsable, "
                    + "conflictCheck, warnings, sampledFrom, sampledAt. Evaluation stops after 10 s and sampling at 64 MiB "
                    + "of values: truncated=true with truncatedReason time|bytes.")
```

`docs/metadata-index.md` — append to "## Matcher editor (P1)":

```markdown
### Preview sampling

`POST /v1/topics/{topic}/index/preview` samples one row per `(topic, kafka_partition, kafka_offset)`, the newest
recorded copy, so redelivered copies count once:

- `spread: "newest"` (default), optionally without `from`/`to`: a top-N of the newest `sample × 1.1` rows by
  `kafka_timestamp`, topped up (up to 3 times) when copies leave it short, then the payloads of the kept copies. The
  sample stops before its values would pass 64 MiB (newest first, `truncatedReason: "bytes"`; a single larger value is
  taken alone).
- `spread: "even"` (needs `from`/`to`): counts the window's rows (`windowTotal`, copies included), reads the window's
  narrow columns in order and keeps every k-th row (k = ⌈rows / sample⌉); past 64 MiB k doubles until the values fit
  (the sample thins evenly, `truncatedReason: "bytes"`).
- Payloads are fetched in batches of 500 kept rows, each bounded by `kafka_timestamp IN (…)` of its own rows. All
  sampling queries share one 10 s deadline on the timeline pool. Per message the response adds `winners`
  (`{<type>: <deciding matcher position>}`) and, for sampled messages, `stored.messageType` (the general row's label).
```

- [ ] **Step 4: Run the preview tests**

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest='PreviewSamplerTest,IndexPreviewServiceTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS (the existing tests keep passing: newest-first ordering, the byte cap with `truncatedReason: "bytes"`, the `entity_only` 400).

- [ ] **Step 5: Regenerate the OpenAPI document**

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service verify -Dit.test=SpringDocIT -Dtest=NoSuchTest -Dsurefire.failIfNoSpecifiedTests=false -Dfailsafe.failIfNoSpecifiedTests=false && git diff --stat docs/openapi.json`
Expected: BUILD SUCCESS; the preview schemas gain the new members.

- [ ] **Step 6: Commit**

```bash
git add joxette-service/src/main/java/com/joxette/index/IndexPreviewService.java \
  joxette-service/src/main/java/com/joxette/index/TopicIndexPreviewController.java \
  joxette-service/src/test/java/com/joxette/index/IndexPreviewServiceTest.java \
  docs/metadata-index.md docs/openapi.json
git commit -m "Index preview: newest without a window, spread=even with windowTotal, one row per position

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task P1-7: Entity-table sampling for `entity_only` topics

**Files:**
- Modify: `joxette-service/src/main/java/com/joxette/index/PreviewSampler.java`
- Modify: `joxette-service/src/main/java/com/joxette/index/IndexPreviewService.java`
- Modify: `joxette-service/src/test/java/com/joxette/index/IndexPreviewServiceTest.java`
- Modify: `docs/metadata-index.md`

**Interfaces:**
- Consumes: `PreviewSampler.Source`, `Part` (P1-6a); `IndexPreviewService#source` (P1-6b); `ConfigRepository#listEntityTypes`, `#listSources`.
- Produces:
  - `static PreviewSampler.Source PreviewSampler.Source.entity(String topic, List<String> types)` (kind `entity`; types outside `TopicIndexPlan.ENTITY_TYPE` are skipped).
  - `IndexPreviewService#source(String topic, TopicConfig tc)` now returns the entity source for `entity_only` topics.
  - `IndexPreviewService#sourceKind(TopicConfig tc): String` (`general` | `entity`).
  - Response `sampledFrom: "entity"`, per message `storedIn: <type>` for entity-sampled messages.

- [ ] **Step 1: Write the failing test**

In `IndexPreviewServiceTest.java`, replace `anEntityOnlyTopic_needsSuppliedMessages` with:

```java
    @Test
    void anEntityOnlyTopic_isSampledFromItsEntityTables_onePerPosition() throws Exception {
        config.upsertTopic("feed", "entity_only", false);
        config.upsertEntityType("market", 16);
        config.upsertSource("market", "feed", "entity_only", List.of(new MatcherConfig(null, IdSource.VALUE, "$.marketId")));
        DuckDBTestSupport.createEntityTable(conn, "fixture");
        DuckDBTestSupport.createEntityTable(conn, "market");
        byte[] v = "{\"fixtureId\":\"1\",\"marketId\":\"m\"}".getBytes(StandardCharsets.UTF_8);
        DuckDBTestSupport.insertEntityRow(conn, "fixture", "1", 0, "fx", "feed", 0, 10, T0, T0, "k", v);   // stored in both types
        DuckDBTestSupport.insertEntityRow(conn, "market", "m", 0, "mk", "feed", 0, 10, T0, T0, "k", v);
        DuckDBTestSupport.insertEntityRow(conn, "market", "m", 0, "mk", "feed", 0, 11, T0.plusSeconds(1), T0, "k", v);
        DuckDBTestSupport.insertEntityRow(conn, "market", "m", 0, "mk", "other", 0, 12, T0.plusSeconds(2), T0, "k", v);

        IndexPreviewService.PreviewResponse even = service.preview("feed", new IndexPreviewService.PreviewRequest(null, null,
                null, T0, T0.plusSeconds(60), 100, "even", null, null, null));
        assertThat(even.sampledFrom()).isEqualTo("entity");
        assertThat(even.windowTotal()).as("rows of the topic in its types' tables").isEqualTo(3L);
        assertThat(even.messages()).extracting(IndexPreviewService.MessageResult::offset).containsExactly(10L, 11L);
        assertThat(even.messages().get(1).storedIn()).isEqualTo("market");
        assertThat(even.messages().get(0).stored().messageType()).as("entity rows carry no general label").isNull();

        IndexPreviewService.PreviewResponse newest = service.preview("feed", new IndexPreviewService.PreviewRequest(null, null,
                null, null, null, 100, "newest", null, null, null));
        assertThat(newest.messages()).extracting(IndexPreviewService.MessageResult::offset).containsExactly(11L, 10L);
    }

    @Test
    void anEntityOnlyTopicFeedingNoTypeSamplesNothing() throws Exception {
        config.upsertTopic("lonely", "entity_only", false);
        IndexPreviewService.PreviewResponse r = service.preview("lonely", new IndexPreviewService.PreviewRequest(null, null,
                null, null, null, 10, "newest", null, null, null));
        assertThat(r.messages()).isEmpty();
        assertThat(r.sampledFrom()).isEqualTo("entity");
    }
```

- [ ] **Step 2: Run test to verify it fails**

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest=IndexPreviewServiceTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: FAIL (`entity_only` still answers 400 "supply messages").

- [ ] **Step 3: Implement**

In `PreviewSampler.Source`, add:

```java
        /** An entity_only topic: the rows with {@code topic = ?} of every type it feeds (copies across types count once). */
        static Source entity(String topic, List<String> types) {
            List<Part> parts = new ArrayList<>();
            for (String type : types) {
                // table names are identifiers: only types the index can name (bootstrap config is not validated here)
                if (TopicIndexPlan.ENTITY_TYPE.matcher(type).matches()) parts.add(new Part("entity_" + type, true, false, type));
            }
            return new Source("entity", topic, List.copyOf(parts));
        }
```

In `IndexPreviewService`, replace `source(...)` and add `sourceKind(...)`:

```java
    /**
     * The sample source of {@code topic}: its general table, or for an entity_only topic (no general table) the entity
     * tables of every type it feeds; only messages that matched an entity when recorded are there.
     */
    PreviewSampler.Source source(String topic, TopicConfig tc) throws SQLException {
        if (tc.mode() != TopicMode.ENTITY_ONLY) return PreviewSampler.Source.general(topic);
        List<String> types = new ArrayList<>();
        for (EntityTypeConfig etc : config.listEntityTypes()) {
            for (EntitySourceConfig src : config.listSources(etc.entityType())) {
                if (src.topic().equals(topic)) types.add(etc.entityType());
            }
        }
        return PreviewSampler.Source.entity(topic, types);
    }

    static String sourceKind(TopicConfig tc) {
        return tc.mode() == TopicMode.ENTITY_ONLY ? "entity" : "general";
    }
```

and change `sampled(...)` to declare `throws SQLException` (its caller `preview` already does).

Append to `docs/metadata-index.md` under "### Preview sampling":

```markdown
- `entity_only` topics (no general table) are sampled from the entity tables of every type they feed: distinct positions
  of rows with `topic = ?`, payload from any copy, same spreads and caps. The response says `sampledFrom: "entity"` and
  each message `storedIn: <type>` (a table that holds it). Only messages that matched an entity when recorded are there.
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest='IndexPreviewServiceTest,PreviewSamplerTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add joxette-service/src/main/java/com/joxette/index/PreviewSampler.java \
  joxette-service/src/main/java/com/joxette/index/IndexPreviewService.java \
  joxette-service/src/test/java/com/joxette/index/IndexPreviewServiceTest.java docs/metadata-index.md
git commit -m "Index preview: sample entity_only topics from their entity tables

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task P1-8: Preview sample cache and `sampleId`

**Files:**
- Create: `joxette-service/src/main/java/com/joxette/index/PreviewSampleCache.java`
- Modify: `joxette-service/src/main/java/com/joxette/config/JoxetteProperties.java`
- Modify: `joxette-service/src/main/java/com/joxette/index/IndexPreviewService.java`
- Modify: `docs/metadata-index.md`
- Test: `joxette-service/src/test/java/com/joxette/index/PreviewSampleCacheTest.java`
- Test: `joxette-service/src/test/java/com/joxette/index/IndexPreviewSampleIdTest.java`

**Interfaces:**
- Consumes: `PreviewSampler.Sample`, `SampledMessage#bytes()` (P1-6a); `IndexPreviewService#spec`, `#sampled` (P1-6b); `SampleExpiredException` (P1-1); `IndexPreviewService#sourceKind` (P1-7).
- Produces:
  - `PreviewSampleCache(long maxBytes, Duration ttl, Clock clock)`; `PreviewSampleCache.Entry` with `id()`, `topic()`, `source()`, `spec()`, `sample()`, `bytes()`; `Entry put(String topic, String source, String spec, PreviewSampler.Sample sample)`; `Entry get(String id)` (null when unknown or expired; touches); `int size()`; `long totalBytes()`. `PreviewSampleCache.TTL = 5 min`.
  - `JoxetteProperties.Index#getPreview(): JoxetteProperties.Index.Preview` with `DataSize getSampleCacheBytes()` (`joxette.index.preview.sample-cache-bytes`, default 256 MB).
  - Request `sampleId` (exclusive with `messages`, `from`, `to`, `sample`, `spread`); response `sampleId` on every sampled answer.

- [ ] **Step 1: Write the failing tests**

`PreviewSampleCacheTest.java`:

```java
package com.joxette.index;

import com.joxette.replay.KafkaMessage;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class PreviewSampleCacheTest {

    static final class MutableClock extends Clock {
        Instant now = Instant.parse("2026-12-10T10:00:00Z");
        @Override public ZoneId getZone() { return ZoneOffset.UTC; }
        @Override public Clock withZone(ZoneId zone) { return this; }
        @Override public Instant instant() { return now; }
    }

    static PreviewSampler.Sample sampleOf(int valueBytes) {
        KafkaMessage m = new KafkaMessage("feed", 0, 0, 0, null, new byte[valueBytes], List.of());
        return new PreviewSampler.Sample(List.of(new PreviewSampler.SampledMessage(m, null, null, true)), false, null,
                "general", Instant.EPOCH);
    }

    @Test
    void anEntryLivesFiveMinutesAfterItsLastUse() {
        MutableClock clock = new MutableClock();
        PreviewSampleCache cache = new PreviewSampleCache(1000, PreviewSampleCache.TTL, clock);
        PreviewSampleCache.Entry e = cache.put("feed", "general", "spec", sampleOf(10));
        clock.now = clock.now.plus(Duration.ofMinutes(4));
        assertThat(cache.get(e.id())).isSameAs(e);
        clock.now = clock.now.plus(Duration.ofMinutes(4));   // 4 min after the last use
        assertThat(cache.get(e.id())).isSameAs(e);
        clock.now = clock.now.plus(Duration.ofMinutes(5));
        assertThat(cache.get(e.id())).isNull();
        assertThat(cache.totalBytes()).isZero();
    }

    @Test
    void theLeastRecentlyUsedEntriesGoFirstWhenTheBytesRunOut() {
        PreviewSampleCache cache = new PreviewSampleCache(250, PreviewSampleCache.TTL, new MutableClock());
        PreviewSampleCache.Entry a = cache.put("feed", "general", "a", sampleOf(100));
        PreviewSampleCache.Entry b = cache.put("feed", "general", "b", sampleOf(100));
        cache.get(a.id());   // a is now newer than b
        PreviewSampleCache.Entry c = cache.put("feed", "general", "c", sampleOf(100));
        assertThat(cache.get(b.id())).isNull();
        assertThat(cache.get(a.id())).isSameAs(a);
        assertThat(cache.get(c.id())).isSameAs(c);
        assertThat(cache.totalBytes()).isEqualTo(200);
    }

    @Test
    void anEntryLargerThanTheCapStillServesItsOwnRequest() {
        PreviewSampleCache cache = new PreviewSampleCache(50, PreviewSampleCache.TTL, new MutableClock());
        PreviewSampleCache.Entry big = cache.put("feed", "general", "big", sampleOf(100));
        assertThat(cache.get(big.id())).isSameAs(big);
        cache.put("feed", "general", "next", sampleOf(10));
        assertThat(cache.get(big.id())).isNull();
        assertThat(cache.size()).isEqualTo(1);
    }
}
```

`IndexPreviewSampleIdTest.java`:

```java
package com.joxette.index;

import com.joxette.api.error.SampleExpiredException;
import com.joxette.api.error.ValidationException;
import com.joxette.config.JoxetteProperties;
import com.joxette.management.ConfigRepository;
import com.joxette.management.EntitySourceConfig.MatcherConfig;
import com.joxette.management.IdSource;
import com.joxette.metrics.JoxetteMetrics;
import com.joxette.replay.EntityIdExtractor;
import com.joxette.replay.MessageRouter;
import com.joxette.support.DuckDBTestSupport;
import com.joxette.timeline.StreamQueryExecutor;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.duckdb.DuckDBConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IndexPreviewSampleIdTest {

    static final Instant T0 = Instant.parse("2026-12-07T10:00:00Z");

    Connection conn;
    Connection executorBase;
    StreamQueryExecutor executor;
    IndexPreviewService service;
    ConfigRepository config;

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newConnection();
        JoxetteProperties props = new JoxetteProperties();
        config = new ConfigRepository(conn, props);
        IndexConfigRepository index = new IndexConfigRepository(conn, props);
        config.upsertTopic("feed", "both", false);
        config.upsertTopic("other", "both", false);
        config.upsertEntityType("fixture", 16);
        config.upsertSource("fixture", "feed", "both", List.of(new MatcherConfig(null, IdSource.VALUE, "$.fixtureId")));
        MessageRouter router = new MessageRouter(config, new EntityIdExtractor(), new JoxetteMetrics(new SimpleMeterRegistry()), index, props);
        executorBase = ((DuckDBConnection) conn).duplicate();
        executor = new StreamQueryExecutor(executorBase, Duration.ofSeconds(5), 2);
        service = new IndexPreviewService(config, index, router, new EntityIdExtractor(), executor, props);
        DuckDBTestSupport.createGeneralCassetteTable(conn, "feed");
        DuckDBTestSupport.createGeneralCassetteTable(conn, "other");
        DuckDBTestSupport.insertCassetteRow(conn, "feed", 0, 1, T0, T0, "k1", "{\"fixtureId\":\"1\"}".getBytes(StandardCharsets.UTF_8));
    }

    @AfterEach
    void tearDown() throws Exception {
        executor.close();
        executorBase.close();
        conn.close();
    }

    static IndexPreviewService.PreviewRequest latest() {
        return new IndexPreviewService.PreviewRequest(null, null, null, null, null, 500, "newest", null, null, null);
    }

    static IndexPreviewService.PreviewRequest withSample(String sampleId) {
        return new IndexPreviewService.PreviewRequest(null, null, null, null, null, null, null, sampleId, null, null);
    }

    @Test
    void aSampleIdEvaluatesTheSameMessagesAgain() throws Exception {
        IndexPreviewService.PreviewResponse first = service.preview("feed", latest());
        assertThat(first.sampleId()).isNotBlank();
        DuckDBTestSupport.insertCassetteRow(conn, "feed", 0, 2, T0.plusSeconds(1), T0, "k2",
                "{\"fixtureId\":\"2\"}".getBytes(StandardCharsets.UTF_8));

        IndexPreviewService.PreviewResponse again = service.preview("feed", withSample(first.sampleId()));

        assertThat(again.sampleId()).isEqualTo(first.sampleId());
        assertThat(again.messages()).extracting(IndexPreviewService.MessageResult::offset).containsExactly(1L);
        assertThat(again.sampledAt()).isEqualTo(first.sampledAt());
    }

    @Test
    void anUnknownSampleIdIs410() {
        assertThatThrownBy(() -> service.preview("feed", withSample("nope")))
                .isInstanceOfSatisfying(SampleExpiredException.class, e -> assertThat(e.reason()).isEqualTo("sample-expired"));
    }

    @Test
    void aSampleIdIsBoundToItsTopicAndSource() throws Exception {
        String id = service.preview("feed", latest()).sampleId();
        assertThatThrownBy(() -> service.preview("other", withSample(id)))
                .isInstanceOf(ValidationException.class).hasMessageContaining("sampleId");
        config.upsertTopic("feed", "entity_only", false);   // the source of "feed" is now its entity tables
        assertThatThrownBy(() -> service.preview("feed", withSample(id)))
                .isInstanceOf(ValidationException.class).hasMessageContaining("sampleId");
    }

    @Test
    void aSampleIdExcludesSamplingParameters() throws Exception {
        String id = service.preview("feed", latest()).sampleId();
        assertThatThrownBy(() -> service.preview("feed", new IndexPreviewService.PreviewRequest(null, null, null,
                null, null, 10, null, id, null, null))).isInstanceOf(ValidationException.class).hasMessageContaining("sampleId");
    }

    @Test
    void suppliedMessagesGetNoSampleId() throws Exception {
        assertThat(service.preview("feed", new IndexPreviewService.PreviewRequest(null, null,
                List.of(new IndexPreviewService.PreviewMessage(null, "{}", null)), null, null, null)).sampleId()).isNull();
    }
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest='PreviewSampleCacheTest,IndexPreviewSampleIdTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: compilation FAILS (`PreviewSampleCache` missing).

- [ ] **Step 3: Implement**

`PreviewSampleCache.java`:

```java
package com.joxette.index;

import java.time.Clock;
import java.time.Duration;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.UUID;

/**
 * Spec 7.2 {@code sampleId}: sampled messages kept in memory on this node for {@link #TTL} after last use, least recently
 * used first out once their message bytes pass {@code maxBytes} (an entry larger than the cap still serves the request
 * that made it). Parse trees are not kept. Bound to its topic and sample source.
 */
final class PreviewSampleCache {

    static final Duration TTL = Duration.ofMinutes(5);

    static final class Entry {
        private final String id;
        private final String topic;
        private final String source;
        private final String spec;
        private final PreviewSampler.Sample sample;
        private final long bytes;
        private long lastUsed;

        Entry(String id, String topic, String source, String spec, PreviewSampler.Sample sample, long bytes, long lastUsed) {
            this.id = id;
            this.topic = topic;
            this.source = source;
            this.spec = spec;
            this.sample = sample;
            this.bytes = bytes;
            this.lastUsed = lastUsed;
        }

        String id() { return id; }
        String topic() { return topic; }
        String source() { return source; }
        String spec() { return spec; }
        PreviewSampler.Sample sample() { return sample; }
        long bytes() { return bytes; }
    }

    private final long maxBytes;
    private final Duration ttl;
    private final Clock clock;
    /** Access order: iteration starts at the least recently used entry. */
    private final LinkedHashMap<String, Entry> entries = new LinkedHashMap<>(16, 0.75f, true);
    private long total;

    PreviewSampleCache(long maxBytes, Duration ttl, Clock clock) {
        this.maxBytes = maxBytes;
        this.ttl = ttl;
        this.clock = clock;
    }

    synchronized Entry put(String topic, String source, String spec, PreviewSampler.Sample sample) {
        long bytes = 0;
        for (PreviewSampler.SampledMessage m : sample.messages()) bytes += m.bytes();
        Entry entry = new Entry(UUID.randomUUID().toString(), topic, source, spec, sample, bytes, clock.millis());
        entries.put(entry.id, entry);
        total += bytes;
        expire();
        Iterator<Entry> it = entries.values().iterator();
        while (total > maxBytes && it.hasNext()) {
            Entry old = it.next();
            if (old == entry) continue;
            it.remove();
            total -= old.bytes;
        }
        return entry;
    }

    /** The entry, touched; null when unknown, expired or evicted. */
    synchronized Entry get(String id) {
        expire();
        Entry e = entries.get(id);
        if (e != null) e.lastUsed = clock.millis();
        return e;
    }

    synchronized int size() {
        return entries.size();
    }

    synchronized long totalBytes() {
        return total;
    }

    private void expire() {
        long now = clock.millis();
        Iterator<Entry> it = entries.values().iterator();
        while (it.hasNext()) {
            Entry e = it.next();
            if (now - e.lastUsed >= ttl.toMillis()) {
                it.remove();
                total -= e.bytes;
            }
        }
    }
}
```

`JoxetteProperties.Index` — add the nested class and accessor (inside `public static class Index`):

```java
        private Preview preview = new Preview();

        public Preview getPreview() { return preview; }
        public void setPreview(Preview preview) { this.preview = preview; }

        /** {@code joxette.index.preview.*}: the matcher editor preview (spec 7.2). */
        public static class Preview {
            /**
             * Message bytes of preview samples kept per node for {@code sampleId} reuse (LRU, 5 min after last use).
             * Budget about twice this in heap for Java object overhead.
             */
            private org.springframework.util.unit.DataSize sampleCacheBytes = org.springframework.util.unit.DataSize.ofMegabytes(256);

            public org.springframework.util.unit.DataSize getSampleCacheBytes() { return sampleCacheBytes; }
            public void setSampleCacheBytes(org.springframework.util.unit.DataSize sampleCacheBytes) { this.sampleCacheBytes = sampleCacheBytes; }
        }
```

`IndexPreviewService` — add `import com.joxette.api.error.SampleExpiredException;`, a field `private final PreviewSampleCache cache;` initialised in the 9-arg constructor:

```java
        this.cache = new PreviewSampleCache(properties.getIndex().getPreview().getSampleCacheBytes().toBytes(),
                PreviewSampleCache.TTL, clock);
```

and replace `preview(...)` with:

```java
    public PreviewResponse preview(String topic, PreviewRequest req) throws SQLException {
        TopicConfig tc = config.findTopic(topic).orElseThrow(() -> ResourceNotFoundException.topic(topic));
        if (req == null) throw ValidationException.field("body", "is required");
        boolean supplied = req.messages() != null;
        boolean samplingParams = req.from() != null || req.to() != null || req.sample() != null || req.spread() != null;
        if (supplied && (samplingParams || req.sampleId() != null)) {
            throw ValidationException.field("messages", "send either messages or from/to/sample/spread/sampleId, not both");
        }
        if (req.sampleId() != null && samplingParams) {
            throw ValidationException.field("sampleId", "send either sampleId or from/to/sample/spread, not both");
        }
        TopicIndexPlan candidate = candidate(topic, tc, req);
        List<Warning> warnings = warnings(topic, tc, candidate);
        PreviewSampler.Sample sample;
        String sampleId = null;
        if (supplied) {
            sample = new PreviewSampler.Sample(supplied(topic, req.messages()), false, null, null, null);
        } else {
            PreviewSampleCache.Entry entry = req.sampleId() != null
                    ? cached(topic, tc, req.sampleId())
                    : sampleAndCache(topic, tc, req, Deadline.in(SAMPLING_BUDGET), new CancelToken());
            sample = entry.sample();
            sampleId = entry.id();
        }
        Evaluated ev = evaluate(candidate, sample.messages(), new CancelToken());
        return response(candidate, topic, sample, ev, warnings, sampleId, null, List.of(), false);
    }

    /** The cached sample {@code sampleId}: 410 when this node doesn't hold it, 400 for another topic or source. */
    PreviewSampleCache.Entry cached(String topic, TopicConfig tc, String sampleId) {
        PreviewSampleCache.Entry e = cache.get(sampleId);
        if (e == null) throw new SampleExpiredException(sampleId);
        if (!e.topic().equals(topic) || !e.source().equals(sourceKind(tc))) {
            throw ValidationException.field("sampleId", "belongs to another topic or sample source; request a new sample");
        }
        return e;
    }

    PreviewSampleCache.Entry sampleAndCache(String topic, TopicConfig tc, PreviewRequest req, Deadline deadline,
                                            CancelToken token) throws SQLException {
        String kind = sourceKind(tc);
        SampleSpec spec = spec(req);
        return cache.put(topic, kind, spec.key(kind), sampled(topic, tc, req, deadline, token));
    }
```

Append to `docs/metadata-index.md` under "### Preview sampling":

```markdown
- Every sampled answer carries `sampleId`. A request with `sampleId` (instead of `from`/`to`/`sample`/`spread`) skips
  sampling and evaluates the same messages, so counts compare across edits. Samples stay on the node for 5 min after last
  use, LRU within `joxette.index.preview.sample-cache-bytes` (default 256 MB of message bytes; budget about twice that
  in heap). An unknown or evicted id is `410 ERR_SAMPLE_EXPIRED` (`reason: "sample-expired"`): re-sample. A `sampleId`
  of another topic or sample source is a `400`.
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest='PreviewSampleCacheTest,IndexPreviewSampleIdTest,IndexPreviewServiceTest,JoxettePropertiesIndexTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add joxette-service/src/main/java/com/joxette/index/PreviewSampleCache.java \
  joxette-service/src/main/java/com/joxette/config/JoxetteProperties.java \
  joxette-service/src/main/java/com/joxette/index/IndexPreviewService.java \
  joxette-service/src/test/java/com/joxette/index/PreviewSampleCacheTest.java \
  joxette-service/src/test/java/com/joxette/index/IndexPreviewSampleIdTest.java docs/metadata-index.md
git commit -m "Index preview: per-node sample cache behind sampleId (410 when expired)

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task P1-9: Preview sessions — supersede evaluation, share in-flight sampling

**Files:**
- Create: `joxette-service/src/main/java/com/joxette/index/PreviewSessions.java`
- Modify: `joxette-service/src/main/java/com/joxette/index/IndexPreviewService.java`
- Modify: `joxette-service/src/main/java/com/joxette/index/TopicIndexPreviewController.java`
- Modify: `docs/metadata-index.md`, `docs/openapi.json` (regenerated)
- Test: `joxette-service/src/test/java/com/joxette/index/PreviewSessionsTest.java`
- Test: `joxette-service/src/test/java/com/joxette/index/IndexPreviewSessionControllerTest.java`

**Interfaces:**
- Consumes: `CancelToken`, `QueryCancelledException` (P1-5); `PreviewSampleCache.Entry` (P1-8); `IndexPreviewService.superseded()`, `#sampleWith` (P1-6b).
- Produces:
  - `PreviewSessions(Clock clock)`; `CancelToken beginEvaluation(String session)` (cancels the session's previous evaluation; `session == null` → a fresh token); `PreviewSampleCache.Entry sample(String session, String spec, java.util.function.Function<CancelToken, PreviewSampleCache.Entry> sampler)`; `int size()`; `int waiters(String session)` (requests attached to the session's in-flight sampling; tests); `PreviewSessions.IDLE = 5 min`; `PreviewSessions.MAX_SESSIONS = 1024` (the least recently used session is dropped beyond it).
  - `IndexPreviewService#preview(String topic, PreviewRequest req, String session)`; the 2-arg form calls it with `null`.
  - `IndexPreviewService.SESSION_HEADER = "X-Joxette-Preview-Session"`; a malformed header is a 400.

- [ ] **Step 1: Write the failing tests**

`PreviewSessionsTest.java`:

```java
package com.joxette.index;

import com.joxette.timeline.CancelToken;
import com.joxette.timeline.QueryCancelledException;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

class PreviewSessionsTest {

    static PreviewSampleCache.Entry entry(String spec) {
        return new PreviewSampleCache.Entry(spec + "-id", "feed", "general", spec,
                new PreviewSampler.Sample(List.of(), false, null, "general", Instant.EPOCH), 0, 0);
    }

    @Test
    void aNewerEvaluationCancelsTheOlderOneOfTheSameSessionOnly() {
        PreviewSessions sessions = new PreviewSessions(Clock.systemUTC());
        CancelToken first = sessions.beginEvaluation("s1");
        CancelToken other = sessions.beginEvaluation("s2");
        CancelToken second = sessions.beginEvaluation("s1");
        assertThat(first.isCancelled()).isTrue();
        assertThat(second.isCancelled()).isFalse();
        assertThat(other.isCancelled()).isFalse();
        assertThat(sessions.beginEvaluation(null).isCancelled()).isFalse();
    }

    @Test
    void aRequestForTheSameSpecAttachesToTheInFlightSampling() throws Exception {
        PreviewSessions sessions = new PreviewSessions(Clock.systemUTC());
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger samplings = new AtomicInteger();
        CompletableFuture<PreviewSampleCache.Entry> owner = CompletableFuture.supplyAsync(() -> sessions.sample("s1", "A", t -> {
            samplings.incrementAndGet();
            started.countDown();
            await(release);
            return entry("A");
        }));
        started.await(5, TimeUnit.SECONDS);
        CompletableFuture<PreviewSampleCache.Entry> attached = CompletableFuture.supplyAsync(() -> sessions.sample("s1", "A", t -> {
            samplings.incrementAndGet();
            return entry("A2");
        }));
        await().atMost(Duration.ofSeconds(5)).until(() -> sessions.waiters("s1") == 1);   // attached before the release
        release.countDown();
        assertThat(attached.get(5, TimeUnit.SECONDS).id()).isEqualTo("A-id");
        assertThat(owner.get(5, TimeUnit.SECONDS).id()).isEqualTo("A-id");
        assertThat(samplings.get()).isEqualTo(1);
    }

    @Test
    void aRequestForAnotherSpecCancelsTheInFlightSampling() throws Exception {
        PreviewSessions sessions = new PreviewSessions(Clock.systemUTC());
        CountDownLatch started = new CountDownLatch(1);
        CompletableFuture<Throwable> owner = CompletableFuture.supplyAsync(() -> {
            try {
                sessions.sample("s1", "A", t -> {
                    started.countDown();
                    org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(5)).until(t::isCancelled);
                    throw new QueryCancelledException();
                });
                return null;
            } catch (Throwable e) {
                return e;
            }
        });
        started.await(5, TimeUnit.SECONDS);
        PreviewSampleCache.Entry b = sessions.sample("s1", "B", t -> entry("B"));
        assertThat(b.id()).isEqualTo("B-id");
        assertThat(owner.get(5, TimeUnit.SECONDS)).isInstanceOf(QueryCancelledException.class);
    }

    @Test
    void theSessionMapIsCapped() {
        PreviewSessions sessions = new PreviewSessions(Clock.systemUTC());
        for (int i = 0; i < PreviewSessions.MAX_SESSIONS + 10; i++) sessions.beginEvaluation("s" + i);
        assertThat(sessions.size()).isEqualTo(PreviewSessions.MAX_SESSIONS);
    }

    @Test
    void idleSessionsAreForgotten() {
        PreviewSessionsTestClock clock = new PreviewSessionsTestClock();
        PreviewSessions sessions = new PreviewSessions(clock);
        sessions.beginEvaluation("s1");
        clock.now = clock.now.plus(PreviewSessions.IDLE).plusSeconds(1);
        sessions.beginEvaluation("s2");
        assertThat(sessions.size()).isEqualTo(1);
    }

    static final class PreviewSessionsTestClock extends Clock {
        Instant now = Instant.parse("2026-12-10T10:00:00Z");
        @Override public java.time.ZoneId getZone() { return java.time.ZoneOffset.UTC; }
        @Override public Clock withZone(java.time.ZoneId zone) { return this; }
        @Override public Instant instant() { return now; }
    }

    private static void await(CountDownLatch latch) {
        try {
            latch.await(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
```

`IndexPreviewSessionControllerTest.java`:

```java
package com.joxette.index;

import com.joxette.api.error.GlobalExceptionHandler;
import com.joxette.api.error.JoxetteException;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class IndexPreviewSessionControllerTest {

    @Test
    void theSessionHeaderReachesTheService_andSupersededIs409WithItsReason() throws Exception {
        IndexPreviewService service = mock(IndexPreviewService.class);
        when(service.preview(eq("feed"), any(), eq("abc-123"))).thenThrow(IndexPreviewService.superseded());
        MockMvc mvc = MockMvcBuilders.standaloneSetup(new TopicIndexPreviewController(service))
                .setControllerAdvice(new GlobalExceptionHandler()).build();

        mvc.perform(post("/topics/feed/index/preview").header("X-Joxette-Preview-Session", "abc-123")
                        .contentType(MediaType.APPLICATION_JSON).content("{\"messages\":[]}"))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.reason").value("superseded"));
        verify(service).preview(eq("feed"), any(), eq("abc-123"));
    }

    @Test
    void supersededIsAConflict() {
        JoxetteException e = IndexPreviewService.superseded();
        assertThat(e.status().value()).isEqualTo(409);
        assertThat(e.reason()).isEqualTo("superseded");
    }
}
```

Add to `IndexPreviewServiceTest.java`:

```java
    @Test
    void aMalformedSessionIdIs400() {
        assertThatThrownBy(() -> service.preview("feed", new IndexPreviewService.PreviewRequest(null, null, List.of(),
                null, null, null), "not a uuid!")).isInstanceOf(ValidationException.class).hasMessageContaining("Session");
    }
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest='PreviewSessionsTest,IndexPreviewSessionControllerTest,IndexPreviewServiceTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: compilation FAILS.

- [ ] **Step 3: Implement**

`PreviewSessions.java`:

```java
package com.joxette.index;

import com.joxette.timeline.CancelToken;

import java.time.Clock;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

/**
 * Spec 7.2 Supersede, per {@code X-Joxette-Preview-Session}: a newer request cancels the evaluation of the older one
 * still running on this node; sampling is shared: a newer request with the same sample spec while that sample is being
 * read attaches to it, one with another spec cancels it. Sessions idle for {@link #IDLE} are forgotten.
 */
final class PreviewSessions {

    static final Duration IDLE = Duration.ofMinutes(5);

    static final int MAX_SESSIONS = 1024;

    private static final class State {
        CancelToken evaluation = new CancelToken();
        String spec;
        CompletableFuture<PreviewSampleCache.Entry> sampling;
        CancelToken samplingToken;
        final java.util.concurrent.atomic.AtomicInteger waiters = new java.util.concurrent.atomic.AtomicInteger();
        volatile long lastUsed;
    }

    private final ConcurrentHashMap<String, State> sessions = new ConcurrentHashMap<>();
    private final Clock clock;

    PreviewSessions(Clock clock) {
        this.clock = clock;
    }

    /** This request's evaluation token; the session's previous evaluation (if still running) is cancelled. */
    CancelToken beginEvaluation(String session) {
        if (session == null) return new CancelToken();
        State st = state(session);
        CancelToken mine = new CancelToken();
        CancelToken previous;
        synchronized (st) {
            previous = st.evaluation;
            st.evaluation = mine;
        }
        previous.cancel();
        return mine;
    }

    /** The sample for {@code spec}: the session's in-flight one of the same spec, or a new one (cancelling another spec's). */
    PreviewSampleCache.Entry sample(String session, String spec, Function<CancelToken, PreviewSampleCache.Entry> sampler) {
        if (session == null) return sampler.apply(new CancelToken());
        State st = state(session);
        CompletableFuture<PreviewSampleCache.Entry> future;
        CancelToken token = null;
        CancelToken cancelOld = null;
        synchronized (st) {
            if (st.sampling != null && !st.sampling.isDone() && spec.equals(st.spec)) {
                future = st.sampling;
            } else {
                if (st.sampling != null && !st.sampling.isDone()) cancelOld = st.samplingToken;
                future = new CompletableFuture<>();
                token = new CancelToken();
                st.sampling = future;
                st.spec = spec;
                st.samplingToken = token;
            }
        }
        if (cancelOld != null) cancelOld.cancel();
        if (token != null) {
            try {
                PreviewSampleCache.Entry e = sampler.apply(token);
                future.complete(e);
                return e;
            } catch (RuntimeException e) {
                future.completeExceptionally(e);
                throw e;
            }
        }
        st.waiters.incrementAndGet();
        try {
            return future.join();
        } catch (CompletionException e) {
            if (e.getCause() instanceof RuntimeException r) throw r;
            throw e;
        } finally {
            st.waiters.decrementAndGet();
        }
    }

    int size() {
        return sessions.size();
    }

    int waiters(String session) {
        State st = sessions.get(session);
        return st == null ? 0 : st.waiters.get();
    }

    private synchronized State state(String session) {
        long now = clock.millis();
        sessions.values().removeIf(s -> now - s.lastUsed > IDLE.toMillis());
        State st = sessions.computeIfAbsent(session, k -> new State());
        st.lastUsed = now;
        while (sessions.size() > MAX_SESSIONS) {   // client-chosen ids: bound the map, oldest out
            sessions.entrySet().stream().filter(e -> e.getValue() != st)
                    .min(java.util.Comparator.comparingLong(e -> e.getValue().lastUsed))
                    .ifPresent(e -> sessions.remove(e.getKey()));
        }
        return st;
    }
}
```

`IndexPreviewService` — add imports `com.joxette.timeline.QueryCancelledException`, `java.util.regex.Pattern`; constants and a field:

```java
    public static final String SESSION_HEADER = "X-Joxette-Preview-Session";
    private static final Pattern SESSION = Pattern.compile("[A-Za-z0-9-]{1,64}");

    private final PreviewSessions sessions;
```

initialise `this.sessions = new PreviewSessions(clock);` in the 9-arg constructor, and replace `preview(String, PreviewRequest)` with:

```java
    public PreviewResponse preview(String topic, PreviewRequest req) throws SQLException {
        return preview(topic, req, null);
    }

    /**
     * {@code session} (the {@value #SESSION_HEADER} header, optional): a newer request of the same session cancels this
     * one's evaluation (409 {@code superseded}) and shares or cancels its sampling.
     */
    public PreviewResponse preview(String topic, PreviewRequest req, String session) throws SQLException {
        if (session != null && !SESSION.matcher(session).matches()) {
            throw ValidationException.field(SESSION_HEADER, "must be 1-64 letters, digits or dashes");
        }
        TopicConfig tc = config.findTopic(topic).orElseThrow(() -> ResourceNotFoundException.topic(topic));
        if (req == null) throw ValidationException.field("body", "is required");
        boolean supplied = req.messages() != null;
        boolean samplingParams = req.from() != null || req.to() != null || req.sample() != null || req.spread() != null;
        if (supplied && (samplingParams || req.sampleId() != null)) {
            throw ValidationException.field("messages", "send either messages or from/to/sample/spread/sampleId, not both");
        }
        if (req.sampleId() != null && samplingParams) {
            throw ValidationException.field("sampleId", "send either sampleId or from/to/sample/spread, not both");
        }
        TopicIndexPlan candidate = candidate(topic, tc, req);
        List<Warning> warnings = warnings(topic, tc, candidate);
        CancelToken evaluation = sessions.beginEvaluation(session);
        Deadline deadline = Deadline.in(SAMPLING_BUDGET);
        PreviewSampler.Sample sample;
        String sampleId = null;
        if (supplied) {
            sample = new PreviewSampler.Sample(supplied(topic, req.messages()), false, null, null, null);
        } else {
            PreviewSampleCache.Entry entry;
            if (req.sampleId() != null) {
                entry = cached(topic, tc, req.sampleId());
            } else {
                String kind = sourceKind(tc);
                SampleSpec spec = spec(req);
                PreviewSampler.Source source = source(topic, tc);
                try {
                    entry = sessions.sample(session, spec.key(kind),
                            token -> cache.put(topic, kind, spec.key(kind), sampleWith(source, spec, deadline, token)));
                } catch (QueryCancelledException e) {
                    throw superseded();
                }
            }
            sample = entry.sample();
            sampleId = entry.id();
        }
        if (evaluation.isCancelled()) throw superseded();
        Evaluated ev = evaluate(candidate, sample.messages(), evaluation);
        return response(candidate, topic, sample, ev, warnings, sampleId, null, List.of(), false);
    }
```

Remove the now-unused `sampleAndCache(...)` (the tests call `preview`); `sampled(...)` stays for callers outside the session path and shares `sampleWith(...)`.

`TopicIndexPreviewController.previewIndex` — take the header:

```java
    public IndexPreviewService.PreviewResponse previewIndex(@PathVariable String topic,
            @RequestHeader(value = IndexPreviewService.SESSION_HEADER, required = false) String session,
            @RequestBody IndexPreviewService.PreviewRequest body) throws SQLException {
        return preview.preview(topic, body, session);
    }
```
(import `org.springframework.web.bind.annotation.RequestHeader`), and append to its `description`: `+ " Header X-Joxette-Preview-Session (optional): a newer request of the same session cancels this one's evaluation (409 reason superseded) and attaches to or cancels its in-flight sampling. sampleId reuses a sample cached on this node (410 ERR_SAMPLE_EXPIRED when gone)."`

Append to `docs/metadata-index.md` under "### Preview sampling":

```markdown
- `X-Joxette-Preview-Session: <id>` (1–64 letters, digits, dashes): a newer preview with the same session cancels the
  evaluation of the older one still running on that node, which answers `409 ERR_CONFLICT` with `reason: "superseded"`.
  A newer request with the same sample spec attaches to an in-flight sampling instead of starting another; one with a
  different spec cancels it.
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest='PreviewSessionsTest,IndexPreviewSessionControllerTest,IndexPreviewServiceTest,IndexPreviewSampleIdTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS.

- [ ] **Step 5: Regenerate the OpenAPI document**

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service verify -Dit.test=SpringDocIT -Dtest=NoSuchTest -Dsurefire.failIfNoSpecifiedTests=false -Dfailsafe.failIfNoSpecifiedTests=false && git diff --stat docs/openapi.json`
Expected: BUILD SUCCESS; the preview operation gains the header parameter.

- [ ] **Step 6: Commit**

```bash
git add joxette-service/src/main/java/com/joxette/index/PreviewSessions.java \
  joxette-service/src/main/java/com/joxette/index/IndexPreviewService.java \
  joxette-service/src/main/java/com/joxette/index/TopicIndexPreviewController.java \
  joxette-service/src/test/java/com/joxette/index/PreviewSessionsTest.java \
  joxette-service/src/test/java/com/joxette/index/IndexPreviewSessionControllerTest.java \
  joxette-service/src/test/java/com/joxette/index/IndexPreviewServiceTest.java \
  docs/metadata-index.md docs/openapi.json
git commit -m "Index preview: supersede per session, shared in-flight sampling

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task P1-10: Preview `compare` — stored entity ids per message

**Files:**
- Create: `joxette-service/src/main/java/com/joxette/index/PreviewCompare.java`
- Modify: `joxette-service/src/main/java/com/joxette/index/PreviewSampleCache.java`
- Modify: `joxette-service/src/main/java/com/joxette/index/IndexPreviewService.java`
- Modify: `docs/metadata-index.md`
- Test: `joxette-service/src/test/java/com/joxette/index/IndexPreviewCompareTest.java`

**Interfaces:**
- Consumes: `PreviewSampler.SampledMessage`, `Pos` (P1-6a); the `executor` field (P1-6b); `PreviewSampleCache.Entry` (P1-8); `Deadline`, `CancelToken`, `QueryCancelledException` (P1-5).
- Produces:
  - `PreviewCompare.OK = "ok"`, `TIMEOUT = "timeout"`, `UNAVAILABLE = "unavailable"`; `record PreviewCompare.Stored(String status, Map<PreviewSampler.Pos, List<String>> ids)`; `static Stored storedIds(StreamQueryExecutor, String type, String topic, List<SampledMessage>, Deadline, CancelToken)`.
  - `PreviewSampleCache.Entry#stored(): Map<String, PreviewCompare.Stored>` (computed at most once per type per sample).
  - Request `compare: true` → response `compare: {status, perType: {<type>: {changed, gained, lost}}}` and per message `stored.entities: {<type>: [ids]}` for compared types. Compare never fails the preview.

- [ ] **Step 1: Write the failing test**

```java
package com.joxette.index;

import com.joxette.config.JoxetteProperties;
import com.joxette.management.ConfigRepository;
import com.joxette.management.EntitySourceConfig.MatcherConfig;
import com.joxette.management.IdSource;
import com.joxette.metrics.JoxetteMetrics;
import com.joxette.replay.EntityIdExtractor;
import com.joxette.replay.MessageRouter;
import com.joxette.support.DuckDBTestSupport;
import com.joxette.timeline.CancelToken;
import com.joxette.timeline.Deadline;
import com.joxette.timeline.StreamQueryExecutor;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.duckdb.DuckDBConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class IndexPreviewCompareTest {

    static final Instant T0 = Instant.parse("2026-12-07T10:00:00Z");

    Connection conn;
    Connection executorBase;
    StreamQueryExecutor executor;
    IndexPreviewService service;

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newConnection();
        JoxetteProperties props = new JoxetteProperties();
        ConfigRepository config = new ConfigRepository(conn, props);
        IndexConfigRepository index = new IndexConfigRepository(conn, props);
        config.upsertTopic("feed", "both", false);
        config.upsertEntityType("fixture", 16);
        config.upsertSource("fixture", "feed", "both", List.of(new MatcherConfig(null, IdSource.VALUE, "$.fixtureId")));
        MessageRouter router = new MessageRouter(config, new EntityIdExtractor(), new JoxetteMetrics(new SimpleMeterRegistry()), index, props);
        executorBase = ((DuckDBConnection) conn).duplicate();
        executor = new StreamQueryExecutor(executorBase, Duration.ofSeconds(5), 2);
        service = new IndexPreviewService(config, index, router, new EntityIdExtractor(), executor, props);
        DuckDBTestSupport.createGeneralCassetteTable(conn, "feed");
        DuckDBTestSupport.createEntityTable(conn, "fixture");
        general(1, "{\"fixtureId\":\"1\"}");   // stored under 1 and X (two copies): unchanged
        entity("1", 1);
        entity("X", 1);
        general(2, "{\"other\":\"z\"}");       // stored 3, draft finds none: lost
        entity("3", 2);
        general(3, "{\"fixtureId\":\"7\"}");   // stored 8, draft 7: changed
        entity("8", 3);
        general(4, "{\"fixtureId\":\"9\"}");   // nothing stored (quarantined or never matched): gained
    }

    @AfterEach
    void tearDown() throws Exception {
        executor.close();
        executorBase.close();
        conn.close();
    }

    void general(long offset, String value) throws Exception {
        DuckDBTestSupport.insertCassetteRow(conn, "feed", 0, offset, T0.plusSeconds(offset), T0, "k",
                value.getBytes(StandardCharsets.UTF_8));
    }

    void entity(String id, long offset) throws Exception {
        DuckDBTestSupport.insertEntityRow(conn, "fixture", id, 0, null, "feed", 0, offset, T0.plusSeconds(offset), T0, "k",
                new byte[0]);
    }

    static IndexPreviewService.PreviewRequest latest(boolean compare) {
        return new IndexPreviewService.PreviewRequest(null, null, null, null, null, 500, "newest", null, compare, null);
    }

    @Test
    void compareCountsChangedGainedAndLost_andListsEveryStoredCopy() throws Exception {
        IndexPreviewService.PreviewResponse r = service.preview("feed", latest(true));

        assertThat(r.compare().status()).isEqualTo("ok");
        assertThat(r.compare().perType()).containsEntry("fixture", new IndexPreviewService.CompareTotals(1, 1, 1));
        Map<Long, IndexPreviewService.MessageResult> byOffset = new java.util.HashMap<>();
        r.messages().forEach(m -> byOffset.put(m.offset(), m));
        assertThat(byOffset.get(1L).stored().entities().get("fixture")).containsExactlyInAnyOrder("1", "X");
        assertThat(byOffset.get(4L).stored().entities().get("fixture")).isEmpty();
    }

    @Test
    void withoutTheFlagNothingIsCompared() throws Exception {
        IndexPreviewService.PreviewResponse r = service.preview("feed", latest(false));
        assertThat(r.compare()).isNull();
        assertThat(r.messages().getFirst().stored().entities()).isNull();
    }

    @Test
    void theComparisonIsComputedOncePerSample() throws Exception {
        IndexPreviewService.PreviewResponse first = service.preview("feed", latest(true));
        try (Statement st = conn.createStatement()) {
            st.execute("DELETE FROM lake.main.entity_fixture");
        }
        IndexPreviewService.PreviewResponse again = service.preview("feed", new IndexPreviewService.PreviewRequest(null, null,
                null, null, null, null, null, first.sampleId(), true, null));
        assertThat(again.compare().perType()).isEqualTo(first.compare().perType());
    }

    @Test
    void aFailingLookupNeverFailsThePreview() throws Exception {
        try (Statement st = conn.createStatement()) {
            st.execute("DROP TABLE lake.main.entity_fixture");
            st.execute("CREATE TABLE lake.main.entity_fixture (broken INTEGER)");   // no entity_id: the lookup errors
        }
        IndexPreviewService.PreviewResponse r = service.preview("feed", latest(true));
        assertThat(r.compare().status()).isEqualTo("unavailable");
        assertThat(r.compare().perType()).doesNotContainKey("fixture");
        assertThat(r.messages()).hasSize(4);
    }

    @Test
    void anExpiredDeadlineIsATimeout() {
        Deadline gone = new Deadline(System.nanoTime() - 1, Duration.ofMillis(1));
        PreviewCompare.Stored s = PreviewCompare.storedIds(executor, "fixture", "feed", List.of(new PreviewSampler.SampledMessage(
                new com.joxette.replay.KafkaMessage("feed", 0, 1, T0.toEpochMilli(), null, null, List.of()), null, null, true)),
                gone, new CancelToken());
        assertThat(s.status()).isEqualTo("timeout");
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest=IndexPreviewCompareTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: compilation FAILS (`PreviewCompare` missing).

- [ ] **Step 3: Implement**

`PreviewCompare.java`:

```java
package com.joxette.index;

import com.joxette.api.error.UpstreamUnavailableException;
import com.joxette.db.DuckLakeManager;
import com.joxette.timeline.CancelToken;
import com.joxette.timeline.Deadline;
import com.joxette.timeline.QueryCancelledException;
import com.joxette.timeline.SqlQuery;
import com.joxette.timeline.StreamQueryExecutor;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Spec 7.8: the entity ids stored for the sample's positions, read from {@code lake.main.entity_<type>} (the rows replay
 * and decode read; never {@code metadata}), bounded by the sample's own timestamp span. No bucket pruning: the stored
 * id is the unknown. A timeout or error never fails the preview: it becomes the status.
 */
final class PreviewCompare {

    static final String OK = "ok";
    static final String TIMEOUT = "timeout";
    static final String UNAVAILABLE = "unavailable";

    /** Ids per position (a list: copies of a message may have been stored with different ids). */
    record Stored(String status, Map<PreviewSampler.Pos, List<String>> ids) {}

    private PreviewCompare() {}

    static Stored storedIds(StreamQueryExecutor executor, String type, String topic, List<PreviewSampler.SampledMessage> messages,
                            Deadline d, CancelToken t) {
        if (messages.isEmpty()) return new Stored(OK, Map.of());
        if (!TopicIndexPlan.ENTITY_TYPE.matcher(type).matches()) return new Stored(UNAVAILABLE, Map.of());
        if (d.expired()) return new Stored(TIMEOUT, Map.of());
        try {
            boolean exists = executor.query(new SqlQuery("SELECT count(*) FROM duckdb_tables() WHERE database_name = "
                    + "CAST(? AS VARCHAR) AND schema_name = 'main' AND table_name = CAST(? AS VARCHAR)",
                    List.of(DuckLakeManager.CATALOG_NAME, "entity_" + type)), rs -> rs.next() && rs.getLong(1) > 0, d, t);
            if (!exists) return new Stored(OK, Map.of());
            List<Object> params = new ArrayList<>();
            StringBuilder sql = new StringBuilder("SELECT e.kafka_partition, e.kafka_offset, e.entity_id FROM ")
                    .append(DuckLakeManager.CATALOG_NAME).append(".main.entity_").append(type).append(" e JOIN (VALUES ");
            Set<PreviewSampler.Pos> positions = new LinkedHashSet<>();
            long minMs = Long.MAX_VALUE;
            long maxMs = Long.MIN_VALUE;
            for (PreviewSampler.SampledMessage m : messages) {
                minMs = Math.min(minMs, m.message().timestampMs());
                maxMs = Math.max(maxMs, m.message().timestampMs());
                if (!positions.add(m.pos())) continue;
                if (positions.size() > 1) sql.append(", ");
                sql.append("(CAST(? AS INTEGER), CAST(? AS BIGINT))");
                params.add(m.pos().partition());
                params.add(m.pos().offset());
            }
            sql.append(") AS k(p, o) ON e.kafka_partition = k.p AND e.kafka_offset = k.o WHERE e.topic = CAST(? AS VARCHAR)")
                    .append(" AND e.kafka_timestamp >= make_timestamptz(CAST(? AS BIGINT))")
                    .append(" AND e.kafka_timestamp <= make_timestamptz(CAST(? AS BIGINT))");
            params.add(topic);
            params.add(minMs * 1000);
            params.add(maxMs * 1000 + 999);
            Map<PreviewSampler.Pos, List<String>> ids = executor.query(new SqlQuery(sql.toString(), params), rs -> {
                Map<PreviewSampler.Pos, Set<String>> out = new HashMap<>();
                while (rs.next()) {
                    out.computeIfAbsent(new PreviewSampler.Pos(rs.getInt(1), rs.getLong(2)), k -> new LinkedHashSet<>())
                            .add(rs.getString(3));
                }
                Map<PreviewSampler.Pos, List<String>> lists = new HashMap<>();
                out.forEach((pos, set) -> lists.put(pos, List.copyOf(set)));
                return lists;
            }, d, t);
            return new Stored(OK, ids);
        } catch (QueryCancelledException e) {
            throw e;
        } catch (UpstreamUnavailableException e) {
            String m = e.getMessage();
            return new Stored(m != null && m.contains("timed out") ? TIMEOUT : UNAVAILABLE, Map.of());
        }
    }
}
```

`PreviewSampleCache.Entry` — add (with `import java.util.Map; import java.util.concurrent.ConcurrentHashMap;`):

```java
        /** Stored entity ids per type for this sample (compare), computed at most once per type. */
        private final Map<String, PreviewCompare.Stored> stored = new ConcurrentHashMap<>();

        Map<String, PreviewCompare.Stored> stored() { return stored; }
```

`IndexPreviewService` — compare uses the `executor` field kept in P1-6b. Replace `preview(String, PreviewRequest, String)`
(the P1-9 version) with this complete method; P1-11 then inserts the suggestions before its `return`:

```java
    public PreviewResponse preview(String topic, PreviewRequest req, String session) throws SQLException {
        if (session != null && !SESSION.matcher(session).matches()) {
            throw ValidationException.field(SESSION_HEADER, "must be 1-64 letters, digits or dashes");
        }
        TopicConfig tc = config.findTopic(topic).orElseThrow(() -> ResourceNotFoundException.topic(topic));
        if (req == null) throw ValidationException.field("body", "is required");
        boolean supplied = req.messages() != null;
        boolean samplingParams = req.from() != null || req.to() != null || req.sample() != null || req.spread() != null;
        if (supplied && (samplingParams || req.sampleId() != null)) {
            throw ValidationException.field("messages", "send either messages or from/to/sample/spread/sampleId, not both");
        }
        if (req.sampleId() != null && samplingParams) {
            throw ValidationException.field("sampleId", "send either sampleId or from/to/sample/spread, not both");
        }
        TopicIndexPlan candidate = candidate(topic, tc, req);
        List<Warning> warnings = warnings(topic, tc, candidate);
        CancelToken evaluation = sessions.beginEvaluation(session);
        Deadline deadline = Deadline.in(SAMPLING_BUDGET);
        PreviewSampler.Sample sample;
        PreviewSampleCache.Entry entry = null;
        String sampleId = null;
        if (supplied) {
            sample = new PreviewSampler.Sample(supplied(topic, req.messages()), false, null, null, null);
        } else {
            if (req.sampleId() != null) {
                entry = cached(topic, tc, req.sampleId());
            } else {
                String kind = sourceKind(tc);
                SampleSpec spec = spec(req);
                PreviewSampler.Source source = source(topic, tc);
                try {
                    entry = sessions.sample(session, spec.key(kind),
                            token -> cache.put(topic, kind, spec.key(kind), sampleWith(source, spec, deadline, token)));
                } catch (QueryCancelledException e) {
                    throw superseded();
                }
            }
            sample = entry.sample();
            sampleId = entry.id();
        }
        if (evaluation.isCancelled()) throw superseded();
        Evaluated ev = evaluate(candidate, sample.messages(), evaluation);
        CompareView compare = null;
        if (Boolean.TRUE.equals(req.compare()) && entry != null) {
            try {
                Compared c = compare(entry, candidate, topic, ev, deadline, evaluation);
                compare = c.view();
                ev = c.evaluated();
            } catch (QueryCancelledException e) {
                throw superseded();
            }
        }
        return response(candidate, topic, sample, ev, warnings, sampleId, compare, List.of(), false);
    }
```

and add:

```java
    private record Compared(CompareView view, Evaluated evaluated) {}

    /**
     * Stored ids per candidate type (cached with the sample, so edits never re-run the lookup) and, per type compared:
     * changed = stored ids and the draft id not among them, gained = none stored and a draft id, lost = stored ids and no
     * draft id. The first non-ok type's status is the overall status; its totals are omitted.
     */
    private Compared compare(PreviewSampleCache.Entry entry, TopicIndexPlan candidate, String topic, Evaluated ev,
                             Deadline deadline, CancelToken token) {
        String status = PreviewCompare.OK;
        Map<String, PreviewCompare.Stored> byType = new TreeMap<>();
        for (String type : candidate.entityTypes()) {
            PreviewCompare.Stored s = entry.stored().get(type);
            if (s == null) {
                s = PreviewCompare.storedIds(executor, type, topic, entry.sample().messages(), deadline, token);
                entry.stored().putIfAbsent(type, s);
            }
            if (!s.status().equals(PreviewCompare.OK)) {
                if (status.equals(PreviewCompare.OK)) status = s.status();
                continue;
            }
            byType.put(type, s);
        }
        Map<String, long[]> totals = new TreeMap<>();
        byType.keySet().forEach(type -> totals.put(type, new long[3]));
        List<MessageResult> withStored = new ArrayList<>(ev.messages().size());
        for (MessageResult mr : ev.messages()) {
            PreviewSampler.Pos pos = new PreviewSampler.Pos(mr.partition(), mr.offset());
            Map<String, List<String>> stored = new TreeMap<>();
            for (Map.Entry<String, PreviewCompare.Stored> e : byType.entrySet()) {
                List<String> ids = e.getValue().ids().getOrDefault(pos, List.of());
                stored.put(e.getKey(), ids);
                String draft = mr.entities().get(e.getKey());
                long[] t = totals.get(e.getKey());
                if (!ids.isEmpty() && draft != null && !ids.contains(draft)) t[0]++;
                if (ids.isEmpty() && draft != null) t[1]++;
                if (!ids.isEmpty() && draft == null) t[2]++;
            }
            String messageType = mr.stored() == null ? null : mr.stored().messageType();
            withStored.add(new MessageResult(mr.partition(), mr.offset(), mr.timestamp(), mr.entities(), mr.matched(),
                    mr.fields(), mr.skipped(), mr.conflicts(), mr.indexFailed(), mr.winners(),
                    new StoredView(messageType, stored), mr.storedIn()));
        }
        Map<String, CompareTotals> perType = new TreeMap<>();
        totals.forEach((type, t) -> perType.put(type, new CompareTotals(t[0], t[1], t[2])));
        return new Compared(new CompareView(status, perType),
                new Evaluated(withStored, ev.matcherHits(), ev.fieldSkips(), ev.timedOut(), ev.parsed(), ev.remainingMillis()));
    }
```

Append to `docs/metadata-index.md`:

```markdown
### Preview compare (stored vs draft)

`compare: true` compares the draft's id per message with what is stored in the entity tables (never `metadata`): one
query per candidate type, `SELECT kafka_partition, kafka_offset, entity_id FROM lake.main.entity_<type>` joined to the
sample's positions, bounded by the sample's own timestamp span. It runs once per sample (cached with the `sampleId`) and
shares the 10 s sampling deadline; a timeout or error never fails the preview: `compare.status` is `timeout` or
`unavailable` and the totals are omitted. Per message `stored.entities: {<type>: [ids]}` (copies may carry different ids);
totals per type: `changed` (stored ids, draft id not among them), `gained` (none stored, a draft id), `lost` (stored ids,
no draft id). Entity tables are sorted by `entity_id` within `(bucket, month)` partitions, so after compaction the time
bound prunes little: on a large compacted table even "Latest 500" can read a month of the type's narrow columns.
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest='IndexPreviewCompareTest,IndexPreviewServiceTest,IndexPreviewSampleIdTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add joxette-service/src/main/java/com/joxette/index/PreviewCompare.java \
  joxette-service/src/main/java/com/joxette/index/PreviewSampleCache.java \
  joxette-service/src/main/java/com/joxette/index/IndexPreviewService.java \
  joxette-service/src/test/java/com/joxette/index/IndexPreviewCompareTest.java docs/metadata-index.md
git commit -m "Index preview: compare draft ids with the stored entity rows, cached per sample

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task P1-11: Preview id suggestions (`suggest: {type}`)

**Files:**
- Create: `joxette-service/src/main/java/com/joxette/index/PreviewSuggester.java`
- Modify: `joxette-service/src/main/java/com/joxette/index/IndexPreviewService.java`
- Modify: `docs/metadata-index.md`
- Test: `joxette-service/src/test/java/com/joxette/index/PreviewSuggesterTest.java`

**Interfaces:**
- Consumes: `IndexPreviewService.Suggestion`, `Agreement`, `Evaluated#parsed()`, `Evaluated#remainingMillis()` (P1-6b); `StreamLimits.SEGMENT`.
- Produces:
  - `PreviewSuggester.NO_TYPE = "(no type)"`; `record PreviewSuggester.Item(KafkaMessage message, ParsedValue parsed, String group, String draftId, Integer draftOrdinal)`; `record PreviewSuggester.Key(String source, String expression)`; `record PreviewSuggester.Value(String text, boolean idLike)`.
  - `static Map<Key, Value> candidates(KafkaMessage, ParsedValue)`; `static List<IndexPreviewService.Suggestion> ids(String type, List<Item> items, Set<Key> exclude)`; `static boolean nameHint(Key, String type)`.
  - Request `suggest: {type}` → response `suggestions[]` (≤ 3 per group, ≤ 10), `suggestionsTruncated: true` when less than 1 s of the evaluation budget is left.

- [ ] **Step 1: Write the failing test**

```java
package com.joxette.index;

import com.joxette.replay.KafkaMessage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.function.IntFunction;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

class PreviewSuggesterTest {

    static PreviewSuggester.Item item(String value, String group, String draftId) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        return new PreviewSuggester.Item(new KafkaMessage("feed", 0, 0, 0, null, bytes, List.of()), new ParsedValue(bytes),
                group, draftId, draftId == null ? null : 0);
    }

    static List<PreviewSuggester.Item> uncovered(int n, IntFunction<String> value) {
        List<PreviewSuggester.Item> out = new ArrayList<>();
        for (int i = 0; i < n; i++) out.add(item(value.apply(i), "coverage", null));
        return out;
    }

    static List<String> expressions(List<IndexPreviewService.Suggestion> s) {
        return s.stream().map(IndexPreviewService.Suggestion::expression).toList();
    }

    static Stream<Arguments> keepOrDrop() {
        return Stream.of(
                Arguments.of("string ids", (IntFunction<String>) i -> "{\"c\":{\"fixtureId\":\"f" + i + "\"}}", "$.c.fixtureId", true),
                Arguments.of("integer ids", (IntFunction<String>) i -> "{\"fixtureId\":" + (100 + i) + "}", "$.fixtureId", true),
                Arguments.of("present in 80 %", (IntFunction<String>) i -> i < 8 ? "{\"fixtureId\":\"f" + i + "\"}" : "{}", "$.fixtureId", false),
                Arguments.of("booleans", (IntFunction<String>) i -> "{\"live\":" + (i % 2 == 0) + "}", "$.live", false),
                Arguments.of("floats", (IntFunction<String>) i -> "{\"price\":" + i + ".5}", "$.price", false),
                Arguments.of("one value in a group of 10", (IntFunction<String>) i -> "{\"sport\":\"1\"}", "$.sport", false),
                Arguments.of("timestamps", (IntFunction<String>) i -> "{\"at\":\"2026-12-07T10:00:0" + i + "Z\"}", "$.at", false),
                Arguments.of("arrays by their first element", (IntFunction<String>) i -> "{\"ids\":[\"a" + i + "\",\"b\"]}", "$.ids[0]", true),
                Arguments.of("deeper than 6 steps", (IntFunction<String>) i -> "{\"a\":{\"b\":{\"c\":{\"d\":{\"e\":{\"f\":{\"g\":\"x" + i + "\"}}}}}}}",
                        "$.a.b.c.d.e.f.g", false),
                Arguments.of("a key outside the segment pattern", (IntFunction<String>) i -> "{\"order id\":\"o" + i + "\"}", "$.order id", false));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("keepOrDrop")
    void candidatesAreKeptOnlyWhenIdLike(String name, IntFunction<String> value, String expression, boolean kept) {
        List<IndexPreviewService.Suggestion> s = PreviewSuggester.ids("fixture", uncovered(10, value), Set.of());
        assertThat(expressions(s).contains(expression)).as(name).isEqualTo(kept);
    }

    @Test
    void aSmallGroupNeedsNoSecondDistinctValue() {
        List<IndexPreviewService.Suggestion> s = PreviewSuggester.ids("fixture", uncovered(4, i -> "{\"sport\":\"1\"}"), Set.of());
        assertThat(expressions(s)).contains("$.sport");
    }

    @Test
    void whatTheDraftAlreadyHasIsNotSuggested() {
        List<IndexPreviewService.Suggestion> s = PreviewSuggester.ids("fixture",
                uncovered(10, i -> "{\"fixtureId\":\"f" + i + "\"}"), Set.of(new PreviewSuggester.Key("value", "$.fixtureId")));
        assertThat(expressions(s)).doesNotContain("$.fixtureId");
    }

    @Test
    void agreementWithTheDraftRanksFirst_andIsReportedAt95Percent() {
        List<PreviewSuggester.Item> items = new ArrayList<>();
        for (int i = 0; i < 20; i++) items.add(item("{\"fixtureId\":\"f" + i + "\",\"ref\":\"f" + i + "\",\"other\":\"o" + i + "\"}", "marketSet", "f" + i));
        for (int i = 0; i < 10; i++) items.add(item("{\"ref\":\"r" + i + "\",\"other\":\"o" + i + "\"}", "coverage", null));

        List<IndexPreviewService.Suggestion> s = PreviewSuggester.ids("fixture", items, Set.of(new PreviewSuggester.Key("value", "$.fixtureId")));

        assertThat(s.getFirst().expression()).isEqualTo("$.ref");
        assertThat(s.getFirst().agreesWith()).isEqualTo(new IndexPreviewService.Agreement(0, 20, 20));
        assertThat(s.getFirst().group()).isEqualTo("coverage");
        assertThat(s.getFirst().groupSize()).isEqualTo(10);
        assertThat(s.getFirst().present()).isEqualTo(10);
        assertThat(s.getFirst().distinct()).isEqualTo(10);
        assertThat(s.get(1).agreesWith()).isNull();
    }

    @Test
    void atMostThreePerGroupAndTenInTotal() {
        List<PreviewSuggester.Item> items = new ArrayList<>();
        for (int g = 0; g < 5; g++) {
            for (int i = 0; i < 3; i++) {
                items.add(item("{\"a\":\"a" + i + "\",\"b\":\"b" + i + "\",\"c\":\"c" + i + "\",\"d\":\"d" + i + "\"}", "g" + g, null));
            }
        }
        List<IndexPreviewService.Suggestion> s = PreviewSuggester.ids("fixture", items, Set.of());
        assertThat(s).hasSize(10);
        assertThat(s.stream().filter(x -> x.group().equals("g0")).count()).isEqualTo(3);
    }

    @Test
    void headersAndTheKeyAreCandidates() {
        List<PreviewSuggester.Item> items = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            KafkaMessage m = new KafkaMessage("feed", 0, i, 0, "key-" + i, null,
                    List.of(new KafkaMessage.Header("x-fixture-id", ("h" + i).getBytes(StandardCharsets.UTF_8)),
                            new KafkaMessage.Header("bad key!", "x".getBytes(StandardCharsets.UTF_8))));
            items.add(new PreviewSuggester.Item(m, new ParsedValue(null), PreviewSuggester.NO_TYPE, null, null));
        }
        List<IndexPreviewService.Suggestion> s = PreviewSuggester.ids("fixture", items, Set.of());
        assertThat(s).extracting(IndexPreviewService.Suggestion::source).containsExactlyInAnyOrder("header", "key");
        assertThat(s.stream().filter(x -> x.source().equals("header")).findFirst().orElseThrow().nameHint()).isTrue();
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest=PreviewSuggesterTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: compilation FAILS.

- [ ] **Step 3: Implement**

`PreviewSuggester.java`:

```java
package com.joxette.index;

import com.joxette.replay.KafkaMessage;
import com.joxette.timeline.StreamLimits;
import tools.jackson.databind.JsonNode;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Spec 6.2 suggestions, computed on the sample the server parsed. Candidates: scalar leaves of the value at depth ≤ 6
 * whose keys match {@link StreamLimits#SEGMENT} (arrays by their first element), header keys matching
 * {@code [A-Za-z0-9._-]{1,128}}, and the key.
 */
final class PreviewSuggester {

    static final String NO_TYPE = "(no type)";
    static final int MAX_DEPTH = 6;
    static final int PER_GROUP = 3;
    static final int TOTAL = 10;
    static final double AGREEMENT = 0.95;
    static final Pattern HEADER_KEY = Pattern.compile("[A-Za-z0-9._-]{1,128}");
    static final Pattern ISO = Pattern.compile("\\d{4}-\\d{2}-\\d{2}T\\d{2}:\\d{2}(:\\d{2}(\\.\\d+)?)?(Z|[+-]\\d{2}:?\\d{2})?");

    /** One evaluated message: its stored-type group and the draft's id (null: uncovered) and deciding position. */
    record Item(KafkaMessage message, ParsedValue parsed, String group, String draftId, Integer draftOrdinal) {}

    /** {@code expression} is null for the key. */
    record Key(String source, String expression) {}

    record Value(String text, boolean idLike) {}

    private static final class Stats {
        int present;
        boolean idLike = true;
        boolean allIso = true;
        final Set<String> distinct = new HashSet<>();

        void add(Value v) {
            present++;
            idLike &= v.idLike();
            allIso &= ISO.matcher(v.text()).matches();
            if (distinct.size() < 10_000) distinct.add(v.text());
        }
    }

    private record Ranked(IndexPreviewService.Suggestion suggestion, double share) {}

    private PreviewSuggester() {}

    /** Every candidate of one message with its value (non-null, non-blank). */
    static Map<Key, Value> candidates(KafkaMessage m, ParsedValue parsed) {
        Map<Key, Value> out = new LinkedHashMap<>();
        if (m.key() != null && !m.key().isBlank()) out.put(new Key("key", null), idValue(m.key()));
        for (KafkaMessage.Header h : m.headers()) {
            if (h.key() == null || !HEADER_KEY.matcher(h.key()).matches()) continue;
            String v = h.value() == null ? "" : new String(h.value(), StandardCharsets.UTF_8);
            if (!v.isBlank()) out.putIfAbsent(new Key("header", h.key()), idValue(v));
        }
        JsonNode root = parsed.tree();
        if (root != null) walk(root, "$", 0, out);
        return out;
    }

    private static Value idValue(String text) {
        return new Value(text, !text.isEmpty() && text.length() <= 128);
    }

    private static void walk(JsonNode node, String path, int depth, Map<Key, Value> out) {
        if (node.isObject()) {
            if (depth >= MAX_DEPTH) return;
            for (Map.Entry<String, JsonNode> e : node.properties()) {
                if (StreamLimits.SEGMENT.matcher(e.getKey()).matches()) walk(e.getValue(), path + "." + e.getKey(), depth + 1, out);
            }
        } else if (node.isArray()) {
            if (depth >= MAX_DEPTH || node.isEmpty()) return;
            walk(node.get(0), path + "[0]", depth + 1, out);
        } else if (depth > 0 && !node.isNull()) {
            String text = node.asString();
            if (text == null || text.isBlank()) return;
            boolean idLike = (node.isString() || node.isIntegralNumber()) && text.length() <= 128;
            out.put(new Key("value", path), new Value(text, idLike));
        }
    }

    /** Id suggestions for {@code type} from the uncovered messages, ranked by agreement, name hint and presence. */
    static List<IndexPreviewService.Suggestion> ids(String type, List<Item> items, Set<Key> exclude) {
        List<Map<Key, Value>> values = new ArrayList<>(items.size());
        for (Item it : items) values.add(candidates(it.message(), it.parsed()));
        Map<Key, int[]> agree = new HashMap<>();                 // [agreeing, compared] over covered messages
        Map<Key, Map<Integer, Integer>> agreeingOrdinals = new HashMap<>();
        Map<String, List<Integer>> groups = new LinkedHashMap<>();
        for (int i = 0; i < items.size(); i++) {
            Item it = items.get(i);
            if (it.draftId() == null) {
                groups.computeIfAbsent(it.group() == null ? NO_TYPE : it.group(), g -> new ArrayList<>()).add(i);
                continue;
            }
            for (Map.Entry<Key, Value> e : values.get(i).entrySet()) {
                int[] a = agree.computeIfAbsent(e.getKey(), k -> new int[2]);
                a[1]++;
                if (e.getValue().text().equals(it.draftId())) {
                    a[0]++;
                    agreeingOrdinals.computeIfAbsent(e.getKey(), k -> new HashMap<>())
                            .merge(it.draftOrdinal() == null ? 0 : it.draftOrdinal(), 1, Integer::sum);
                }
            }
        }
        List<Map.Entry<String, List<Integer>>> ordered = new ArrayList<>(groups.entrySet());
        ordered.sort(Comparator.<Map.Entry<String, List<Integer>>>comparingInt(e -> -e.getValue().size())
                .thenComparing(Map.Entry::getKey));
        List<IndexPreviewService.Suggestion> out = new ArrayList<>();
        for (Map.Entry<String, List<Integer>> group : ordered) {
            int size = group.getValue().size();
            Map<Key, Stats> stats = new LinkedHashMap<>();
            for (int i : group.getValue()) {
                for (Map.Entry<Key, Value> e : values.get(i).entrySet()) stats.computeIfAbsent(e.getKey(), k -> new Stats()).add(e.getValue());
            }
            List<Ranked> ranked = new ArrayList<>();
            for (Map.Entry<Key, Stats> e : stats.entrySet()) {
                Key key = e.getKey();
                Stats s = e.getValue();
                if (exclude.contains(key)) continue;
                if (s.present * 10L < size * 9L) continue;              // present in < 90 % of the group
                if (!s.idLike || s.allIso) continue;
                if (size >= 5 && s.distinct.size() < 2) continue;
                int[] a = agree.getOrDefault(key, new int[2]);
                double share = a[1] == 0 ? 0 : (double) a[0] / a[1];
                IndexPreviewService.Agreement agreement = a[1] > 0 && share >= AGREEMENT
                        ? new IndexPreviewService.Agreement(mostCommon(agreeingOrdinals.get(key)), a[0], a[1]) : null;
                ranked.add(new Ranked(new IndexPreviewService.Suggestion(key.source(), key.expression(), group.getKey(), size,
                        s.present, s.distinct.size(), agreement, nameHint(key, type)), share));
            }
            ranked.sort(Comparator.comparingDouble((Ranked r) -> -r.share())
                    .thenComparing(r -> !r.suggestion().nameHint())
                    .thenComparingInt(r -> -r.suggestion().present())
                    .thenComparing(r -> r.suggestion().expression() == null ? "" : r.suggestion().expression()));
            for (int i = 0; i < Math.min(PER_GROUP, ranked.size()); i++) {
                if (out.size() == TOTAL) return out;
                out.add(ranked.get(i).suggestion());
            }
        }
        return out;
    }

    private static int mostCommon(Map<Integer, Integer> counts) {
        if (counts == null || counts.isEmpty()) return 0;
        return counts.entrySet().stream().max(Map.Entry.<Integer, Integer>comparingByValue()
                .thenComparing(Map.Entry.comparingByKey(Comparator.reverseOrder()))).orElseThrow().getKey();
    }

    /** The last segment is {@code id}, ends in {@code Id}/{@code _id}, or contains the entity type's name (case-insensitive). */
    static boolean nameHint(Key key, String type) {
        String segment = switch (key.source()) {
            case "key" -> "key";
            case "header" -> key.expression();
            default -> lastSegment(key.expression());
        };
        String lower = segment.toLowerCase(Locale.ROOT);
        return lower.equals("id") || segment.endsWith("Id") || lower.endsWith("_id")
                || lower.contains(type.toLowerCase(Locale.ROOT));
    }

    static String lastSegment(String path) {
        String p = path;
        while (p.endsWith("]")) p = p.substring(0, p.lastIndexOf('['));
        int dot = p.lastIndexOf('.');
        return dot < 0 ? p : p.substring(dot + 1);
    }
}
```

`IndexPreviewService` — replace the final `return response(...)` of `preview(topic, req, session)` with:

```java
        List<Suggestion> suggestions = List.of();
        boolean suggestionsTruncated = false;
        if (req.suggest() != null && req.suggest().type() != null) {
            String type = req.suggest().type();
            if (!TopicIndexPlan.ENTITY_TYPE.matcher(type).matches()) {
                throw ValidationException.field("suggest.type", "must match " + TopicIndexPlan.ENTITY_TYPE.pattern());
            }
            if (ev.remainingMillis() < 1000) {
                suggestionsTruncated = true;
            } else {
                suggestions = PreviewSuggester.ids(type, suggestItems(type, sample, ev), draftKeys(candidate, type));
            }
        }
        return response(candidate, topic, sample, ev, warnings, sampleId, compare, suggestions, suggestionsTruncated);
```

and add:

```java
    private static List<PreviewSuggester.Item> suggestItems(String type, PreviewSampler.Sample sample, Evaluated ev) {
        List<PreviewSuggester.Item> items = new ArrayList<>(ev.messages().size());
        for (int i = 0; i < ev.messages().size(); i++) {
            PreviewSampler.SampledMessage s = sample.messages().get(i);
            MessageResult mr = ev.messages().get(i);
            String group = s.storedMessageType() == null ? PreviewSuggester.NO_TYPE : s.storedMessageType();
            items.add(new PreviewSuggester.Item(s.message(), ev.parsed().get(i), group, mr.entities().get(type),
                    mr.winners().get(type)));
        }
        return items;
    }

    private static Set<PreviewSuggester.Key> draftKeys(TopicIndexPlan candidate, String type) {
        Set<PreviewSuggester.Key> keys = new HashSet<>();
        for (TopicIndexPlan.EntityRule rule : candidate.entities()) {
            if (!rule.entityType().equals(type)) continue;
            for (EntitySourceConfig.MatcherConfig m : rule.matchers()) {
                keys.add(new PreviewSuggester.Key(m.idSource().getValue(),
                        m.idSource() == IdSource.KEY || m.idExpression() == null ? null : m.idExpression().trim()));
            }
        }
        return keys;
    }
```

Append to `docs/metadata-index.md`:

```markdown
### Preview suggestions

`suggest: {type}` adds `suggestions[]`: fields of messages the draft gives no `<type>` id, grouped by stored
`message_type` ("(no type)" for none). Kept when present (non-blank) in ≥ 90 % of the group, every value a string or
integer of 1–128 characters, ≥ 2 distinct values in groups of ≥ 5, not all ISO-8601 timestamps, and not already in the
draft; ranked by agreement with the draft's ids on covered messages (`agreesWith` at ≥ 95 %), then a name hint (`id`,
`…Id`, `…_id`, or the type's name), then presence; at most 3 per group and 10 in total. Skipped with
`suggestionsTruncated: true` when less than 1 s of the 10 s evaluation budget is left.
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest='PreviewSuggesterTest,IndexPreviewServiceTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add joxette-service/src/main/java/com/joxette/index/PreviewSuggester.java \
  joxette-service/src/main/java/com/joxette/index/IndexPreviewService.java \
  joxette-service/src/test/java/com/joxette/index/PreviewSuggesterTest.java docs/metadata-index.md
git commit -m "Index preview: id suggestions for uncovered messages

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task P1-12: Indexed validation error fields

**Files:**
- Modify: `joxette-service/src/main/java/com/joxette/management/ConfigRepository.java`
- Modify: `joxette-service/src/main/java/com/joxette/index/IndexValidation.java`
- Modify: `joxette-service/src/main/java/com/joxette/index/IndexPreviewService.java`
- Modify: `joxette-service/src/test/java/com/joxette/index/IndexPreviewServiceTest.java`, `joxette-service/src/test/java/com/joxette/index/TopicIndexControllerTest.java` (expectations)
- Modify: `docs/metadata-index.md`
- Test: `joxette-service/src/test/java/com/joxette/index/IndexedErrorFieldsTest.java`

**Interfaces:**
- Consumes: `ValidationException.at` (P1-1).
- Produces:
  - `ConfigRepository.validateEntry(MatcherConfig)` becomes `public static`; new `public static int ConfigRepository.duplicateOf(List<MatcherConfig>)` (index of the later of the first exact duplicate pair, or -1).
  - Error `field` names (messages unchanged): `entities.<type>[<i>].idSource|idExpression|id` (a duplicate of a key-source matcher: `entities.<type>[<i>]`), `entities.<type>` (count); from `IndexValidation`, `fields[<i>].name|expression` (both the preview and `PUT …/index/fields`). A missing or unknown `source`/`type` is rejected earlier by `TopicIndexController.toField` and keeps the field `source`/`type`.

- [ ] **Step 1: Write the failing test**

```java
package com.joxette.index;

import com.joxette.api.error.ValidationException;
import com.joxette.config.JoxetteProperties;
import com.joxette.management.ConfigRepository;
import com.joxette.management.EntitySourceConfig.MatcherConfig;
import com.joxette.management.IdSource;
import com.joxette.metrics.JoxetteMetrics;
import com.joxette.replay.EntityIdExtractor;
import com.joxette.replay.MessageRouter;
import com.joxette.support.DuckDBTestSupport;
import com.joxette.timeline.StreamQueryExecutor;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.duckdb.DuckDBConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.sql.Connection;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IndexedErrorFieldsTest {

    Connection conn;
    Connection executorBase;
    StreamQueryExecutor executor;
    IndexPreviewService service;

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newConnection();
        JoxetteProperties props = new JoxetteProperties();
        ConfigRepository config = new ConfigRepository(conn, props);
        IndexConfigRepository index = new IndexConfigRepository(conn, props);
        config.upsertTopic("feed", "both", false);
        config.upsertEntityType("fixture", 16);
        config.upsertSource("fixture", "feed", "both", List.of(new MatcherConfig(null, IdSource.VALUE, "$.fixtureId")));
        MessageRouter router = new MessageRouter(config, new EntityIdExtractor(), new JoxetteMetrics(new SimpleMeterRegistry()), index, props);
        executorBase = ((DuckDBConnection) conn).duplicate();
        executor = new StreamQueryExecutor(executorBase, Duration.ofSeconds(5), 2);
        service = new IndexPreviewService(config, index, router, new EntityIdExtractor(), executor, props);
    }

    @AfterEach
    void tearDown() throws Exception {
        executor.close();
        executorBase.close();
        conn.close();
    }

    static final List<IndexPreviewService.PreviewMessage> ONE = List.of(new IndexPreviewService.PreviewMessage(null, "{}", null));

    static IndexPreviewService.PreviewRequest matchers(IndexPreviewService.PreviewMatcher... m) {
        return new IndexPreviewService.PreviewRequest(null, Map.of("fixture", List.of(m)), ONE, null, null, null);
    }

    static IndexPreviewService.PreviewRequest fields(TopicIndexController.FieldRequest... f) {
        return new IndexPreviewService.PreviewRequest(List.of(f), null, ONE, null, null, null);
    }

    static Stream<Arguments> cases() {
        var ok = new IndexPreviewService.PreviewMatcher(null, "value", "$.a");
        var okField = new TopicIndexController.FieldRequest("a", "value", "$.a", "string", null);
        return Stream.of(
                Arguments.of(matchers(ok, new IndexPreviewService.PreviewMatcher(null, "value", null)), "entities.fixture[1].idExpression"),
                Arguments.of(matchers(new IndexPreviewService.PreviewMatcher(null, "body", "$.a")), "entities.fixture[0].idSource"),
                Arguments.of(matchers(ok, new IndexPreviewService.PreviewMatcher(null, "value", " $.a ")), "entities.fixture[1].idExpression"),
                Arguments.of(matchers(ok, new IndexPreviewService.PreviewMatcher(987654, null, "value", "$.b")), "entities.fixture[1].id"),
                Arguments.of(fields(okField, new TopicIndexController.FieldRequest("b", "value", "$..b", "string", null)), "fields[1].expression"),
                Arguments.of(fields(new TopicIndexController.FieldRequest("Bad", "value", "$.a", "string", null)), "fields[0].name"),
                Arguments.of(fields(okField, new TopicIndexController.FieldRequest("A", "value", "$.b", "string", null)), "fields[1].name"),
                Arguments.of(matchers(new IndexPreviewService.PreviewMatcher(null, "key", null),
                        new IndexPreviewService.PreviewMatcher(null, "key", null)), "entities.fixture[1]"),
                Arguments.of(fields(new TopicIndexController.FieldRequest("t", "value", "$.a", null, null)), "type"));
    }

    @ParameterizedTest(name = "{1}")
    @MethodSource("cases")
    void errorsNameTheListPosition(IndexPreviewService.PreviewRequest request, String field) {
        assertThatThrownBy(() -> service.preview("feed", request))
                .isInstanceOfSatisfying(ValidationException.class,
                        e -> assertThat(e.errors().getFirst().get("field")).isEqualTo(field));
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest=IndexedErrorFieldsTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: FAIL (fields are `idExpression`, `matchers`, `entities`, `name`, …).

- [ ] **Step 3: Implement**

`ConfigRepository.java` — change `static void validateEntry(` to `public static void validateEntry(` and add:

```java
    /** Index of the later entry of the first exact (source, expression) duplicate pair, or -1. */
    public static int duplicateOf(List<EntitySourceConfig.MatcherConfig> matchers) {
        Set<String> seen = new HashSet<>();
        for (int i = 0; i < matchers.size(); i++) {
            if (matchers.get(i) == null || matchers.get(i).idSource() == null) continue;
            if (!seen.add(identity(matchers.get(i)))) return i;
        }
        return -1;
    }
```

`IndexValidation.validate` — replace the `for (IndexedFieldConfig f : fields) { … }` loop header and body wrapper with an indexed loop:

```java
        Map<String, String> names = new HashMap<>();
        for (int i = 0; i < fields.size(); i++) {
            IndexedFieldConfig f = fields.get(i);
            if (f == null) throw ValidationException.field("fields", "must not contain null entries");
            try {
                validateOne(f, names);
            } catch (ValidationException e) {
                throw ValidationException.at("fields[" + i + "]." + e.errors().getFirst().get("field"), e);
            }
        }
```

and move the previous loop body (from the `f.name()` pattern check down to the end of the `switch`) into:

```java
    private static void validateOne(IndexedFieldConfig f, Map<String, String> names) {
        if (f.name() == null || !TopicIndexPlan.FIELD_NAME.matcher(f.name()).matches()) {
            throw ValidationException.field("name", "must match " + TopicIndexPlan.FIELD_NAME.pattern() + " (got '" + f.name() + "')");
        }
        // the stored metadata is a from_json object: DuckDB compares its keys case-insensitively (TopicIndexPlan.build)
        String clash = names.putIfAbsent(f.name().toLowerCase(Locale.ROOT), f.name());
        if (clash != null) {
            throw ValidationException.field("name", clash.equals(f.name()) ? "duplicate field name '" + f.name() + "'"
                    : "field names '" + clash + "' and '" + f.name() + "' collide (names are compared case-insensitively)");
        }
        if (f.source() == null) throw ValidationException.field("source", "is required (value, header or key)");
        if (f.type() == null) throw ValidationException.field("type", "is required");
        String expression = f.expression();
        switch (f.source()) {
            case VALUE -> {
                if (expression == null || !StreamLimits.JSON_PATH.matcher(expression).matches()
                        || EventValues.steps(expression).size() > MAX_PATH_DEPTH) {
                    throw ValidationException.field("expression", "must be a $.a.b[0] path with at most " + MAX_PATH_DEPTH
                            + " steps; filters, wildcards and .. are not supported (got '" + expression + "')");
                }
            }
            case HEADER -> {
                if (expression == null || !StreamLimits.HEADER_KEY.matcher(expression).matches()) {
                    throw ValidationException.field("expression", "must be a header key matching "
                            + StreamLimits.HEADER_KEY.pattern() + " (got '" + expression + "')");
                }
            }
            case KEY -> {
                if (expression != null && !expression.isEmpty()) {
                    throw ValidationException.field("expression", "must be empty for source key");
                }
            }
        }
    }
```

`IndexPreviewService.candidate` — replace the block from `List<EntitySourceConfig.MatcherConfig> matchers = list.stream()` to `checkIds(type, topic, matchers);` with:

```java
                List<EntitySourceConfig.MatcherConfig> matchers = new ArrayList<>(list.size());
                for (int i = 0; i < list.size(); i++) {
                    PreviewMatcher p = list.get(i);
                    try {
                        matchers.add(new EntitySourceConfig.MatcherConfig(p.id(), null, p.messageType(), source(p.idSource()),
                                p.idExpression()));
                    } catch (ValidationException e) {
                        throw ValidationException.at("entities." + type + "[" + i + "].idSource", e);
                    }
                }
                validateIndexed(type, matchers);
                checkIds(type, topic, matchers);
```

replace `checkIds` with the indexed version:

```java
    /** A candidate's ids must be the (type, topic) pair's own existing matchers, each listed once. */
    private void checkIds(String type, String topic, List<EntitySourceConfig.MatcherConfig> matchers) throws SQLException {
        if (matchers.stream().allMatch(m -> m.id() == null)) return;
        Set<Integer> own = new HashSet<>();
        for (EntitySourceConfig.MatcherConfig m : config.listMatchers(type, topic)) own.add(m.id());
        Set<Integer> listed = new HashSet<>();
        for (int i = 0; i < matchers.size(); i++) {
            EntitySourceConfig.MatcherConfig m = matchers.get(i);
            if (m.id() == null) continue;
            String field = "entities." + type + "[" + i + "].id";
            if (!own.contains(m.id())) {
                throw ValidationException.field(field, "matcher id " + m.id() + " does not belong to " + type + "/" + topic);
            }
            if (!listed.add(m.id())) {
                throw ValidationException.field(field, "matcher id " + m.id() + " is listed more than once");
            }
        }
    }
```

and add:

```java
    /** {@link ConfigRepository#validateMatchers} with the error's {@code field} naming the list position (spec 5.4). */
    private static void validateIndexed(String type, List<EntitySourceConfig.MatcherConfig> matchers) {
        String at = "entities." + type;
        try {
            if (matchers.size() > ConfigRepository.MAX_MATCHERS_PER_SOURCE) ConfigRepository.validateMatchers(matchers);
        } catch (ValidationException e) {
            throw ValidationException.at(at, e);
        }
        for (int i = 0; i < matchers.size(); i++) {
            try {
                ConfigRepository.validateEntry(matchers.get(i));
            } catch (ValidationException e) {
                throw ValidationException.at(at + "[" + i + "]." + e.errors().getFirst().get("field"), e);
            }
        }
        int duplicate = ConfigRepository.duplicateOf(matchers);
        if (duplicate >= 0) {
            try {
                ConfigRepository.validateMatchers(matchers);
            } catch (ValidationException e) {
                boolean key = matchers.get(duplicate).idSource() == IdSource.KEY;   // no expression to point at
                throw ValidationException.at(at + "[" + duplicate + "]" + (key ? "" : ".idExpression"), e);
            }
        }
    }
```

Append to `docs/metadata-index.md`:

```markdown
### Error fields name the list position

Validation errors of the preview and of `PUT …/index/fields` name the entry: `errors[0].field` is
`entities.<type>[<i>].idExpression` / `.idSource` / `.id` (a duplicate key-source matcher: `entities.<type>[<i>]`), or
`fields[<i>].name` / `.expression` (`i` = list index); the `message` text is unchanged. A missing or unknown `source`/`type`
of a field is rejected while parsing and keeps `source`/`type`. An error naming no index (`fields`,
`entities.<type>`) concerns the whole list.
```

- [ ] **Step 4: Update the existing expectations that now name the position**

`IndexPreviewServiceTest.controller_bindsTheJsonBody_andRendersValidationAs400ProblemDetail` (the field named `Bad`):
change `.andExpect(jsonPath("$.errors[0].field").value("name"))` to `.andExpect(jsonPath("$.errors[0].field").value("fields[0].name"))`.

`TopicIndexControllerTest.planRejections_are400WithPerFieldErrors_andWriteNothing`: replace its `@CsvSource` rows with

```java
            "case-insensitive collision | [{\"name\":\"sportId\",\"source\":\"value\",\"expression\":\"$.a\",\"type\":\"long\"},{\"name\":\"sportid\",\"source\":\"value\",\"expression\":\"$.b\",\"type\":\"long\"}] | fields[1].name",
            "exact duplicate            | [{\"name\":\"a\",\"source\":\"value\",\"expression\":\"$.a\",\"type\":\"long\"},{\"name\":\"a\",\"source\":\"value\",\"expression\":\"$.b\",\"type\":\"long\"}] | fields[1].name",
            "name too long              | [{\"name\":\"a234567890123456789012345678901234567890123456789012345678901234\",\"source\":\"value\",\"expression\":\"$.a\",\"type\":\"long\"}] | fields[0].name",
            "missing name               | [{\"source\":\"value\",\"expression\":\"$.a\",\"type\":\"long\"}] | fields[0].name",
            "missing type               | [{\"name\":\"a\",\"source\":\"value\",\"expression\":\"$.a\"}] | type",
            "null element               | [null] | fields"})
```

(`missing type` is rejected by `toField` before `IndexValidation`, so it keeps `type`; the `detail` text of every case is
unchanged.)

- [ ] **Step 5: Run tests to verify they pass**

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest='IndexedErrorFieldsTest,IndexPreviewServiceTest,TopicIndexControllerTest,ConfigRepositoryMatchersTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS.

- [ ] **Step 6: Commit**

```bash
git add joxette-service/src/main/java/com/joxette/management/ConfigRepository.java \
  joxette-service/src/main/java/com/joxette/index/IndexValidation.java \
  joxette-service/src/main/java/com/joxette/index/IndexPreviewService.java \
  joxette-service/src/test/java/com/joxette/index/IndexedErrorFieldsTest.java \
  joxette-service/src/test/java/com/joxette/index/IndexPreviewServiceTest.java \
  joxette-service/src/test/java/com/joxette/index/TopicIndexControllerTest.java docs/metadata-index.md
git commit -m "Validation errors name the list position of the failing matcher or field

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task P1-13: Erasure ledger — tables, keys and repository

**Files:**
- Modify: `joxette-service/src/main/java/com/joxette/db/SchemaManager.java`
- Modify: `joxette-service/src/test/java/com/joxette/support/DuckDBTestSupport.java`
- Modify: `joxette-service/src/main/resources/db/init.sql`, `joxette-service/src/main/resources/db/jooq-codegen-schema.sql`
- Modify: `joxette-service/src/main/java/com/joxette/config/JoxetteProperties.java`
- Create: `joxette-service/src/main/java/com/joxette/erasure/ErasureLedgerKeys.java`
- Create: `joxette-service/src/main/java/com/joxette/erasure/ErasureLedger.java`
- Create: `joxette-service/src/main/java/com/joxette/erasure/NodeCapabilities.java`
- Test: `joxette-service/src/test/java/com/joxette/erasure/ErasureLedgerKeysTest.java`
- Test: `joxette-service/src/test/java/com/joxette/erasure/ErasureLedgerTest.java`

**Interfaces:**
- Consumes: `InstanceRegistry.localInstanceId()` (existing).
- Produces:
  - `SchemaManager.ERASURE_LEDGER_DDL: List<String>` (tables `entity_erasures`, `entity_erasure_ledger_info`, `node_capabilities`, `entity_truncations`, `known_entities_rebuilds`).
  - `JoxetteProperties.Security#getErasureLedgerKey(): String` (default `""`), `#getErasureLedgerPreviousKeys(): List<String>`.
  - `ErasureLedgerKeys.from(JoxetteProperties.Security)`; `record ErasureLedgerKeys.Key(String id, byte[] secret)`; `Key current()`, `List<Key> all()` (current, previous…, `derived`), `boolean configured()`, `Set<String> keyIds()`, `byte[] digest(Key, String entityType, String entityId)`; `DERIVED_KEY_ID = "derived"`.
  - `ErasureLedger(Connection duckDB, JoxetteProperties props)`; `void initialize()` (`@PostConstruct`); `void recordErasure(String type, String id)`; `boolean isErased(String type, String id)`; `int recordTruncation(String type, Instant truncatedAt)`; `Optional<Instant> latestTruncation(String type)`; `Instant recordRebuildStart()`; `void recordRebuildEnd(Instant started)`; `Optional<Instant> installedAt()`; `Set<String> unknownKeyIds()` (computed once at startup and cached: rows are only ever written with the current, known key, so the set can't grow at runtime; `/health` reads the cache, no query per probe); `Set<String> scanUnknownKeyIds(Connection conn)`; `ErasureLedgerKeys keys()`.
  - `NodeCapabilities.reapStale(Connection, String selfNode)`: deletes `node_capabilities` rows of nodes with no `joxette_instances` row (instance ids are `hostname:pid`, so every restart writes a new row); called by `InstanceRegistry.reapStaleInstances` in P1-14.
  - `NodeCapabilities(Connection duckDB)`; `void publish()` (`@PostConstruct`); `List<String> capabilities()`; `NodeCapabilities.DELETION_LEDGER = "deletion-ledger"`.

- [ ] **Step 1: Write the failing tests**

`ErasureLedgerKeysTest.java`:

```java
package com.joxette.erasure;

import com.joxette.config.JoxetteProperties;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.HexFormat;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Digest vectors computed independently with Python's hmac module. */
class ErasureLedgerKeysTest {

    static final String K1 = "k1:AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA=";   // bytes 1..32
    static final String K0 = "k0:ISIjJCUmJygpKissLS4vMDEyMzQ1Njc4OTo7PD0+P0A=";   // bytes 33..64

    static JoxetteProperties.Security security(String current, List<String> previous) {
        JoxetteProperties.Security s = new JoxetteProperties().getSecurity();
        s.setErasureLedgerKey(current);
        s.setErasureLedgerPreviousKeys(previous);
        return s;
    }

    static String hex(byte[] b) {
        return HexFormat.of().formatHex(b);
    }

    @Test
    void withoutAKeyTheDerivedKeyIsUsed_andItsDigestIsStable() {
        ErasureLedgerKeys keys = ErasureLedgerKeys.from(security("", List.of()));
        assertThat(keys.configured()).isFalse();
        assertThat(keys.current().id()).isEqualTo("derived");
        assertThat(hex(keys.digest(keys.current(), "order", "42")))
                .isEqualTo("e9a5cb67ac3c80096141369ed2a0fa3014689cf9b7f31efe0374fdee997600d5");
    }

    @Test
    void configuredKeysDigestWithTheirSecrets_currentFirstDerivedLast() {
        ErasureLedgerKeys keys = ErasureLedgerKeys.from(security(K1, List.of(K0)));
        assertThat(keys.configured()).isTrue();
        assertThat(keys.all()).extracting(ErasureLedgerKeys.Key::id).containsExactly("k1", "k0", "derived");
        assertThat(hex(keys.digest(keys.all().get(0), "order", "42")))
                .isEqualTo("cd6a634d3796c37a6d3e1cd5ebfd64ec6da7b4bf24004ca2d7ec7942e1203b4f");
        assertThat(hex(keys.digest(keys.all().get(1), "order", "42")))
                .isEqualTo("aa26674005dcc2028ead37d84bf07d80e46ad185dec5e8ce8769c7d514d0fb1d");
        assertThat(keys.keyIds()).containsExactlyInAnyOrder("k1", "k0", "derived");
    }

    @ParameterizedTest
    @ValueSource(strings = {"nocolon", "Bad:AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA=",
            "derived:AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA=", "k1:not base64!", "k1:AQID"})
    void malformedKeysFailFastWithoutTheSecretInTheMessage(String raw) {
        assertThatThrownBy(() -> ErasureLedgerKeys.from(security(raw, List.of())))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("joxette.security.erasure-ledger-key")
                .satisfies(e -> assertThat(e.getMessage()).doesNotContain("AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA="));
    }

    @Test
    void aKeyNeverPrintsItsSecret() {
        ErasureLedgerKeys keys = ErasureLedgerKeys.from(security(K1, List.of()));
        assertThat(keys.current().toString()).contains("k1").doesNotContain("AQID");
    }
}
```

`ErasureLedgerTest.java`:

```java
package com.joxette.erasure;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.joxette.config.JoxetteProperties;
import com.joxette.management.ConfigRepository;
import com.joxette.support.DuckDBTestSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class ErasureLedgerTest {

    Connection conn;
    ListAppender<ILoggingEvent> logs;
    Logger logger;

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newConnection();
        logger = (Logger) LoggerFactory.getLogger(ErasureLedger.class);
        logs = new ListAppender<>();
        logs.start();
        logger.addAppender(logs);
    }

    @AfterEach
    void tearDown() throws Exception {
        logger.detachAppender(logs);
        conn.close();
    }

    ErasureLedger ledger(String current, List<String> previous) throws Exception {
        JoxetteProperties props = new JoxetteProperties();
        props.getSecurity().setErasureLedgerKey(current);
        props.getSecurity().setErasureLedgerPreviousKeys(previous);
        ErasureLedger l = new ErasureLedger(conn, props);
        l.initialize();
        return l;
    }

    long count(String sql) throws Exception {
        try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            rs.next();
            return rs.getLong(1);
        }
    }

    @Test
    void anErasureIsRecordedOnceAndNeverStoresTheId() throws Exception {
        ErasureLedger l = ledger(ErasureLedgerKeysTest.K1, List.of());
        l.recordErasure("order", "42");
        l.recordErasure("order", "42");
        assertThat(count("SELECT count(*) FROM entity_erasures")).isEqualTo(1);
        assertThat(count("SELECT count(*) FROM entity_erasures WHERE key_id = 'k1' AND octet_length(id_digest) = 32")).isEqualTo(1);
        assertThat(l.isErased("order", "42")).isTrue();
        assertThat(l.isErased("order", "43")).isFalse();
        assertThat(l.isErased("payment", "42")).isFalse();
    }

    @Test
    void everyKnownKeyIsChecked_previousAndDerived() throws Exception {
        ledger("", List.of()).recordErasure("order", "1");                    // derived
        ledger(ErasureLedgerKeysTest.K0, List.of()).recordErasure("order", "2");   // k0
        ErasureLedger rotated = ledger(ErasureLedgerKeysTest.K1, List.of(ErasureLedgerKeysTest.K0));
        assertThat(rotated.isErased("order", "1")).isTrue();
        assertThat(rotated.isErased("order", "2")).isTrue();
        assertThat(rotated.unknownKeyIds()).isEmpty();
    }

    @Test
    void aKeyIdNoConfiguredKeyProvidesIsReported_byIdOnly() throws Exception {
        ledger(ErasureLedgerKeysTest.K0, List.of()).recordErasure("order", "2");
        logs.list.clear();
        ErasureLedger without = ledger(ErasureLedgerKeysTest.K1, List.of());
        assertThat(without.unknownKeyIds()).containsExactly("k0");
        assertThat(without.scanUnknownKeyIds(conn)).containsExactly("k0");
        assertThat(logs.list).anyMatch(e -> e.getLevel() == Level.WARN && e.getFormattedMessage().contains("k0"));
        assertThat(logs.list).noneMatch(e -> e.getFormattedMessage().contains("ISIj") || e.getFormattedMessage().contains("AQID"));
    }

    @Test
    void withoutAKeyErasuresStillWork_andAWarnSaysSo() throws Exception {
        ErasureLedger l = ledger("", List.of());
        l.recordErasure("order", "42");
        assertThat(l.isErased("order", "42")).isTrue();
        assertThat(logs.list).anyMatch(e -> e.getLevel() == Level.WARN
                && e.getFormattedMessage().contains("joxette.security.erasure-ledger-key"));
    }

    @Test
    void installedAtIsWrittenOnce() throws Exception {
        ErasureLedger l = ledger("", List.of());
        Instant first = l.installedAt().orElseThrow();
        ledger("", List.of());
        assertThat(count("SELECT count(*) FROM entity_erasure_ledger_info")).isEqualTo(1);
        assertThat(l.installedAt()).contains(first);
    }

    @Test
    void truncationsAreKeptPerIncarnation() throws Exception {
        ConfigRepository config = new ConfigRepository(conn, new JoxetteProperties());
        config.upsertEntityType("order", 16);
        ErasureLedger l = ledger("", List.of());
        Instant at = Instant.parse("2026-12-10T10:00:00Z");
        assertThat(l.recordTruncation("order", at)).isEqualTo(1);
        assertThat(l.latestTruncation("order")).contains(at);
        config.deleteEntityType("order");
        config.upsertEntityType("order", 16);   // a new incarnation
        assertThat(l.latestTruncation("order")).isEmpty();
        assertThat(l.recordTruncation("nope", at)).isZero();
    }

    @Test
    void rebuildsRecordTheirStartAndEnd() throws Exception {
        ErasureLedger l = ledger("", List.of());
        Instant started = l.recordRebuildStart();
        assertThat(count("SELECT count(*) FROM known_entities_rebuilds WHERE finished_at IS NULL")).isEqualTo(1);
        l.recordRebuildEnd(started);
        assertThat(count("SELECT count(*) FROM known_entities_rebuilds WHERE finished_at IS NOT NULL")).isEqualTo(1);
    }

    @Test
    void rowsOfNodesWithoutAnInstanceRowAreReaped() throws Exception {
        new NodeCapabilities(conn, "gone:1", List.of(NodeCapabilities.DELETION_LEDGER)).publish();
        new NodeCapabilities(conn, "me:2", List.of(NodeCapabilities.DELETION_LEDGER)).publish();
        DuckDBTestSupport.registerLiveInstance(conn, "live:3");
        new NodeCapabilities(conn, "live:3", List.of(NodeCapabilities.DELETION_LEDGER)).publish();
        assertThat(NodeCapabilities.reapStale(conn, "me:2")).isEqualTo(1);
        assertThat(count("SELECT count(*) FROM node_capabilities")).isEqualTo(2);
    }

    @Test
    void aNodeAdvertisesTheDeletionLedgerCapability() throws Exception {
        NodeCapabilities caps = new NodeCapabilities(conn, "node-a", List.of(NodeCapabilities.DELETION_LEDGER));
        caps.publish();
        caps.publish();
        assertThat(count("SELECT count(*) FROM node_capabilities WHERE node = 'node-a' "
                + "AND list_contains(capabilities, 'deletion-ledger')")).isEqualTo(1);
    }
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest='ErasureLedgerKeysTest,ErasureLedgerTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: compilation FAILS.

- [ ] **Step 3: Implement**

`SchemaManager.java` — add after `INDEX_CONFIG_DDL`:

```java
    /**
     * Matcher-editor spec 11.7/11.8 (P1): the deletion ledger. Plain DuckDB tables of the process's config database: the
     * guarantee is single-process until the shared coordination state of spec 19. Digests are keyed HMACs, never the id.
     */
    public static final List<String> ERASURE_LEDGER_DDL = List.of("""
            CREATE TABLE IF NOT EXISTS entity_erasures (
                entity_type  VARCHAR NOT NULL,
                key_id       VARCHAR NOT NULL,
                id_digest    BLOB    NOT NULL,
                erased_at    TIMESTAMPTZ NOT NULL,
                PRIMARY KEY (entity_type, key_id, id_digest)
            )""", """
            CREATE TABLE IF NOT EXISTS entity_erasure_ledger_info (
                installed_at  TIMESTAMPTZ NOT NULL,
                complete_from TIMESTAMPTZ
            )""", """
            CREATE TABLE IF NOT EXISTS node_capabilities (
                node          VARCHAR PRIMARY KEY,
                capabilities  VARCHAR[] NOT NULL,
                updated_at    TIMESTAMPTZ NOT NULL
            )""", """
            CREATE TABLE IF NOT EXISTS entity_truncations (
                entity_type  VARCHAR NOT NULL,
                incarnation  TIMESTAMPTZ NOT NULL,
                truncated_at TIMESTAMPTZ NOT NULL
            )""", """
            CREATE TABLE IF NOT EXISTS known_entities_rebuilds (
                started_at  TIMESTAMPTZ NOT NULL,
                finished_at TIMESTAMPTZ
            )""");
```

and in `createConfigTables`, after `for (String ddl : INDEX_CONFIG_DDL) stmt.execute(ddl);`, add `for (String ddl : ERASURE_LEDGER_DDL) stmt.execute(ddl);`.

`DuckDBTestSupport.initSchema` — after the `INDEX_CONFIG_DDL` loop add:

```java
            for (String ddl : com.joxette.db.SchemaManager.ERASURE_LEDGER_DDL) st.execute(ddl);
```

`db/init.sql` — append after the `metadata_index_stamps` table:

```sql
-- Deletion ledger (matcher editor P1): keyed HMAC digests of erased ids, truncation watermarks, rebuild markers.
CREATE TABLE IF NOT EXISTS entity_erasures (
    entity_type  VARCHAR NOT NULL,
    key_id       VARCHAR NOT NULL,
    id_digest    BLOB    NOT NULL,
    erased_at    TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (entity_type, key_id, id_digest)
);
CREATE TABLE IF NOT EXISTS entity_erasure_ledger_info (
    installed_at  TIMESTAMPTZ NOT NULL,
    complete_from TIMESTAMPTZ
);
CREATE TABLE IF NOT EXISTS node_capabilities (
    node          VARCHAR PRIMARY KEY,
    capabilities  VARCHAR[] NOT NULL,
    updated_at    TIMESTAMPTZ NOT NULL
);
CREATE TABLE IF NOT EXISTS entity_truncations (
    entity_type  VARCHAR NOT NULL,
    incarnation  TIMESTAMPTZ NOT NULL,
    truncated_at TIMESTAMPTZ NOT NULL
);
CREATE TABLE IF NOT EXISTS known_entities_rebuilds (
    started_at  TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ
);
```

`db/jooq-codegen-schema.sql` — add `--   - entity_erasures, entity_erasure_ledger_info, node_capabilities, entity_truncations, known_entities_rebuilds` to the header list and append:

```sql
CREATE TABLE entity_erasures (
    entity_type  VARCHAR NOT NULL,
    key_id       VARCHAR NOT NULL,
    id_digest    BLOB    NOT NULL,
    erased_at    TIMESTAMP WITH TIME ZONE NOT NULL,
    PRIMARY KEY (entity_type, key_id, id_digest)
);

CREATE TABLE entity_erasure_ledger_info (
    installed_at  TIMESTAMP WITH TIME ZONE NOT NULL,
    complete_from TIMESTAMP WITH TIME ZONE
);

CREATE TABLE node_capabilities (
    node          VARCHAR PRIMARY KEY,
    capabilities  VARCHAR[] NOT NULL,
    updated_at    TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE TABLE entity_truncations (
    entity_type  VARCHAR NOT NULL,
    incarnation  TIMESTAMP WITH TIME ZONE NOT NULL,
    truncated_at TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE TABLE known_entities_rebuilds (
    started_at  TIMESTAMP WITH TIME ZONE NOT NULL,
    finished_at TIMESTAMP WITH TIME ZONE
);
```

`JoxetteProperties.Security` — add:

```java
        /**
         * Current erasure-ledger key, {@code <keyId>:<base64 secret>} (key id {@code [a-z0-9-]{1,32}}, secret ≥ 32 bytes).
         * Blank: digests use a fixed derived key (guessable; a startup WARN says so). Erasures are never blocked.
         */
        private String erasureLedgerKey = "";

        /** Retired ledger keys in the same form; keep each one while rows with its key id exist. */
        private java.util.List<String> erasureLedgerPreviousKeys = new java.util.ArrayList<>();

        public String getErasureLedgerKey() { return erasureLedgerKey; }
        public void setErasureLedgerKey(String erasureLedgerKey) { this.erasureLedgerKey = erasureLedgerKey; }

        public java.util.List<String> getErasureLedgerPreviousKeys() { return erasureLedgerPreviousKeys; }
        public void setErasureLedgerPreviousKeys(java.util.List<String> keys) { this.erasureLedgerPreviousKeys = keys; }
```

`ErasureLedgerKeys.java`:

```java
package com.joxette.erasure;

import com.joxette.config.JoxetteProperties;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Spec 11.7 ledger keys. Digest = HMAC-SHA-256(key, entity_type || 0x00 || entity_id). Keys are stable across restarts
 * and nodes (no random per-process key). Without a configured key a fixed derived key (id {@code derived}, secret =
 * SHA-256 of {@value #DERIVED_CONSTANT}) is used, so erasures are never blocked. Secrets never leave this class.
 */
public final class ErasureLedgerKeys {

    public static final String DERIVED_KEY_ID = "derived";
    static final String DERIVED_CONSTANT = "joxette-erasure-ledger-v1";
    static final Pattern KEY_ID = Pattern.compile("[a-z0-9-]{1,32}");
    static final int MIN_SECRET_BYTES = 32;

    public record Key(String id, byte[] secret) {
        @Override
        public String toString() {
            return "Key[" + id + "]";
        }
    }

    private final Key current;
    private final List<Key> all;
    private final boolean configured;

    private ErasureLedgerKeys(Key current, List<Key> all, boolean configured) {
        this.current = current;
        this.all = all;
        this.configured = configured;
    }

    /** Fails fast ({@link IllegalStateException}, key ids only in the message) on a malformed key. */
    public static ErasureLedgerKeys from(JoxetteProperties.Security security) {
        Key derived = new Key(DERIVED_KEY_ID, sha256(DERIVED_CONSTANT));
        String raw = security.getErasureLedgerKey();
        boolean configured = raw != null && !raw.isBlank();
        Key current = configured ? parse("joxette.security.erasure-ledger-key", raw) : derived;
        Map<String, Key> all = new LinkedHashMap<>();
        all.put(current.id(), current);
        for (String previous : security.getErasureLedgerPreviousKeys() == null ? List.<String>of()
                : security.getErasureLedgerPreviousKeys()) {
            if (previous == null || previous.isBlank()) continue;
            Key k = parse("joxette.security.erasure-ledger-previous-keys", previous);
            Key clash = all.putIfAbsent(k.id(), k);
            if (clash != null && !MessageDigest.isEqual(clash.secret(), k.secret())) {
                throw new IllegalStateException("joxette.security.erasure-ledger-previous-keys: key id '" + k.id()
                        + "' is configured twice with different secrets");
            }
        }
        all.putIfAbsent(DERIVED_KEY_ID, derived);
        return new ErasureLedgerKeys(current, List.copyOf(all.values()), configured);
    }

    static Key parse(String property, String raw) {
        int colon = raw.indexOf(':');
        if (colon <= 0) throw new IllegalStateException(property + " must be <keyId>:<base64 secret>");
        String id = raw.substring(0, colon).trim();
        if (!KEY_ID.matcher(id).matches() || id.equals(DERIVED_KEY_ID)) {
            throw new IllegalStateException(property + ": key id must match [a-z0-9-]{1,32} and not be 'derived'");
        }
        byte[] secret;
        try {
            secret = Base64.getDecoder().decode(raw.substring(colon + 1).trim());
        } catch (IllegalArgumentException e) {
            throw new IllegalStateException(property + ": the secret of key '" + id + "' is not base64");
        }
        if (secret.length < MIN_SECRET_BYTES) {
            throw new IllegalStateException(property + ": the secret of key '" + id + "' must be at least "
                    + MIN_SECRET_BYTES + " bytes");
        }
        return new Key(id, secret);
    }

    public Key current() {
        return current;
    }

    /** Every key a digest may have been written with: the current one, the previous ones, then {@code derived}. */
    public List<Key> all() {
        return all;
    }

    public boolean configured() {
        return configured;
    }

    public Set<String> keyIds() {
        Set<String> ids = new LinkedHashSet<>();
        for (Key k : all) ids.add(k.id());
        return ids;
    }

    public byte[] digest(Key key, String entityType, String entityId) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(key.secret(), "HmacSHA256"));
            mac.update(entityType.getBytes(StandardCharsets.UTF_8));
            mac.update((byte) 0);
            mac.update(entityId.getBytes(StandardCharsets.UTF_8));
            return mac.doFinal();
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("HmacSHA256 unavailable", e);
        }
    }

    private static byte[] sha256(String s) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(s.getBytes(StandardCharsets.UTF_8));
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }
}
```

`ErasureLedger.java`:

```java
package com.joxette.erasure;

import com.joxette.config.JoxetteProperties;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.DependsOn;
import org.springframework.stereotype.Repository;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.Optional;
import java.util.Set;
import java.util.StringJoiner;
import java.util.TreeSet;

/**
 * Spec 11.7/11.8 deletion ledger (P1 writes): erasures (keyed digests), truncation watermarks per incarnation, rebuild
 * markers and the ledger's {@code installed_at}. Plain tables of this process's config database on the shared
 * connection ({@code synchronized (duckDB)}): an erased id is never re-created on a single-process deployment; in a
 * cluster the guarantee is best-effort per node until spec 19's shared state.
 */
@Repository
@DependsOn("dbSchemaManager")
public class ErasureLedger {

    private static final Logger log = LoggerFactory.getLogger(ErasureLedger.class);

    private final Connection duckDB;
    private final ErasureLedgerKeys keys;
    /** Key ids of ledger rows no configured key provides, as found at startup (see {@link #unknownKeyIds()}). */
    private volatile Set<String> unknownKeyIds = Set.of();

    @Autowired
    public ErasureLedger(Connection duckDB, JoxetteProperties properties) {
        this(duckDB, ErasureLedgerKeys.from(properties.getSecurity()));
    }

    ErasureLedger(Connection duckDB, ErasureLedgerKeys keys) {
        this.duckDB = duckDB;
        this.keys = keys;
    }

    @PostConstruct
    public void initialize() throws SQLException {
        synchronized (duckDB) {
            try (Statement st = duckDB.createStatement()) {
                st.execute("INSERT INTO entity_erasure_ledger_info (installed_at) SELECT now() "
                        + "WHERE NOT EXISTS (SELECT 1 FROM entity_erasure_ledger_info)");
            }
        }
        if (!keys.configured()) {
            log.warn("joxette.security.erasure-ledger-key is not set: erasure ledger digests use the built-in derived key "
                    + "and are guessable. Set <keyId>:<base64 secret of at least 32 bytes> on every node.");
        }
        Set<String> unknown = scanUnknownKeyIds(duckDB);
        unknownKeyIds = Set.copyOf(unknown);
        if (!unknown.isEmpty()) {
            log.warn("The erasure ledger holds rows of key id(s) {} that no configured key provides: those erasures can no "
                    + "longer be checked. Configure the key(s) again in joxette.security.erasure-ledger-previous-keys.", unknown);
        }
    }

    public ErasureLedgerKeys keys() {
        return keys;
    }

    /** Records that {@code (type, id)} was erased, under the current key; idempotent. */
    public void recordErasure(String entityType, String entityId) throws SQLException {
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement("INSERT INTO entity_erasures (entity_type, key_id, id_digest, "
                    + "erased_at) VALUES (?, ?, ?, now()) ON CONFLICT DO NOTHING")) {
                ps.setString(1, entityType);
                ps.setString(2, keys.current().id());
                ps.setBytes(3, keys.digest(keys.current(), entityType, entityId));
                ps.executeUpdate();
            }
        }
    }

    /** Whether {@code (type, id)} was erased under any known key (the ledger is looked up by digest, never loaded whole). */
    public boolean isErased(String entityType, String entityId) throws SQLException {
        StringJoiner any = new StringJoiner(" OR ", "(", ")");
        for (int i = 0; i < keys.all().size(); i++) any.add("(key_id = ? AND id_digest = ?)");
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement("SELECT 1 FROM entity_erasures WHERE entity_type = ? AND "
                    + any + " LIMIT 1")) {
                int p = 1;
                ps.setString(p++, entityType);
                for (ErasureLedgerKeys.Key k : keys.all()) {
                    ps.setString(p++, k.id());
                    ps.setBytes(p++, keys.digest(k, entityType, entityId));
                }
                try (ResultSet rs = ps.executeQuery()) {
                    return rs.next();
                }
            }
        }
    }

    /** A truncation watermark of the type's current incarnation ({@code created_at}); 0 rows when the type is unknown. */
    public int recordTruncation(String entityType, Instant truncatedAt) throws SQLException {
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement("INSERT INTO entity_truncations (entity_type, incarnation, "
                    + "truncated_at) SELECT entity_type, created_at, ? FROM entity_type_configs WHERE entity_type = ?")) {
                ps.setObject(1, OffsetDateTime.ofInstant(truncatedAt.truncatedTo(ChronoUnit.MICROS), ZoneOffset.UTC));
                ps.setString(2, entityType);
                return ps.executeUpdate();
            }
        }
    }

    /** The newest truncation of the type's current incarnation. */
    public Optional<Instant> latestTruncation(String entityType) throws SQLException {
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement("SELECT max(t.truncated_at) FROM entity_truncations t "
                    + "JOIN entity_type_configs c ON c.entity_type = t.entity_type AND c.created_at = t.incarnation "
                    + "WHERE t.entity_type = ?")) {
                ps.setString(1, entityType);
                try (ResultSet rs = ps.executeQuery()) {
                    OffsetDateTime ts = rs.next() ? rs.getObject(1, OffsetDateTime.class) : null;
                    return Optional.ofNullable(ts).map(OffsetDateTime::toInstant);
                }
            }
        }
    }

    public Instant recordRebuildStart() throws SQLException {
        Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement("INSERT INTO known_entities_rebuilds (started_at) VALUES (?)")) {
                ps.setObject(1, OffsetDateTime.ofInstant(now, ZoneOffset.UTC));
                ps.executeUpdate();
            }
        }
        return now;
    }

    public void recordRebuildEnd(Instant started) throws SQLException {
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement("UPDATE known_entities_rebuilds SET finished_at = now() "
                    + "WHERE started_at = ? AND finished_at IS NULL")) {
                ps.setObject(1, OffsetDateTime.ofInstant(started, ZoneOffset.UTC));
                ps.executeUpdate();
            }
        }
    }

    public Optional<Instant> installedAt() throws SQLException {
        synchronized (duckDB) {
            try (Statement st = duckDB.createStatement();
                 ResultSet rs = st.executeQuery("SELECT min(installed_at) FROM entity_erasure_ledger_info")) {
                OffsetDateTime ts = rs.next() ? rs.getObject(1, OffsetDateTime.class) : null;
                return Optional.ofNullable(ts).map(OffsetDateTime::toInstant);
            }
        }
    }

    /**
     * Key ids of ledger rows that no configured key provides, computed by {@link #initialize()}. New rows always use the
     * current key, so the set can't grow while the process runs; keys only change with a restart.
     */
    public Set<String> unknownKeyIds() {
        return unknownKeyIds;
    }

    /** Scans the ledger for key ids no configured key provides ({@code derived} is always provided). */
    public Set<String> scanUnknownKeyIds(Connection conn) throws SQLException {
        Set<String> unknown = new TreeSet<>();
        synchronized (conn) {
            try (Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery("SELECT DISTINCT key_id FROM entity_erasures")) {
                while (rs.next()) unknown.add(rs.getString(1));
            }
        }
        unknown.removeAll(keys.keyIds());
        return unknown;
    }
}
```

`NodeCapabilities.java`:

```java
package com.joxette.erasure;

import com.joxette.cluster.InstanceRegistry;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.DependsOn;
import org.springframework.stereotype.Component;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.List;

/**
 * Spec 11.7: this node's row in {@code node_capabilities}, written at startup and with each heartbeat
 * ({@link InstanceRegistry}). P1 only writes it; {@code complete_from} is computed later (P3).
 */
@Component
@DependsOn("dbSchemaManager")
public class NodeCapabilities {

    private static final Logger log = LoggerFactory.getLogger(NodeCapabilities.class);

    public static final String DELETION_LEDGER = "deletion-ledger";

    private final Connection duckDB;
    private final String node;
    private final List<String> capabilities;

    @Autowired
    public NodeCapabilities(Connection duckDB) {
        this(duckDB, InstanceRegistry.localInstanceId(), List.of(DELETION_LEDGER));
    }

    NodeCapabilities(Connection duckDB, String node, List<String> capabilities) {
        this.duckDB = duckDB;
        this.node = node;
        this.capabilities = List.copyOf(capabilities);
    }

    public List<String> capabilities() {
        return capabilities;
    }

    @PostConstruct
    public void publish() {
        String joined = String.join(",", capabilities);   // capability names never contain commas
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement("INSERT INTO node_capabilities (node, capabilities, updated_at) "
                    + "VALUES (?, string_split(CAST(? AS VARCHAR), ','), now()) ON CONFLICT (node) DO UPDATE SET "
                    + "capabilities = excluded.capabilities, updated_at = excluded.updated_at")) {
                ps.setString(1, node);
                ps.setString(2, joined);
                ps.executeUpdate();
            } catch (SQLException e) {
                log.warn("Could not write node_capabilities for {}: {}", node, e.getMessage());
            }
        }
    }

    /**
     * Deletes the rows of nodes that no longer have a {@code joxette_instances} row (instance ids are {@code hostname:pid},
     * so each restart writes a new row). The caller's own node is kept: its registry row may be re-inserted later.
     */
    public static int reapStale(Connection conn, String selfNode) throws SQLException {
        synchronized (conn) {
            try (PreparedStatement ps = conn.prepareStatement("DELETE FROM node_capabilities WHERE node <> ? "
                    + "AND node NOT IN (SELECT instance_id FROM joxette_instances)")) {
                ps.setString(1, selfNode);
                return ps.executeUpdate();
            }
        }
    }
}
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest='ErasureLedgerKeysTest,ErasureLedgerTest,SchemaManagerDdlTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add joxette-service/src/main/java/com/joxette/db/SchemaManager.java \
  joxette-service/src/test/java/com/joxette/support/DuckDBTestSupport.java \
  joxette-service/src/main/resources/db/init.sql joxette-service/src/main/resources/db/jooq-codegen-schema.sql \
  joxette-service/src/main/java/com/joxette/config/JoxetteProperties.java \
  joxette-service/src/main/java/com/joxette/erasure/ErasureLedgerKeys.java \
  joxette-service/src/main/java/com/joxette/erasure/ErasureLedger.java \
  joxette-service/src/main/java/com/joxette/erasure/NodeCapabilities.java \
  joxette-service/src/test/java/com/joxette/erasure/ErasureLedgerKeysTest.java \
  joxette-service/src/test/java/com/joxette/erasure/ErasureLedgerTest.java
git commit -m "Deletion ledger: keyed HMAC erasure digests, truncation watermarks, rebuild markers, node capabilities

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task P1-14: Ledger wiring — GDPR delete, truncate, rebuild, heartbeat, `/health`, release notes

**Files:**
- Modify: `joxette-service/src/main/java/com/joxette/replay/CassetteLifecycleService.java`
- Modify: `joxette-service/src/main/java/com/joxette/cluster/InstanceRegistry.java`
- Modify: `joxette-service/src/main/java/com/joxette/management/HealthController.java`
- Modify: `docs/metadata-index.md`, `docs/security.md`, `CLAUDE.md`, `docs/openapi.json` (regenerated)
- Test: `joxette-service/src/test/java/com/joxette/replay/CassetteLifecycleServiceLedgerTest.java`
- Test: `joxette-service/src/test/java/com/joxette/management/HealthControllerErasureLedgerTest.java`

**Interfaces:**
- Consumes: `ErasureLedger`, `NodeCapabilities` (P1-13); `JoxetteException#withReason` (P1-1).
- Produces:
  - `CassetteLifecycleService#setErasureLedger(ErasureLedger)` (`@Autowired(required = false)`); the GDPR delete records the ledger row before its first `tryAcquireExclusive`; the entity truncate records its watermark after the delete, or answers `503` with `reason: "truncation-not-recorded"`; `rebuildKnownEntities` records start/end.
  - `InstanceRegistry#setNodeCapabilities(NodeCapabilities)`; each heartbeat re-publishes the row.
  - `HealthController.ErasureLedgerHealth(boolean keyConfigured, String currentKeyId, List<String> keyIds, List<String> unknownKeyIds)`; `static ErasureLedgerHealth erasureLedgerHealth(ErasureLedger ledger)` (reads the ledger's startup cache: no query per probe); `HealthStatus.erasureLedger` (new last component).
  - Ledger-write failure in the GDPR delete → `503` `reason: "erasure-not-recorded"` (nothing deleted); `InstanceRegistry.reapStaleInstances` also reaps stale `node_capabilities` rows.

- [ ] **Step 1: Write the failing tests**

`CassetteLifecycleServiceLedgerTest.java`:

```java
package com.joxette.replay;

import com.joxette.api.error.ConflictException;
import com.joxette.api.error.UpstreamUnavailableException;
import com.joxette.compaction.CompactionLockManager;
import com.joxette.config.JoxetteProperties;
import com.joxette.erasure.ErasureLedger;
import com.joxette.management.ConfigRepository;
import com.joxette.recording.RecordingCoordinator;
import com.joxette.support.DuckDBTestSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.ObjectMapper;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class CassetteLifecycleServiceLedgerTest {

    static final String TYPE = "order";

    @TempDir
    Path tempDir;

    Connection duckDB;
    CompactionLockManager locks;
    com.joxette.recording.DuckLakeWriteChannel writeChannel;
    CassetteLifecycleService service;
    ErasureLedger ledger;
    ConfigRepository config;

    @BeforeEach
    void setUp() throws Exception {
        duckDB = DuckDBTestSupport.newConnection();
        DuckDBTestSupport.createEntityTable(duckDB, TYPE);
        JoxetteProperties props = new JoxetteProperties();
        props.getCatalog().setPath(tempDir.resolve("joxette.ducklake").toString());
        config = new ConfigRepository(duckDB, props);
        config.upsertEntityType(TYPE, 16);
        RecordingCoordinator coordinator = mock(RecordingCoordinator.class);
        when(coordinator.activeTopics()).thenReturn(Set.of());
        locks = new CompactionLockManager(duckDB, props, DuckDBTestSupport.newInstanceRegistry(duckDB));
        writeChannel = new com.joxette.recording.DuckLakeWriteChannel(duckDB, props,
                new com.joxette.recording.CassetteRecordingBus(props),
                new com.joxette.metrics.JoxetteMetrics(new io.micrometer.core.instrument.simple.SimpleMeterRegistry()));
        writeChannel.start();
        service = new CassetteLifecycleService(duckDB, props, config, Optional.empty(), coordinator, new ObjectMapper(), locks,
                writeChannel, new com.joxette.index.EntityIndexScrubService(duckDB, locks));
        ledger = new ErasureLedger(duckDB, props);
        ledger.initialize();
        service.setErasureLedger(ledger);
    }

    @AfterEach
    void tearDown() throws Exception {
        writeChannel.stop();
        duckDB.close();
    }

    @Test
    void theErasureIsRecordedBeforeTheLocks_evenWhenTheDeleteIsRefused() throws Exception {
        String target = CompactionLockManager.targetForEntityType(TYPE);
        assertThat(locks.tryAcquireExclusive(target)).isTrue();
        try {
            assertThatThrownBy(() -> service.deleteEntityFromCassette(TYPE, "42")).isInstanceOf(ConflictException.class);
        } finally {
            locks.releaseExclusive(target);
        }
        assertThat(ledger.isErased(TYPE, "42")).isTrue();
        service.deleteEntityFromCassette(TYPE, "42");   // the repeat succeeds and stays one ledger row
        assertThat(count("SELECT count(*) FROM entity_erasures")).isEqualTo(1);
    }

    @Test
    void aTruncateWritesItsWatermark_takenBeforeTheDelete() throws Exception {
        Instant before = Instant.now().minusMillis(1);
        service.truncateEntityCassette(TYPE);
        Instant after = Instant.now();
        assertThat(ledger.latestTruncation(TYPE)).hasValueSatisfying(t -> assertThat(t).isAfter(before).isBeforeOrEqualTo(after));
    }

    @Test
    void anErasureTheLedgerCannotRecordIs503_andDeletesNothing() throws Exception {
        DuckDBTestSupport.insertEntityRow(duckDB, TYPE, "42", 0, null, "feed", 0, 1, Instant.now(), Instant.now(), "k", new byte[0]);
        service.setErasureLedger(new ErasureLedger(duckDB, new JoxetteProperties()) {
            @Override
            public void recordErasure(String entityType, String entityId) throws SQLException {
                throw new SQLException("simulated");
            }
        });
        assertThatThrownBy(() -> service.deleteEntityFromCassette(TYPE, "42"))
                .isInstanceOfSatisfying(UpstreamUnavailableException.class,
                        e -> assertThat(e.reason()).isEqualTo("erasure-not-recorded"));
        assertThat(count("SELECT count(*) FROM lake.main.entity_" + TYPE)).isEqualTo(1);
    }

    @Test
    void aTruncateWhoseWatermarkCannotBeWrittenIs503_andTheRepeatWritesIt() throws Exception {
        service.setErasureLedger(new ErasureLedger(duckDB, new JoxetteProperties()) {
            @Override
            public int recordTruncation(String entityType, Instant truncatedAt) throws SQLException {
                throw new SQLException("simulated");
            }
        });
        assertThatThrownBy(() -> service.truncateEntityCassette(TYPE))
                .isInstanceOfSatisfying(UpstreamUnavailableException.class,
                        e -> assertThat(e.reason()).isEqualTo("truncation-not-recorded"));
        service.setErasureLedger(ledger);
        service.truncateEntityCassette(TYPE);
        assertThat(ledger.latestTruncation(TYPE)).isPresent();
    }

    @Test
    void aRebuildRecordsItsStartAndEnd() throws Exception {
        service.rebuildKnownEntities();
        assertThat(count("SELECT count(*) FROM known_entities_rebuilds WHERE finished_at IS NOT NULL")).isEqualTo(1);
    }

    long count(String sql) throws Exception {
        try (Statement st = duckDB.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            rs.next();
            return rs.getLong(1);
        }
    }
}
```

`HealthControllerErasureLedgerTest.java`:

```java
package com.joxette.management;

import com.joxette.config.JoxetteProperties;
import com.joxette.erasure.ErasureLedger;
import com.joxette.support.DuckDBTestSupport;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import java.sql.Connection;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class HealthControllerErasureLedgerTest {

    static final String K1 = "k1:AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA=";
    static final String K0 = "k0:ISIjJCUmJygpKissLS4vMDEyMzQ1Njc4OTo7PD0+P0A=";

    @Test
    void healthNamesKeyIdsAndUnknownKeyIds_neverSecrets() throws Exception {
        try (Connection conn = DuckDBTestSupport.newConnection()) {
            JoxetteProperties old = new JoxetteProperties();
            old.getSecurity().setErasureLedgerKey(K0);
            new ErasureLedger(conn, old).recordErasure("order", "1");
            JoxetteProperties props = new JoxetteProperties();
            props.getSecurity().setErasureLedgerKey(K1);
            ErasureLedger ledger = new ErasureLedger(conn, props);
            ledger.initialize();

            HealthController.ErasureLedgerHealth h = HealthController.erasureLedgerHealth(ledger);

            assertThat(h.keyConfigured()).isTrue();
            assertThat(h.currentKeyId()).isEqualTo("k1");
            assertThat(h.keyIds()).containsExactly("k1", "derived");
            assertThat(h.unknownKeyIds()).isEqualTo(List.of("k0"));
            String json = JsonMapper.builder().build().writeValueAsString(h);
            assertThat(json).doesNotContain("AQID").doesNotContain("ISIj");

            String runtime = JsonMapper.builder().build().writeValueAsString(
                    new ConfigController(props, new ConfigRepository(conn, props)).getRuntime());
            assertThat(runtime).doesNotContain("AQID").doesNotContain("erasure");
        }
    }

    @Test
    void withoutALedgerHealthOmitsIt() {
        assertThat(HealthController.erasureLedgerHealth(null)).isNull();
    }
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest='CassetteLifecycleServiceLedgerTest,HealthControllerErasureLedgerTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: compilation FAILS (`setErasureLedger`, `ErasureLedgerHealth` missing).

- [ ] **Step 3: Implement**

`CassetteLifecycleService.java` — add a field and setter:

```java
    /** Spec 11.7/11.8 deletion ledger; optional so unit tests without it keep their constructor. */
    private com.joxette.erasure.ErasureLedger erasureLedger;

    @org.springframework.beans.factory.annotation.Autowired(required = false)
    public void setErasureLedger(com.joxette.erasure.ErasureLedger erasureLedger) {
        this.erasureLedger = erasureLedger;
    }
```

In `deleteEntityFromCassette`, directly after the `log.info("GDPR delete: removing …")` line and before `String entityTarget = …`:

```java
        // Spec 11.7: the ledger row goes first, before any lock: a failed delete then only blocks re-creation of an id
        // someone asked to erase, and the (idempotent) request is repeated anyway.
        if (erasureLedger != null) {
            try {
                erasureLedger.recordErasure(entityType, entityId);
            } catch (SQLException | RuntimeException e) {
                throw new com.joxette.api.error.UpstreamUnavailableException("The erasure of an entity_" + entityType
                        + " id could not be recorded in the deletion ledger; nothing was deleted. Repeat the request", e)
                        .withReason("erasure-not-recorded");
            }
        }
```

and append to that method's Javadoc: `<p>Spec 11.7: the erasure is recorded in the deletion ledger (a keyed digest, never the id) before any compaction lock is taken.`

Replace `truncateEntityCassette` with:

```java
    public long truncateEntityCassette(String entityType) throws SQLException {
        log.info("Truncating entity cassette for type '{}'", entityType);
        com.joxette.db.SchemaManager.validateEntityType(entityType);
        List<String> mappedTopics = configRepo.listSources(entityType).stream()
                .map(com.joxette.management.EntitySourceConfig::topic).toList();
        // taken BEFORE the delete: rows recorded while it runs survive it and must stay above the watermark
        java.time.Instant truncatedAt = java.time.Instant.now();
        long deleted = indexScrub.truncateEntityCassette(entityType, mappedTopics);
        // Spec 11.8: the watermark is written after the delete succeeded; a repeat deletes nothing more and writes it.
        if (erasureLedger != null) {
            try {
                erasureLedger.recordTruncation(entityType, truncatedAt);
            } catch (SQLException | RuntimeException e) {
                throw new com.joxette.api.error.UpstreamUnavailableException("Entity cassette '" + entityType
                        + "' was truncated (" + deleted + " rows) but its truncation watermark could not be recorded; "
                        + "repeat the truncate", e).withReason("truncation-not-recorded");
            }
        }
        return deleted;
    }
```

Rename the existing `public long rebuildKnownEntities(boolean recoverOrphanedFiles)` to `private long rebuildKnownEntitiesUnrecorded(boolean recoverOrphanedFiles)` (body unchanged) and add, keeping the existing Javadoc on the public method:

```java
    public long rebuildKnownEntities(boolean recoverOrphanedFiles) throws SQLException {
        java.time.Instant started = erasureLedger == null ? null : erasureLedger.recordRebuildStart();
        try {
            return rebuildKnownEntitiesUnrecorded(recoverOrphanedFiles);
        } finally {
            if (started != null) {
                try {
                    erasureLedger.recordRebuildEnd(started);
                } catch (SQLException e) {
                    log.warn("Could not record the end of the known_entities rebuild started at {}: {}", started, e.getMessage());
                }
            }
        }
    }
```

`InstanceRegistry.java` — add:

```java
    private volatile com.joxette.erasure.NodeCapabilities nodeCapabilities;

    @org.springframework.beans.factory.annotation.Autowired(required = false)
    public void setNodeCapabilities(com.joxette.erasure.NodeCapabilities nodeCapabilities) {
        this.nodeCapabilities = nodeCapabilities;
    }
```

and at the end of `sendHeartbeat()` (after the try/catch):

```java
        com.joxette.erasure.NodeCapabilities caps = nodeCapabilities;
        if (caps != null) caps.publish();
```

In `reapStaleInstances()`, directly after the `if (deleted > 0) { … } else { … }` block (still inside
`synchronized (connection)` and the outer try), add:

```java
                int capabilityRows = com.joxette.erasure.NodeCapabilities.reapStale(connection, instanceId);
                if (capabilityRows > 0) log.info("Reaped {} node_capabilities row(s) of instances no longer registered", capabilityRows);
```

`HealthController.java`:
1. Add the record and the static builder next to `IndexHealth`:

```java
    @Schema(description = "Erasure ledger keys (ids only, never secrets) and ledger key ids no configured key provides")
    public record ErasureLedgerHealth(
            @Schema(description = "joxette.security.erasure-ledger-key is set", example = "true") boolean keyConfigured,
            @Schema(description = "Key id new ledger rows are written with", example = "k1") String currentKeyId,
            @Schema(description = "Every key id checked: current, previous, derived") List<String> keyIds,
            @Schema(description = "Key ids in the ledger no configured key provides: those erasures can't be checked")
            List<String> unknownKeyIds) {}

    private com.joxette.erasure.ErasureLedger erasureLedger;

    @org.springframework.beans.factory.annotation.Autowired(required = false)
    public void setErasureLedger(com.joxette.erasure.ErasureLedger erasureLedger) {
        this.erasureLedger = erasureLedger;
    }

    /** From the ledger's startup scan (cached): {@code /health} runs no query on the never-pruned ledger table. */
    static ErasureLedgerHealth erasureLedgerHealth(com.joxette.erasure.ErasureLedger ledger) {
        if (ledger == null) return null;
        return new ErasureLedgerHealth(ledger.keys().configured(), ledger.keys().current().id(),
                List.copyOf(ledger.keys().keyIds()), List.copyOf(new java.util.TreeSet<>(ledger.unknownKeyIds())));
    }
```

2. Add `@Schema(description = "Erasure ledger key state") ErasureLedgerHealth erasureLedger` as the last `HealthStatus` component; update the existing 14-arg secondary constructor to pass `null, null` for `index` and `erasureLedger`, and add a 15-arg one:

```java
        public HealthStatus(String status, List<String> activeRecorders, List<TopicLag> consumerLag, long catalogSizeBytes,
                            long inlinedDataSizeBytes, long flushedDataSizeBytes, String catalogPath, boolean recordingEnabled,
                            boolean compactionEnabled, List<String> roles, boolean compactionNodeAvailable, String instanceId,
                            ClusterSummary cluster, BackgroundTasksSummary backgroundTasks, IndexHealth index) {
            this(status, activeRecorders, consumerLag, catalogSizeBytes, inlinedDataSizeBytes, flushedDataSizeBytes,
                    catalogPath, recordingEnabled, compactionEnabled, roles, compactionNodeAvailable, instanceId, cluster,
                    backgroundTasks, index, null);
        }
```

3. In the `/health` handler, pass `indexHealth(properties, schemaManager), erasureLedgerHealth(erasureLedger)` as the last two arguments.

`docs/metadata-index.md` — append:

```markdown
### Deletion ledger (P1)

- A GDPR delete (`DELETE /v1/cassettes/entities/{type}/{id}`) first inserts `(entity_type, key_id,
  HMAC-SHA-256(key, type || 0x00 || id))` into `entity_erasures` (`ON CONFLICT DO NOTHING`, shared connection), then
  takes its compaction locks and deletes. The id itself is never stored.
- An entity truncate writes `entity_truncations (entity_type, incarnation = entity_type_configs.created_at,
  truncated_at)` after its delete; if that write fails it answers `503` with `reason: "truncation-not-recorded"` and is
  repeated (it deletes nothing more and writes the watermark). Entity-type delete writes no watermark: it ends the
  incarnation.
- `rebuild-known-entities` records its start and end in `known_entities_rebuilds`; every node writes its
  `node_capabilities` row (`['deletion-ledger']`) at startup and with each heartbeat; `entity_erasure_ledger_info`
  holds `installed_at` (`complete_from` comes with P3).
- Keys: `joxette.security.erasure-ledger-key` (`<keyId>:<base64 secret ≥ 32 bytes>`) and
  `joxette.security.erasure-ledger-previous-keys`. Without a key a fixed derived key is used (WARN at startup):
  erasures are never blocked. A configured key that is malformed fails startup (the message names the property and the
  key id, never the secret). If the ledger row of a GDPR delete can't be written, the delete answers `503` with
  `reason: "erasure-not-recorded"` and deletes nothing: repeat it. `/health` reports `erasureLedger.unknownKeyIds` for ledger rows no configured key
  provides. Secrets never appear in `/config/runtime`, logs or `/health`.
- **Scope:** the ledger lives in the config database of the process that served the erasure. On a single-process
  deployment an erased id is never re-created by the re-route job (P3); in a cluster the guarantee is best-effort per
  node until the shared coordination state (spec 19).

**Release note (P1):** set `joxette.security.erasure-ledger-key` on every node (a malformed key now fails startup); the ledger is per process, so its
guarantee is complete on single-process deployments and best-effort per node in clusters until the shared coordination
state lands; finish the rolling upgrade promptly (erasures served by older nodes during it are not recorded); repeat
erasure requests made before or during it (idempotent: they now record the ledger entry).
```

`docs/security.md` — append:

```markdown
## Erasure ledger keys

`joxette.security.erasure-ledger-key` (`<keyId>:<base64 secret>`, key id `[a-z0-9-]{1,32}`, secret at least 32 bytes)
keys the HMAC digests of erased entity ids. Rotate by adding the new key as current and moving the old one to
`joxette.security.erasure-ledger-previous-keys`; keep a key configured as long as ledger rows carry its key id (they
can't be re-keyed: ids are not stored). Every node that serves erasures, previews or re-route jobs needs the keys.
Without a key a built-in derived key is used and a startup WARN says digests are guessable. A configured key that is
malformed (no `<keyId>:` prefix, a key id outside `[a-z0-9-]{1,32}` or `derived`, a secret that is not base64 or shorter
than 32 bytes) fails startup with a message naming the property and the key id, never the secret. Secrets never appear
in `/config/runtime`, logs or `/health` (only key ids).
```

`CLAUDE.md` — under "Important Design Notes", after "### Metadata Index", add:

```markdown
### Deletion ledger
GDPR deletes write `entity_erasures` (keyed HMAC digest, `joxette.security.erasure-ledger-key`, derived fallback with a
WARN) before taking locks; entity truncates write `entity_truncations` after the delete (`503 reason
truncation-not-recorded` on failure); rebuilds mark `known_entities_rebuilds`; each node writes `node_capabilities`.
Plain tables of the process's config database: single-process guarantee, best-effort per node in clusters. Docs:
`docs/metadata-index.md` "Deletion ledger".
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest='CassetteLifecycleServiceLedgerTest,HealthControllerErasureLedgerTest,CassetteLifecycleServiceCompactionExclusionTest,CassetteLifecycleServiceScrubTest,HealthControllerIndexTest,HealthControllerRolesTest,InstanceRegistryRolesTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS.

- [ ] **Step 5: Run the backend unit suite and regenerate OpenAPI**

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -DskipITs`
Expected: BUILD SUCCESS.

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service verify -Dit.test=SpringDocIT -Dtest=NoSuchTest -Dsurefire.failIfNoSpecifiedTests=false -Dfailsafe.failIfNoSpecifiedTests=false && git diff --stat docs/openapi.json`
Expected: BUILD SUCCESS; `HealthStatus` gains `erasureLedger`.

- [ ] **Step 6: Commit**

```bash
git add joxette-service/src/main/java/com/joxette/replay/CassetteLifecycleService.java \
  joxette-service/src/main/java/com/joxette/cluster/InstanceRegistry.java \
  joxette-service/src/main/java/com/joxette/management/HealthController.java \
  joxette-service/src/test/java/com/joxette/replay/CassetteLifecycleServiceLedgerTest.java \
  joxette-service/src/test/java/com/joxette/management/HealthControllerErasureLedgerTest.java \
  docs/metadata-index.md docs/security.md CLAUDE.md docs/openapi.json
git commit -m "Deletion ledger: record erasures before locks, truncation watermarks, rebuild markers, /health key ids

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task P1-15: UI API module for the editors

**Files:**
- Create: `ui/src/api/ruleEditor.ts`
- Test: `ui/src/api/ruleEditor.test.ts`

**Interfaces:**
- Consumes: `API_V1_BASE`, `MatcherConfig` (`ui/src/api/client.ts`); `streamTimelineApi.eventRecord`, `StreamSource`, `StreamRecord` (`ui/src/api/streamTimeline.ts`); backend contracts of P1-1..P1-12.
- Produces (exported from `ui/src/api/ruleEditor.ts`):
  - `class ApiProblem extends Error { status; body: ProblemBody | null; errorCode; reason; field }`, `isProblem(e, status?)`, `parseETag(header)`
  - Types: `ProblemBody`, `VersionedList<T> = { version: string; items: T[] }`, `FieldType`, `IndexedFieldConfig`, `IndexPlan`, `EntityMatcherEntry`, `PreviewMatcherEntry`, `PreviewFieldEntry`, `SuppliedMessage`, `PreviewRequestBody`, `PreviewConflict`, `PreviewMessageResult`, `PreviewCompare`, `PreviewSuggestion`, `PreviewResponseBody`
  - `ruleEditorApi.getEntityMatchers(type, topic)`, `.putEntityMatchers(type, topic, entries, ifMatch)`, `.getIndexPlan(topic)`, `.putIndexFields(topic, fields, ifMatch)`, `.preview(topic, body, { session, signal })`, `.record(topic, source, at: { partition, offset, timestamp }, signal)`
  - `PREVIEW_SESSION_HEADER = 'X-Joxette-Preview-Session'`

- [ ] **Step 1: Write the failing test**

```ts
import { afterEach, describe, expect, it, vi } from 'vitest'
import { ApiProblem, isProblem, parseETag, ruleEditorApi } from './ruleEditor'

function respond(status: number, body: unknown, headers: Record<string, string> = {}) {
  return new Response(body === undefined ? null : JSON.stringify(body), { status, headers: { 'Content-Type': 'application/json', ...headers } })
}

afterEach(() => vi.unstubAllGlobals())

describe('ruleEditorApi', () => {
  it.each([
    ['"abc"', 'abc'],
    ['W/"abc"', 'abc'],
    ['abc', 'abc'],
    [null, null],
  ])('parseETag(%s) = %s', (header, expected) => {
    expect(parseETag(header)).toBe(expected)
  })

  it('reads the list and its version', async () => {
    const fetchMock = vi.fn().mockResolvedValue(respond(200, { version: 'v1', matchers: [{ id: 1, ordinal: 0, idSource: 'value', idExpression: '$.a' }] }, { ETag: '"v1"' }))
    vi.stubGlobal('fetch', fetchMock)
    const r = await ruleEditorApi.getEntityMatchers('fixture', 'feed.v1')
    expect(r).toEqual({ version: 'v1', items: [{ id: 1, ordinal: 0, idSource: 'value', idExpression: '$.a' }] })
    expect(String(fetchMock.mock.calls[0][0])).toMatch(/\/v1\/entities\/fixture\/sources\/feed\.v1\/matchers$/)
  })

  it('sends If-Match quoted and takes the new version from the ETag', async () => {
    const fetchMock = vi.fn().mockResolvedValue(respond(200, [{ id: 3, ordinal: 0, idSource: 'key', idExpression: null }], { ETag: '"v2"' }))
    vi.stubGlobal('fetch', fetchMock)
    const r = await ruleEditorApi.putEntityMatchers('fixture', 'feed', [{ idSource: 'key', idExpression: null }], 'v1')
    expect(r.version).toBe('v2')
    const init = fetchMock.mock.calls[0][1] as RequestInit
    expect((init.headers as Record<string, string>)['If-Match']).toBe('"v1"')
    expect(init.method).toBe('PUT')
  })

  it('turns problem bodies into ApiProblem', async () => {
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(respond(412, {
      status: 412, errorCode: 'ERR_PRECONDITION_FAILED', currentVersion: 'v9', detail: 'changed',
    })))
    const e = await ruleEditorApi.putEntityMatchers('fixture', 'feed', [], 'v1').catch(x => x)
    expect(e).toBeInstanceOf(ApiProblem)
    expect(isProblem(e, 412)).toBe(true)
    expect((e as ApiProblem).errorCode).toBe('ERR_PRECONDITION_FAILED')
    expect((e as ApiProblem).body?.currentVersion).toBe('v9')
  })

  it('exposes the reason and the indexed field', async () => {
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(respond(400, {
      errorCode: 'ERR_VALIDATION', errors: [{ field: 'entities.fixture[1].idExpression', message: 'required' }],
    })))
    const e = (await ruleEditorApi.preview('feed', {}, { session: 's' }).catch(x => x)) as ApiProblem
    expect(e.field).toBe('entities.fixture[1].idExpression')
    expect(e.reason).toBeNull()
  })

  it('sends the preview session header', async () => {
    const fetchMock = vi.fn().mockResolvedValue(respond(200, { messages: [] }))
    vi.stubGlobal('fetch', fetchMock)
    await ruleEditorApi.preview('feed', { sample: 500, spread: 'newest' }, { session: 'abc' })
    const init = fetchMock.mock.calls[0][1] as RequestInit
    expect((init.headers as Record<string, string>)['X-Joxette-Preview-Session']).toBe('abc')
    expect(JSON.parse(init.body as string)).toEqual({ sample: 500, spread: 'newest' })
  })
})
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cd ui && pnpm vitest run src/api/ruleEditor.test.ts`
Expected: FAIL (module not found).

- [ ] **Step 3: Implement `ui/src/api/ruleEditor.ts`**

```ts
import { API_V1_BASE, type MatcherConfig } from './client'
import { streamTimelineApi, type StreamRecord, type StreamSource } from './streamTimeline'

export const PREVIEW_SESSION_HEADER = 'X-Joxette-Preview-Session'

/** An RFC 7807 problem body as `GlobalExceptionHandler` writes it (docs/error-handling.md). */
export interface ProblemBody {
  type?: string
  title?: string
  status?: number
  detail?: string
  errorCode?: string
  reason?: string
  currentVersion?: string
  errors?: { field: string; message: string }[]
}

/** A non-2xx answer with its problem body (null when the body was not JSON). */
export class ApiProblem extends Error {
  readonly status: number
  readonly body: ProblemBody | null

  constructor(status: number, body: ProblemBody | null) {
    super(body?.detail ?? `HTTP ${status}`)
    this.name = 'ApiProblem'
    this.status = status
    this.body = body
  }

  get errorCode(): string | null { return this.body?.errorCode ?? null }
  get reason(): string | null { return this.body?.reason ?? null }
  /** The first `errors[]` field, e.g. `entities.fixture[1].idExpression` or `fields[0].name`. */
  get field(): string | null { return this.body?.errors?.[0]?.field ?? null }
}

export const isProblem = (e: unknown, status?: number): e is ApiProblem =>
  e instanceof ApiProblem && (status === undefined || e.status === status)

/** `"abc"` and `W/"abc"` → `abc`. */
export function parseETag(header: string | null): string | null {
  if (header == null) return null
  let v = header.trim()
  if (v.startsWith('W/')) v = v.slice(2).trim()
  if (v.length >= 2 && v.startsWith('"') && v.endsWith('"')) v = v.slice(1, -1)
  return v === '' ? null : v
}

export interface VersionedList<T> { version: string; items: T[] }

export type FieldType = 'string' | 'long' | 'double' | 'boolean' | 'timestamp'
export interface IndexedFieldConfig { name: string; source: 'key' | 'value' | 'header'; expression: string | null; type: FieldType }
export interface IndexPlan {
  enabled: boolean
  stamp: string | null
  fields: IndexedFieldConfig[]
  entities: { type: string; matchers: MatcherConfig[] }[]
  variantShredding: boolean
  fieldsVersion?: string
  storedFields?: IndexedFieldConfig[]
}

/** One entry of `PUT …/matchers` (an `id` keeps that matcher; `messageType` omitted when unnamed). */
export interface EntityMatcherEntry { id?: number; messageType?: string; idSource: string; idExpression: string | null }

export interface PreviewMatcherEntry { id?: number; messageType?: string | null; idSource: string; idExpression: string | null }
export interface PreviewFieldEntry { name: string; source: string; expression: string | null; type: string }
export interface SuppliedMessage { key: string | null; value: string | null; headers: { key: string; value: string }[] }

export interface PreviewRequestBody {
  fields?: PreviewFieldEntry[]
  entities?: Record<string, PreviewMatcherEntry[]>
  messageTypes?: { id?: number; messageType?: string | null; labelFrom: string; idSource: string; idExpression: string | null }[]
  messages?: SuppliedMessage[]
  from?: string
  to?: string
  sample?: number
  spread?: 'newest' | 'even'
  sampleId?: string
  compare?: boolean
  suggest?: { type?: string; kind?: 'messageType' }
}

export interface PreviewConflict { type: string; winnerOrdinal: number; winnerId: string; ordinal: number; id: string }

export interface PreviewMessageResult {
  partition: number
  offset: number
  timestamp: string
  entities: Record<string, string>
  matched: Record<string, number>
  fields: Record<string, unknown>
  skipped: string[]
  conflicts: PreviewConflict[]
  indexFailed: boolean
  winners?: Record<string, number>
  stored?: { messageType: string | null; entities?: Record<string, string[]> | null } | null
  storedIn?: string | null
  /** P2: the draft tagging rules' label and the deciding rule's position. */
  messageType?: string | null
  messageTypeOrdinal?: number | null
  /** P2: why each skipped field was skipped. */
  fieldIssues?: Record<string, 'coerced' | 'invalid' | 'non_scalar' | 'too_long' | 'duplicate_key'>
}

export interface PreviewCompare { status: 'ok' | 'timeout' | 'unavailable'; perType: Record<string, { changed: number; gained: number; lost: number }> }

export interface PreviewSuggestion {
  source: 'key' | 'value' | 'header'
  expression: string | null
  group: string
  groupSize: number
  present: number
  distinct: number
  agreesWith?: { ordinal: number; agreeing: number; compared: number } | null
  nameHint: boolean
  /** P2 discriminators. */
  labelFrom?: 'value' | 'firstKey' | null
  purity?: number | null
  entropy?: number | null
}

export interface PreviewResponseBody {
  stamp: string | null
  messages: PreviewMessageResult[]
  matcherHits: { type: string; ordinal: number; hits: number }[]
  fieldSkips: Record<string, number>
  truncated: boolean
  truncatedReason: 'time' | 'bytes' | null
  indexEnabled: boolean
  currentPlanUsable: boolean
  conflictCheck: string
  warnings: { field: string; reason: string }[]
  windowTotal?: number | null
  sampleId?: string | null
  sampledFrom?: 'general' | 'entity' | null
  sampledAt?: string | null
  compare?: PreviewCompare | null
  suggestions?: PreviewSuggestion[]
  suggestionsTruncated?: boolean
  /** P2: wins per tagging rule position. */
  typeHits?: { ordinal: number; hits: number }[]
}

interface Sent<T> { data: T; etag: string | null }

async function send<T>(path: string, init: RequestInit & { ifMatch?: string | null } = {}): Promise<Sent<T>> {
  const { ifMatch, headers: extra, ...rest } = init
  const headers: Record<string, string> = { Accept: 'application/json' }
  if (rest.body !== undefined) headers['Content-Type'] = 'application/json'
  if (ifMatch) headers['If-Match'] = `"${ifMatch}"`
  Object.assign(headers, extra as Record<string, string> | undefined)
  const res = await fetch(`${API_V1_BASE}${path}`, { ...rest, headers })
  if (!res.ok) {
    let body: ProblemBody | null = null
    try {
      body = (await res.json()) as ProblemBody
    } catch {
      body = null
    }
    throw new ApiProblem(res.status, body)
  }
  const etag = parseETag(res.headers.get('ETag'))
  if (res.status === 204) return { data: undefined as T, etag }
  return { data: (await res.json()) as T, etag }
}

const enc = encodeURIComponent

export const ruleEditorApi = {
  async getEntityMatchers(type: string, topic: string): Promise<VersionedList<MatcherConfig>> {
    const r = await send<{ version: string; matchers: MatcherConfig[] }>(`/entities/${enc(type)}/sources/${enc(topic)}/matchers`)
    return { version: r.data.version, items: r.data.matchers }
  },

  async putEntityMatchers(type: string, topic: string, entries: EntityMatcherEntry[], ifMatch: string | null): Promise<VersionedList<MatcherConfig>> {
    const r = await send<MatcherConfig[]>(`/entities/${enc(type)}/sources/${enc(topic)}/matchers`,
      { method: 'PUT', body: JSON.stringify(entries), ifMatch })
    return { version: r.etag ?? '', items: r.data }
  },

  async getIndexPlan(topic: string): Promise<IndexPlan> {
    return (await send<IndexPlan>(`/topics/${enc(topic)}/index`)).data
  },

  async putIndexFields(topic: string, fields: PreviewFieldEntry[], ifMatch: string | null): Promise<VersionedList<IndexedFieldConfig>> {
    const r = await send<IndexedFieldConfig[]>(`/topics/${enc(topic)}/index/fields`, { method: 'PUT', body: JSON.stringify(fields), ifMatch })
    return { version: r.etag ?? '', items: r.data }
  },

  async preview(topic: string, body: PreviewRequestBody, opts: { session: string; signal?: AbortSignal }): Promise<PreviewResponseBody> {
    const r = await send<PreviewResponseBody>(`/topics/${enc(topic)}/index/preview`, {
      method: 'POST', body: JSON.stringify(body), headers: { [PREVIEW_SESSION_HEADER]: opts.session }, signal: opts.signal,
    })
    return r.data
  },

  /** One sampled message's value and headers from `/timeline/record` (the timeline's record pool). */
  record(topic: string, source: StreamSource, at: { partition: number; offset: number; timestamp: string },
    signal?: AbortSignal): Promise<StreamRecord | null> {
    return streamTimelineApi.eventRecord({
      topic, partition: at.partition, offset: at.offset, timestamp: at.timestamp, recordedAt: at.timestamp, key: null,
      messageType: null, lane: '', colour: null, entity: null, preview: null,
    }, source, signal)
  },
}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `cd ui && pnpm vitest run src/api/ruleEditor.test.ts`
Expected: PASS (9 tests).

- [ ] **Step 5: Commit**

```bash
git add ui/src/api/ruleEditor.ts ui/src/api/ruleEditor.test.ts
git commit -m "UI: rule editor API module with typed problem errors and list versions

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task P1-16: Draft model, rule kinds and client validation

**Files:**
- Create: `ui/src/lib/ruleDraft.ts`
- Create: `ui/src/lib/ruleKinds.ts`
- Test: `ui/src/lib/ruleDraft.test.ts`
- Test: `ui/src/lib/ruleKinds.test.ts`

**Interfaces:**
- Consumes: `MatcherConfig` (client.ts), `EntityMatcherEntry`, `PreviewRequestBody` (P1-15).
- Produces:
  - `ruleDraft.ts`: types `RuleSource`, `FieldType`, `LabelFrom`, `DraftRule`, `Draft`, `NewRule`, `RulePatch`, `DraftAction`; `newKey()`, `newDraft(baseVersion, base)`, `draftReducer(d, a)`, `sameRule(a, b)`, `isDirty(d)`, `rowMarker(d, r)`, `removedRules(d)`, `changeCount(d)`, `isRenameOnly(d)`, `renames(d)`, `rebaseOnto(d, version, theirs)`, `draftStorageKey(kind, topic, scope?)`, `saveDraft`, `loadDraft`, `clearDraft`.
  - `ruleKinds.ts`: `RuleKindId`, `RuleIssue`, `RuleKind`, `HEADER_NAME`, `entityMatcherKind(type: string): RuleKind`, `issuesFor(issues, key)`.

- [ ] **Step 1: Write the failing tests**

`ui/src/lib/ruleDraft.test.ts`:

```ts
import { beforeEach, describe, expect, it } from 'vitest'
import {
  changeCount, clearDraft, draftReducer, draftStorageKey, isDirty, isRenameOnly, loadDraft, newDraft, rebaseOnto,
  removedRules, renames, rowMarker, saveDraft, type Draft, type DraftRule,
} from './ruleDraft'

const stored = (id: number, name: string | null, expression: string): DraftRule =>
  ({ key: `id:${id}`, id, name, source: 'value', expression, origin: 'stored' })

const base = [stored(1, 'marketSet', '$.marketSet.fixtureId'), stored(2, null, '$.resultSet.fixtureId'), stored(3, 'fixture', '$.id')]
const d0: Draft = newDraft('v1', base)

describe('draftReducer', () => {
  it.each([
    ['add appends', { type: 'add', rule: { name: null, source: 'header', expression: 'x-id' }, key: 'n1' } as const, ['id:1', 'id:2', 'id:3', 'n1']],
    ['add inserts at a position', { type: 'add', rule: { name: null, source: 'key', expression: null }, at: 0, key: 'n1' } as const, ['n1', 'id:1', 'id:2', 'id:3']],
    ['delete removes', { type: 'delete', key: 'id:2' } as const, ['id:1', 'id:3']],
    ['move to an index', { type: 'move', key: 'id:3', to: 0 } as const, ['id:3', 'id:1', 'id:2']],
    ['move past the end clamps', { type: 'move', key: 'id:1', to: 9 } as const, ['id:2', 'id:3', 'id:1']],
  ])('%s', (_name, action, keys) => {
    expect(draftReducer(d0, action).rules.map(r => r.key)).toEqual(keys)
  })

  it('an edit back to the stored values is not dirty', () => {
    const edited = draftReducer(d0, { type: 'edit', key: 'id:1', patch: { name: 'other' } })
    expect(isDirty(edited)).toBe(true)
    expect(rowMarker(edited, edited.rules[0])).toBe('edited')
    const reverted = draftReducer(edited, { type: 'edit', key: 'id:1', patch: { name: 'marketSet' } })
    expect(isDirty(reverted)).toBe(false)
  })

  it('an empty name equals no name', () => {
    expect(isDirty(draftReducer(d0, { type: 'edit', key: 'id:2', patch: { name: '' } }))).toBe(false)
  })

  it('undo of a delete keeps the id and the position', () => {
    const deleted = draftReducer(d0, { type: 'delete', key: 'id:2' })
    expect(removedRules(deleted).map(r => r.id)).toEqual([2])
    const undone = draftReducer(deleted, { type: 'undoDelete', key: 'id:2' })
    expect(undone.rules.map(r => r.id)).toEqual([1, 2, 3])
    expect(isDirty(undone)).toBe(false)
  })

  it('re-adding a deleted expression creates a rule without an id', () => {
    const d = draftReducer(draftReducer(d0, { type: 'delete', key: 'id:2' }),
      { type: 'add', rule: { name: null, source: 'value', expression: '$.resultSet.fixtureId' }, key: 'n1' })
    expect(d.rules.at(-1)).toMatchObject({ key: 'n1', origin: 'added' })
    expect(d.rules.at(-1)?.id).toBeUndefined()
    expect(changeCount(d)).toBe(2)
  })

  it('marks moved rows', () => {
    const moved = draftReducer(d0, { type: 'move', key: 'id:3', to: 0 })
    expect(moved.rules.map(r => rowMarker(moved, r))).toEqual(['moved', 'moved', 'moved'])
    const inserted = draftReducer(d0, { type: 'add', rule: { name: null, source: 'key', expression: null }, at: 0, key: 'n' })
    expect(inserted.rules.map(r => rowMarker(inserted, r))).toEqual(['added', null, null, null])
  })

  it('discard restores the base', () => {
    const d = draftReducer(draftReducer(d0, { type: 'delete', key: 'id:1' }), { type: 'discard' })
    expect(d.rules).toEqual(base)
  })

  it('detects a rename-only draft', () => {
    const renamed = draftReducer(d0, { type: 'edit', key: 'id:1', patch: { name: 'marketSet v2' } })
    expect(isRenameOnly(renamed)).toBe(true)
    expect(renames(renamed)).toEqual([{ from: 'marketSet', to: 'marketSet v2', position: 1 }])
    expect(isRenameOnly(draftReducer(renamed, { type: 'move', key: 'id:3', to: 0 }))).toBe(false)
    expect(isRenameOnly(d0)).toBe(false)
  })
})

describe('rebaseOnto (412 Keep mine / Review)', () => {
  it('rules whose stored id is gone are re-created without an id', () => {
    const mine = draftReducer(d0, { type: 'edit', key: 'id:2', patch: { name: 'resultSet' } })
    const theirs = [stored(1, 'marketSet', '$.marketSet.fixtureId'), stored(3, 'fixture', '$.id'), stored(4, null, '$.new')]
    const { draft, recreated } = rebaseOnto(mine, 'v2', theirs)
    expect(draft.baseVersion).toBe('v2')
    expect(recreated.map(r => r.name)).toEqual(['resultSet'])
    expect(draft.rules[1]).toMatchObject({ origin: 'added', name: 'resultSet' })
    expect(draft.rules[1].id).toBeUndefined()
    expect(draft.rules[0].key).toBe('id:1')
  })
})

describe('session storage', () => {
  beforeEach(() => sessionStorage.clear())

  it('round-trips a draft under its key', () => {
    const key = draftStorageKey('entity', 'feed', 'fixture')
    expect(key).toBe('joxette:rule-draft:entity:feed:fixture')
    expect(draftStorageKey('tagging', 'feed')).toBe('joxette:rule-draft:tagging:feed')
    saveDraft(key, d0)
    expect(loadDraft(key)).toEqual(d0)
    clearDraft(key)
    expect(loadDraft(key)).toBeNull()
  })

  it('ignores a malformed entry', () => {
    sessionStorage.setItem('k', '{"baseVersion":1}')
    expect(loadDraft('k')).toBeNull()
  })
})
```

Add `// @vitest-environment jsdom` as the first line of `ruleDraft.test.ts` (it uses `sessionStorage`).

`ui/src/lib/ruleKinds.test.ts`:

```ts
import { describe, expect, it } from 'vitest'
import { entityMatcherKind, issuesFor } from './ruleKinds'
import type { DraftRule } from './ruleDraft'

const kind = entityMatcherKind('fixture')
const rule = (key: string, source: DraftRule['source'], expression: string | null, name: string | null = null, id?: number): DraftRule =>
  ({ key, id, name, source, expression, origin: id == null ? 'added' : 'stored' })

describe('entityMatcherKind', () => {
  it('maps stored matchers to draft rules with stable keys', () => {
    expect(kind.fromStored([{ id: 7, ordinal: 0, messageType: 'marketSet', idSource: 'value', idExpression: '$.a' }]))
      .toEqual([{ key: 'id:7', id: 7, name: 'marketSet', source: 'value', expression: '$.a', origin: 'stored' }])
  })

  it('sends ids for stored rules and omits an empty name', () => {
    expect(kind.toEntries([rule('id:7', 'value', '$.a', 'marketSet', 7), rule('n', 'header', 'x-id', '  ')]))
      .toEqual([{ id: 7, messageType: 'marketSet', idSource: 'value', idExpression: '$.a' }, { idSource: 'header', idExpression: 'x-id' }])
  })

  it('labels unnamed matchers by position', () => {
    expect(kind.label(rule('a', 'key', null), 2)).toBe('#3')
    expect(kind.label(rule('a', 'key', null, 'byKey'), 2)).toBe('byKey')
  })

  it('builds the preview candidate for its type', () => {
    expect(kind.candidate([rule('id:7', 'value', '$.a', null, 7)])).toEqual({
      entities: { fixture: [{ id: 7, messageType: null, idSource: 'value', idExpression: '$.a' }] },
    })
  })

  it.each([
    ['an expression is required for value', [rule('a', 'value', '  ')], 'a', 'expression'],
    ['an expression is required for header', [rule('a', 'header', null)], 'a', 'expression'],
    ['an exact duplicate is never reached', [rule('a', 'value', '$.x'), rule('b', 'value', ' $.x ')], 'b', 'expression'],
    ['the key twice is a duplicate', [rule('a', 'key', null), rule('b', 'key', null)], 'b', 'expression'],
  ])('%s', (_name, rules, key, field) => {
    const issues = issuesFor(kind.validate(rules), key)
    expect(issues.some(i => i.field === field && i.severity === 'error')).toBe(true)
  })

  it('names the first rule in the duplicate message', () => {
    const issues = kind.validate([rule('a', 'value', '$.x'), rule('b', 'value', '$.x')])
    expect(issuesFor(issues, 'b')[0].message).toBe('never reached: same as #1')
  })

  it('marks Jayway expressions beyond simple paths as sampled for conflicts', () => {
    const issues = issuesFor(kind.validate([rule('a', 'value', '$..fixtureId')]), 'a')
    expect(issues).toEqual([{ key: 'a', field: 'expression', severity: 'warning',
      message: 'checked for conflicts on 1 in conflict-sample-every messages at ingest (joxette.index.conflict-sample-every)' }])
  })

  it('refuses more than 32 matchers', () => {
    const many = Array.from({ length: 33 }, (_, i) => rule(`k${i}`, 'value', `$.f${i}`))
    expect(kind.validate(many).some(i => i.field === 'list')).toBe(true)
  })
})
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd ui && pnpm vitest run src/lib/ruleDraft.test.ts src/lib/ruleKinds.test.ts`
Expected: FAIL (modules not found).

- [ ] **Step 3: Implement**

`ui/src/lib/ruleDraft.ts`:

```ts
import type { FieldType } from '../api/ruleEditor'

/** Spec 5.2: the editor's client-side draft of one ordered rule list, as pure data and a reducer. */
export type RuleSource = 'key' | 'value' | 'header'
/** Declared once, in the API module; re-exported for the editor code. */
export type { FieldType }
export type LabelFrom = 'literal' | 'value' | 'firstKey'

export interface DraftRule {
  /** Client-only stable key: `id:<id>` / `name:<name>` for stored rules, a random one for added rules. */
  key: string
  /** Stored id; absent for a rule added in this draft (indexed fields: none, the name is the identity). */
  id?: number
  /** Entity matcher Name / tagging label / field name. */
  name: string | null
  labelFrom?: LabelFrom
  source: RuleSource
  expression: string | null
  type?: FieldType
  origin: 'stored' | 'added'
}

export interface Draft { baseVersion: string; base: DraftRule[]; rules: DraftRule[] }

export type NewRule = Omit<DraftRule, 'key' | 'origin' | 'id'>
export type RulePatch = Partial<Pick<DraftRule, 'name' | 'labelFrom' | 'source' | 'expression' | 'type'>>

export type DraftAction =
  | { type: 'add'; rule: NewRule; at?: number; key?: string }
  | { type: 'edit'; key: string; patch: RulePatch }
  | { type: 'delete'; key: string }
  | { type: 'undoDelete'; key: string }
  | { type: 'move'; key: string; to: number }
  | { type: 'discard' }
  /** After a save or "Load theirs": the stored list becomes base and draft. */
  | { type: 'reset'; baseVersion: string; base: DraftRule[] }
  /** "Review" / "Keep mine": a new base, the draft kept (see rebaseOnto). */
  | { type: 'replace'; draft: Draft }

let counter = 0
export function newKey(): string {
  if (typeof crypto !== 'undefined' && typeof crypto.randomUUID === 'function') return crypto.randomUUID()
  counter += 1
  return `k${counter}`
}

export const newDraft = (baseVersion: string, base: DraftRule[]): Draft => ({ baseVersion, base, rules: base })

const clamp = (n: number, lo: number, hi: number) => Math.max(lo, Math.min(hi, n))
const norm = (s: string | null | undefined): string | null => (s == null || s.trim() === '' ? null : s.trim())
const expr = (r: DraftRule): string | null => (r.source === 'key' ? null : norm(r.expression))

/** Same stored values: names compare trimmed (empty = none), expressions trimmed, key rules ignore the expression. */
export function sameRule(a: DraftRule, b: DraftRule): boolean {
  return norm(a.name) === norm(b.name) && (a.labelFrom ?? 'literal') === (b.labelFrom ?? 'literal') && a.source === b.source
    && expr(a) === expr(b) && (a.type ?? null) === (b.type ?? null)
}

export function draftReducer(d: Draft, a: DraftAction): Draft {
  switch (a.type) {
    case 'add': {
      const rule: DraftRule = { ...a.rule, key: a.key ?? newKey(), origin: 'added' }
      const rules = [...d.rules]
      rules.splice(a.at == null ? rules.length : clamp(a.at, 0, rules.length), 0, rule)
      return { ...d, rules }
    }
    case 'edit':
      return { ...d, rules: d.rules.map(r => (r.key === a.key ? { ...r, ...a.patch } : r)) }
    case 'delete':
      return { ...d, rules: d.rules.filter(r => r.key !== a.key) }
    case 'undoDelete': {
      if (d.rules.some(r => r.key === a.key)) return d
      const i = d.base.findIndex(r => r.key === a.key)
      if (i < 0) return d
      const rules = [...d.rules]
      rules.splice(Math.min(i, rules.length), 0, d.base[i])
      return { ...d, rules }
    }
    case 'move': {
      const from = d.rules.findIndex(r => r.key === a.key)
      if (from < 0) return d
      const to = clamp(a.to, 0, d.rules.length - 1)
      if (to === from) return d
      const rules = [...d.rules]
      const [moved] = rules.splice(from, 1)
      rules.splice(to, 0, moved)
      return { ...d, rules }
    }
    case 'discard':
      return { ...d, rules: d.base }
    case 'reset':
      return newDraft(a.baseVersion, a.base)
    case 'replace':
      return a.draft
  }
}

export function isDirty(d: Draft): boolean {
  return d.rules.length !== d.base.length || d.rules.some((r, i) => r.key !== d.base[i].key || !sameRule(r, d.base[i]))
}

/** added / edited / moved (relative order of the stored rules changed) or null. */
export function rowMarker(d: Draft, r: DraftRule): 'added' | 'edited' | 'moved' | null {
  const b = d.base.find(x => x.key === r.key)
  if (r.origin === 'added' || !b) return 'added'
  if (!sameRule(r, b)) return 'edited'
  const kept = d.rules.filter(x => x.origin === 'stored').map(x => x.key)
  const baseKept = d.base.filter(x => kept.includes(x.key)).map(x => x.key)
  return kept.indexOf(r.key) !== baseKept.indexOf(r.key) ? 'moved' : null
}

export const removedRules = (d: Draft): DraftRule[] => d.base.filter(b => !d.rules.some(r => r.key === b.key))

export function changeCount(d: Draft): number {
  return d.rules.filter(r => rowMarker(d, r) !== null).length + removedRules(d).length
}

/** Spec 8: only names changed (same rules, same order): no routing change, a one-line confirmation. */
export function isRenameOnly(d: Draft): boolean {
  if (d.rules.length !== d.base.length || !isDirty(d)) return false
  return d.rules.every((r, i) => r.key === d.base[i].key && sameRule({ ...r, name: d.base[i].name }, d.base[i]))
}

export function renames(d: Draft): { from: string | null; to: string | null; position: number }[] {
  const out: { from: string | null; to: string | null; position: number }[] = []
  d.rules.forEach((r, i) => {
    const b = d.base.find(x => x.key === r.key)
    if (b && norm(b.name) !== norm(r.name)) out.push({ from: norm(b.name), to: norm(r.name), position: i + 1 })
  })
  return out
}

/** Keeps the draft on their list: stored rules whose key is gone from theirs are sent again without an id. */
export function rebaseOnto(d: Draft, baseVersion: string, theirs: DraftRule[]): { draft: Draft; recreated: DraftRule[] } {
  const theirKeys = new Set(theirs.map(r => r.key))
  const recreated: DraftRule[] = []
  const rules = d.rules.map(r => {
    if (r.origin !== 'stored' || theirKeys.has(r.key)) return r
    const again: DraftRule = { ...r, id: undefined, key: newKey(), origin: 'added' }
    recreated.push(again)
    return again
  })
  return { draft: { baseVersion, base: theirs, rules }, recreated }
}

export const draftStorageKey = (kind: string, topic: string, scope?: string): string =>
  `joxette:rule-draft:${kind}:${topic}${scope ? `:${scope}` : ''}`

export function saveDraft(key: string, d: Draft): void {
  try {
    sessionStorage.setItem(key, JSON.stringify(d))
  } catch {
    // storage full or unavailable: the draft lives in memory only
  }
}

export function loadDraft(key: string): Draft | null {
  try {
    const raw = sessionStorage.getItem(key)
    if (!raw) return null
    const d = JSON.parse(raw) as Draft
    if (typeof d.baseVersion !== 'string' || !Array.isArray(d.base) || !Array.isArray(d.rules)) return null
    return d
  } catch {
    return null
  }
}

export function clearDraft(key: string): void {
  try {
    sessionStorage.removeItem(key)
  } catch {
    // nothing stored
  }
}
```

`ui/src/lib/ruleKinds.ts`:

```ts
import type { MatcherConfig } from '../api/client'
import type { EntityMatcherEntry, PreviewRequestBody } from '../api/ruleEditor'
import type { DraftRule, RuleSource } from './ruleDraft'

export type RuleKindId = 'entity' | 'tagging' | 'fields'

export interface RuleIssue {
  key: string
  field: 'name' | 'source' | 'expression' | 'type' | 'labelFrom' | 'list'
  message: string
  severity: 'error' | 'warning'
}

/** Spec 5.1: what differs between the three rule lists; the editor, list and preview are generic over it. */
export interface RuleKind {
  id: RuleKindId
  noun: string
  nounPlural: string
  cap: number
  /** The editor's own preview candidate is exactly its list. */
  candidate(rules: DraftRule[]): Partial<PreviewRequestBody>
  fromStored(stored: unknown[]): DraftRule[]
  toEntries(rules: DraftRule[]): unknown[]
  label(rule: DraftRule, index: number): string
  validate(rules: DraftRule[]): RuleIssue[]
}

export const HEADER_NAME = /^[A-Za-z0-9._-]{1,128}$/
export const SOURCES: RuleSource[] = ['value', 'header', 'key']

const trimmed = (s: string | null | undefined): string | null => (s == null || s.trim() === '' ? null : s.trim())

export const issuesFor = (issues: RuleIssue[], key: string): RuleIssue[] => issues.filter(i => i.key === key)

/** Expression presence, duplicates ("never reached: same as #n") and the cap, shared by matchers and tagging rules. */
export function validateOrdered(rules: DraftRule[], cap: number, noun: string, identity: (r: DraftRule) => string): RuleIssue[] {
  const issues: RuleIssue[] = []
  if (rules.length > cap) {
    issues.push({ key: '', field: 'list', message: `at most ${cap} ${noun}s`, severity: 'error' })
  }
  const first = new Map<string, number>()
  rules.forEach((r, i) => {
    if (r.source !== 'key' && trimmed(r.expression) == null && r.labelFrom !== 'firstKey') {
      issues.push({ key: r.key, field: 'expression', message: `an expression is required for source ${r.source}`, severity: 'error' })
      return
    }
    if (r.source === 'header' && !HEADER_NAME.test(trimmed(r.expression) ?? '')) {
      issues.push({ key: r.key, field: 'expression', message: 'header names are usually [A-Za-z0-9._-]{1,128}', severity: 'warning' })
    }
    const id = identity(r)
    const seen = first.get(id)
    if (seen != null) {
      issues.push({ key: r.key, field: 'expression', message: `never reached: same as #${seen + 1}`, severity: 'error' })
    } else {
      first.set(id, i)
    }
  })
  return issues
}

const matcherIdentity = (r: DraftRule) => `${r.source}\u0000${r.source === 'key' ? '' : trimmed(r.expression) ?? ''}`

/** Entity matchers of one (type, topic) pair; `type` is the editor's entity type. */
export function entityMatcherKind(type: string): RuleKind {
  return {
    id: 'entity',
    noun: 'matcher',
    nounPlural: 'matchers',
    cap: 32,
    candidate: rules => ({
      entities: {
        [type]: rules.map(r => ({
          ...(r.id != null ? { id: r.id } : {}),
          messageType: trimmed(r.name),
          idSource: r.source,
          idExpression: r.source === 'key' ? r.expression : trimmed(r.expression),
        })),
      },
    }),
    fromStored: stored => (stored as MatcherConfig[]).map(m => ({
      key: `id:${m.id}`,
      id: m.id,
      name: m.messageType ?? null,
      source: m.idSource as RuleSource,
      expression: m.idExpression ?? null,
      origin: 'stored' as const,
    })),
    toEntries: rules => rules.map((r): EntityMatcherEntry => {
      const name = trimmed(r.name)
      return {
        ...(r.id != null ? { id: r.id } : {}),
        ...(name ? { messageType: name } : {}),
        idSource: r.source,
        idExpression: r.source === 'key' ? r.expression : trimmed(r.expression),
      }
    }),
    label: (r, i) => trimmed(r.name) ?? `#${i + 1}`,
    validate: rules => {
      const issues = validateOrdered(rules, 32, 'matcher', matcherIdentity)
      for (const r of rules) {
        const e = r.source === 'value' ? trimmed(r.expression) : null
        if (e && /\.\.|\*|\?\(|,/.test(e)) {
          issues.push({ key: r.key, field: 'expression', severity: 'warning',
            message: 'checked for conflicts on 1 in conflict-sample-every messages at ingest (joxette.index.conflict-sample-every)' })
        }
      }
      return issues
    },
  }
}
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `cd ui && pnpm vitest run src/lib/ruleDraft.test.ts src/lib/ruleKinds.test.ts`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add ui/src/lib/ruleDraft.ts ui/src/lib/ruleDraft.test.ts ui/src/lib/ruleKinds.ts ui/src/lib/ruleKinds.test.ts
git commit -m "UI: rule draft reducer, rule kinds and client validation

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task P1-17: Picking expressions — paths, field suggestions, type and name proposals

**Files:**
- Create: `ui/src/lib/rulePaths.ts`
- Test: `ui/src/lib/rulePaths.test.ts`

**Interfaces:**
- Consumes: `JsonLine` (`ui/src/components/stream/streamJsonLines.ts`), `FieldType` (P1-16).
- Produces: `SEGMENT`, `FIELD_PATH_MAX_STEPS = 6`, `JSON_PATH` (the timeline allowlist), `jaywayPath(path)`, `fieldPathOf(line)`, `pathSteps(expr)`, `normaliseFieldSuggestions(paths, mode: 'jayway' | 'field')`, `proposeFieldType(value)`, `proposeFieldName(path, taken)`, `decodePeekedValue(value, encoding)`.

- [ ] **Step 1: Write the failing test**

```ts
import { describe, expect, it } from 'vitest'
import {
  decodePeekedValue, fieldPathOf, jaywayPath, normaliseFieldSuggestions, pathSteps, proposeFieldName, proposeFieldType,
} from './rulePaths'
import type { JsonLine } from '../components/stream/streamJsonLines'

const line = (path: (string | number)[], jsonPath: string | null): JsonLine =>
  ({ indent: 0, kind: 's', text: '"x"', suffix: '', path, jsonPath, clickable: jsonPath !== null })

describe('rulePaths', () => {
  it.each([
    [['coverage', 'fixtureId'], '$.coverage.fixtureId'],
    [['ids', 0], '$.ids[0]'],
    [['order id', 'x'], "$['order id'].x"],
    [["it's", 'a\\b'], "$['it\\'s']['a\\\\b']"],
    [['9lives'], "$['9lives']"],
  ])('jaywayPath(%j) = %s', (path, expected) => {
    expect(jaywayPath(path)).toBe(expected)
  })

  it.each([
    ['$.a.b[0]', 3],
    ['$.a', 1],
    ['$', 0],
  ])('pathSteps(%s) = %i', (expr, n) => {
    expect(pathSteps(expr)).toBe(n)
  })

  it('offers only allowlisted paths of at most 6 steps for indexed fields', () => {
    expect(fieldPathOf(line(['a', 'b'], '$.a.b'))).toBe('$.a.b')
    expect(fieldPathOf(line(['a b'], null))).toBeNull()
    expect(fieldPathOf(line(['a', 'b', 'c', 'd', 'e', 'f', 'g'], '$.a.b.c.d.e.f.g'))).toBeNull()
  })

  it('normalises the field suggestions endpoint', () => {
    const raw = ['$.key', '$.headers', '$.topic', '$.value.a', '$.value.a.b[0]', '$.value.bad key', '$.partition',
      '$.value.a.b.c.d.e.f.g']
    expect(normaliseFieldSuggestions(raw, 'jayway')).toEqual(['$.a', '$.a.b[0]', '$.a.b.c.d.e.f.g'])
    expect(normaliseFieldSuggestions(raw, 'field')).toEqual(['$.a', '$.a.b[0]'])
  })

  it.each([
    [42, 'long'],
    [4.5, 'double'],
    [true, 'boolean'],
    ['2026-12-07T10:00:00+01:00', 'timestamp'],
    ['2026-12-07T10:00:00Z', 'timestamp'],
    ['2026-12-07', 'string'],
    ['abc', 'string'],
  ] as const)('proposeFieldType(%j) = %s', (value, type) => {
    expect(proposeFieldType(value)).toBe(type)
  })

  it.each([
    [['coverage', 'fixtureId'], [], 'fixtureId'],
    [['fixture_id'], [], 'fixtureId'],
    [['Status'], ['status'], 'status2'],
    [['items', 0], [], 'items'],
    [['9'], [], 'f9'],
  ])('proposeFieldName(%j, %j) = %s', (path, taken, name) => {
    expect(proposeFieldName(path, taken)).toBe(name)
  })

  it('decodes peeked values: utf8 as is, base64 when it is UTF-8, else binary', () => {
    expect(decodePeekedValue('{"a":1}', 'utf8')).toEqual({ value: '{"a":1}', binary: false })
    expect(decodePeekedValue(btoa('{"a":1}'), 'base64')).toEqual({ value: '{"a":1}', binary: false })
    expect(decodePeekedValue(btoa(String.fromCharCode(0xff, 0xfe, 0x00)), 'base64')).toEqual({ value: null, binary: true })
  })
})
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cd ui && pnpm vitest run src/lib/rulePaths.test.ts`
Expected: FAIL (module not found).

- [ ] **Step 3: Implement `ui/src/lib/rulePaths.ts`**

```ts
import type { JsonLine } from '../components/stream/streamJsonLines'
import type { FieldType } from './ruleDraft'

/** A key usable in dot notation: the server's StreamLimits.SEGMENT. */
export const SEGMENT = /^[A-Za-z_][A-Za-z0-9_-]{0,63}$/
/** The timeline's JSON path allowlist (also FieldPath's syntax), as in streamUrlState.ts. */
export const JSON_PATH = /^\$(\.[A-Za-z_][A-Za-z0-9_-]{0,63}|\[[0-9]{1,4}\]){1,16}$/
export const FIELD_PATH_MAX_STEPS = 6
const ISO_WITH_OFFSET = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(:\d{2}(\.\d+)?)?(Z|[+-]\d{2}:?\d{2})$/
const FIELD_NAME = /^[a-z][a-zA-Z0-9_]{0,62}$/
const ENVELOPE = new Set(['$.key', '$.headers', '$.topic', '$.partition', '$.offset', '$.timestamp'])

/** Jayway JSONPath for a JSON line's path: dot notation where every key is a SEGMENT, brackets (escaped) otherwise. */
export function jaywayPath(path: (string | number)[]): string {
  let out = '$'
  for (const step of path) {
    if (typeof step === 'number') out += `[${step}]`
    else if (SEGMENT.test(step)) out += `.${step}`
    else out += `['${step.replace(/\\/g, '\\\\').replace(/'/g, "\\'")}']`
  }
  return out
}

/** Steps of a `$.a.b[0]` path. */
export function pathSteps(expr: string): number {
  return (expr.match(/\.[^.[\]]+|\[\d+\]/g) ?? []).length
}

/** The indexed-field expression of a line: the allowlisted path of at most 6 steps, else null (not offered). */
export function fieldPathOf(line: JsonLine): string | null {
  if (!line.jsonPath || !JSON_PATH.test(line.jsonPath)) return null
  return pathSteps(line.jsonPath) <= FIELD_PATH_MAX_STEPS ? line.jsonPath : null
}

/**
 * `GET …/fields` answers `$.value.<path>` and envelope paths: keep value paths only, strip `$.value`, keep the
 * allowlisted ones (and ≤ 6 steps for indexed fields).
 */
export function normaliseFieldSuggestions(paths: string[], mode: 'jayway' | 'field'): string[] {
  const out: string[] = []
  for (const p of paths) {
    if (ENVELOPE.has(p) || !p.startsWith('$.value.') && !p.startsWith('$.value[')) continue
    const stripped = `$${p.slice('$.value'.length)}`
    if (!JSON_PATH.test(stripped)) continue
    if (mode === 'field' && pathSteps(stripped) > FIELD_PATH_MAX_STEPS) continue
    if (!out.includes(stripped)) out.push(stripped)
  }
  return out
}

/** Spec 6.1: integer → long, other number → double, true/false → boolean, ISO-8601 with offset → timestamp, else string. */
export function proposeFieldType(value: unknown): FieldType {
  if (typeof value === 'number') return Number.isInteger(value) ? 'long' : 'double'
  if (typeof value === 'boolean') return 'boolean'
  if (typeof value === 'string' && ISO_WITH_OFFSET.test(value)) return 'timestamp'
  return 'string'
}

/** Lower-camel name from the last key of the path, made valid and unique (case-insensitively) with a numeric suffix. */
export function proposeFieldName(path: (string | number)[], taken: string[]): string {
  const last = [...path].reverse().find((s): s is string => typeof s === 'string') ?? 'field'
  const words = last.split(/[^A-Za-z0-9]+/).filter(Boolean)
  let name = words.map((w, i) => (i === 0 ? w.charAt(0).toLowerCase() + w.slice(1) : w.charAt(0).toUpperCase() + w.slice(1))).join('')
  if (!/^[a-z]/.test(name)) name = `f${name}`
  name = name.slice(0, 63)
  if (!FIELD_NAME.test(name)) name = 'field'
  const lower = new Set(taken.map(t => t.toLowerCase()))
  if (!lower.has(name.toLowerCase())) return name
  for (let n = 2; ; n++) {
    const candidate = `${name.slice(0, 63 - String(n).length)}${n}`
    if (!lower.has(candidate.toLowerCase())) return candidate
  }
}

/** Spec 3.3: a peeked value is sent as text: utf8 as is; base64 decoded when the bytes are valid UTF-8, else omitted. */
export function decodePeekedValue(value: string, encoding: 'utf8' | 'base64'): { value: string | null; binary: boolean } {
  if (encoding === 'utf8') return { value, binary: false }
  try {
    const bytes = Uint8Array.from(atob(value), c => c.charCodeAt(0))
    return { value: new TextDecoder('utf-8', { fatal: true }).decode(bytes), binary: false }
  } catch {
    return { value: null, binary: true }
  }
}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `cd ui && pnpm vitest run src/lib/rulePaths.test.ts`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add ui/src/lib/rulePaths.ts ui/src/lib/rulePaths.test.ts
git commit -m "UI: expressions from picked paths, field suggestion normalisation, field type and name proposals

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task P1-18: Preview request builder and the latest-wins preview hook

**Files:**
- Create: `ui/src/lib/previewRequest.ts`
- Create: `ui/src/hooks/useIndexPreview.ts`
- Test: `ui/src/lib/previewRequest.test.ts`
- Test: `ui/src/hooks/useIndexPreview.test.tsx`

**Interfaces:**
- Consumes: `ruleEditorApi.preview`, `isProblem`, `ApiProblem`, `PreviewRequestBody`, `PreviewResponseBody`, `SuppliedMessage` (P1-15); `newKey` (P1-16).
- Produces:
  - `previewRequest.ts`: `PreviewMode = { data: 'latest' } | { data: 'window'; from: number; to: number } | { data: 'message'; message: SuppliedMessage }`, `LATEST_SAMPLE = 500`, `WINDOW_SAMPLE = 2000`, `PREVIEW_DEBOUNCE_MS = 400`, `sampleSpec(mode)`, `buildPreviewRequest(candidate, mode, sampleId, suggest?)`.
  - `useIndexPreview.ts`: `useDebouncedKey(value, ms, immediateToken)`, `useIndexPreview(opts): IndexPreviewState` with `opts = { topic, kind, scope, candidate, candidateKey, mode, suggest?, immediateToken, enabled }` and `IndexPreviewState = { data, stale, loading, error, invalid, unauthorized, refreshSample() }`.

- [ ] **Step 1: Write the failing tests**

`ui/src/lib/previewRequest.test.ts`:

```ts
import { describe, expect, it } from 'vitest'
import { buildPreviewRequest, sampleSpec } from './previewRequest'

const candidate = { entities: { fixture: [{ idSource: 'value', idExpression: '$.a' }] } }

describe('buildPreviewRequest', () => {
  it('Latest 500: newest without a window, compare and suggestions', () => {
    expect(buildPreviewRequest(candidate, { data: 'latest' }, null, { type: 'fixture' })).toEqual({
      ...candidate, compare: true, suggest: { type: 'fixture' }, sample: 500, spread: 'newest',
    })
  })

  it('Timeline window: even over the window, 2000', () => {
    const from = Date.UTC(2026, 11, 7, 9)
    const to = Date.UTC(2026, 11, 8, 9)
    expect(buildPreviewRequest(candidate, { data: 'window', from, to }, null)).toEqual({
      ...candidate, compare: true, from: '2026-12-07T09:00:00.000Z', to: '2026-12-08T09:00:00.000Z', sample: 2000, spread: 'even',
    })
  })

  it('a known sample is reused by id', () => {
    expect(buildPreviewRequest(candidate, { data: 'latest' }, 's-1')).toEqual({ ...candidate, compare: true, sampleId: 's-1' })
  })

  it('This message: supplied, nothing sampled', () => {
    const message = { key: 'k', value: '{"a":1}', headers: [] }
    expect(buildPreviewRequest(candidate, { data: 'message', message }, 's-1')).toEqual({ ...candidate, messages: [message] })
  })

  it('specs differ per mode and window', () => {
    expect(sampleSpec({ data: 'latest' })).toBe('latest:500')
    expect(sampleSpec({ data: 'window', from: 1, to: 2 })).toBe('window:1:2:2000')
  })
})
```

`ui/src/hooks/useIndexPreview.test.tsx` (fake timers only: no real time leaks in; `until` advances the fake clock in 10 ms
steps, which also runs TanStack Query's scheduled notifications):

```tsx
// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { act, renderHook } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import type { ReactElement, ReactNode } from 'react'
import { ApiProblem, ruleEditorApi, type PreviewResponseBody } from '../api/ruleEditor'
import { useIndexPreview } from './useIndexPreview'

const response = (sampleId: string | null, n = 1): PreviewResponseBody => ({
  stamp: 's', messages: Array.from({ length: n }, (_, i) => ({
    partition: 0, offset: i, timestamp: '2026-12-07T10:00:00Z', entities: {}, matched: {}, fields: {}, skipped: [], conflicts: [],
    indexFailed: false,
  })), matcherHits: [], fieldSkips: {}, truncated: false, truncatedReason: null, indexEnabled: false, currentPlanUsable: true,
  conflictCheck: 'all', warnings: [], sampleId,
})

let wrapper: (p: { children: ReactNode }) => ReactElement

beforeEach(() => {
  vi.useFakeTimers()
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  wrapper = ({ children }) => <QueryClientProvider client={qc}>{children}</QueryClientProvider>
})

afterEach(() => {
  vi.useRealTimers()
  vi.restoreAllMocks()
})

async function tick(ms: number) {
  await act(async () => { await vi.advanceTimersByTimeAsync(ms) })
}

/** Advances the fake clock in 10 ms steps until `check` passes (at most `maxMs`). */
async function until(check: () => void, maxMs = 2000) {
  for (let t = 0; t < maxMs; t += 10) {
    try {
      check()
      return
    } catch {
      await tick(10)
    }
  }
  check()
}

const opts = (candidateKey: string, immediateToken = 0) => ({
  topic: 'feed', kind: 'entity', scope: 'fixture', candidate: { entities: { fixture: [] } }, candidateKey,
  mode: { data: 'latest' } as const, suggest: { type: 'fixture' }, immediateToken, enabled: true,
})

describe('useIndexPreview', () => {
  it('debounces edits by 400 ms and reuses the sample by id', async () => {
    const spy = vi.spyOn(ruleEditorApi, 'preview').mockResolvedValueOnce(response('s-1')).mockResolvedValue(response('s-1', 2))
    const { result, rerender } = renderHook(p => useIndexPreview(p), { wrapper, initialProps: opts('a') })
    await until(() => expect(result.current.data?.sampleId).toBe('s-1'))
    rerender(opts('b'))
    await tick(200)
    rerender(opts('c'))   // restarts the debounce
    await tick(399)
    expect(spy).toHaveBeenCalledTimes(1)
    await tick(1)
    await until(() => expect(spy).toHaveBeenCalledTimes(2))
    expect(spy.mock.calls[1][1]).toMatchObject({ sampleId: 's-1' })
    expect(spy.mock.calls[1][1]).not.toHaveProperty('sample')
    expect(spy.mock.calls[0][2].session).toBe(spy.mock.calls[1][2].session)
  })

  it('an immediate change is sent without waiting', async () => {
    const spy = vi.spyOn(ruleEditorApi, 'preview').mockResolvedValue(response('s-1'))
    const { rerender } = renderHook(p => useIndexPreview(p), { wrapper, initialProps: opts('a') })
    await until(() => expect(spy).toHaveBeenCalledTimes(1))
    rerender(opts('b', 1))
    await tick(10)
    await until(() => expect(spy).toHaveBeenCalledTimes(2), 100)
  })

  it('a newer draft aborts the older request, whose late answer is dropped', async () => {
    const signals: AbortSignal[] = []
    let resolveFirst: (r: PreviewResponseBody) => void = () => {}
    vi.spyOn(ruleEditorApi, 'preview')
      .mockImplementationOnce((_t, _b, o) => {
        signals.push(o.signal!)
        return new Promise<PreviewResponseBody>(resolve => { resolveFirst = resolve })
      })
      .mockImplementationOnce(async (_t, _b, o) => {
        signals.push(o.signal!)
        return response('s-2')
      })
    const { result, rerender } = renderHook(p => useIndexPreview(p), { wrapper, initialProps: opts('a') })
    await until(() => expect(signals).toHaveLength(1))
    rerender(opts('b', 1))
    await until(() => expect(result.current.data?.sampleId).toBe('s-2'))
    expect(signals[0].aborted).toBe(true)
    await act(async () => {
      resolveFirst(response('late'))
      await vi.advanceTimersByTimeAsync(10)
    })
    expect(result.current.data?.sampleId).toBe('s-2')
    expect(result.current.stale).toBe(false)
  })

  it('re-samples silently when the sample expired', async () => {
    const spy = vi.spyOn(ruleEditorApi, 'preview')
      .mockResolvedValueOnce(response('s-1'))
      .mockRejectedValueOnce(new ApiProblem(410, { errorCode: 'ERR_SAMPLE_EXPIRED', reason: 'sample-expired' }))
      .mockResolvedValueOnce(response('s-2'))
    const { result, rerender } = renderHook(p => useIndexPreview(p), { wrapper, initialProps: opts('a') })
    await until(() => expect(result.current.data?.sampleId).toBe('s-1'))
    rerender(opts('b', 1))
    await until(() => expect(result.current.data?.sampleId).toBe('s-2'))
    expect(spy.mock.calls[2][1]).toMatchObject({ sample: 500, spread: 'newest' })
    expect(result.current.error).toBeNull()
  })

  it('ignores a superseded answer and keeps the last result', async () => {
    vi.spyOn(ruleEditorApi, 'preview')
      .mockResolvedValueOnce(response('s-1'))
      .mockRejectedValueOnce(new ApiProblem(409, { errorCode: 'ERR_CONFLICT', reason: 'superseded' }))
    const { result, rerender } = renderHook(p => useIndexPreview(p), { wrapper, initialProps: opts('a') })
    await until(() => expect(result.current.data?.sampleId).toBe('s-1'))
    rerender(opts('b', 1))
    await until(() => expect(result.current.loading).toBe(false))
    expect(result.current.error).toBeNull()
    expect(result.current.data?.sampleId).toBe('s-1')
  })

  it('a 400 marks the draft invalid and keeps the earlier preview, stale', async () => {
    vi.spyOn(ruleEditorApi, 'preview')
      .mockResolvedValueOnce(response('s-1'))
      .mockRejectedValueOnce(new ApiProblem(400, { errorCode: 'ERR_VALIDATION', errors: [{ field: 'entities.fixture[0].idExpression', message: 'x' }] }))
    const { result, rerender } = renderHook(p => useIndexPreview(p), { wrapper, initialProps: opts('a') })
    await until(() => expect(result.current.data).not.toBeNull())
    rerender(opts('b', 1))
    await until(() => expect(result.current.invalid?.field).toBe('entities.fixture[0].idExpression'))
    expect(result.current.stale).toBe(true)
    expect(result.current.data?.sampleId).toBe('s-1')
  })

  it('a 401 switches to read-only mode', async () => {
    vi.spyOn(ruleEditorApi, 'preview').mockRejectedValue(new ApiProblem(401, { errorCode: 'ERR_UNAUTHORIZED' }))
    const { result } = renderHook(p => useIndexPreview(p), { wrapper, initialProps: opts('a') })
    await until(() => expect(result.current.unauthorized).toBe(true))
  })

  it('Refresh sample asks for a new sample', async () => {
    const spy = vi.spyOn(ruleEditorApi, 'preview').mockResolvedValue(response('s-1'))
    const { result } = renderHook(p => useIndexPreview(p), { wrapper, initialProps: opts('a') })
    await until(() => expect(result.current.data?.sampleId).toBe('s-1'))
    act(() => result.current.refreshSample())
    await until(() => expect(spy).toHaveBeenCalledTimes(2))
    expect(spy.mock.calls[1][1]).toMatchObject({ sample: 500 })
  })
})
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd ui && pnpm vitest run src/lib/previewRequest.test.ts src/hooks/useIndexPreview.test.tsx`
Expected: FAIL (modules not found).

- [ ] **Step 3: Implement**

`ui/src/lib/previewRequest.ts`:

```ts
import type { PreviewRequestBody, SuppliedMessage } from '../api/ruleEditor'

/** Spec 7.1 data modes. */
export type PreviewMode =
  | { data: 'latest' }
  | { data: 'window'; from: number; to: number }
  | { data: 'message'; message: SuppliedMessage }

export const LATEST_SAMPLE = 500
export const WINDOW_SAMPLE = 2000
export const PREVIEW_DEBOUNCE_MS = 400

/** What a sample depends on: a new spec samples again; the same spec reuses its `sampleId`. */
export function sampleSpec(mode: PreviewMode): string {
  switch (mode.data) {
    case 'latest': return `latest:${LATEST_SAMPLE}`
    case 'window': return `window:${mode.from}:${mode.to}:${WINDOW_SAMPLE}`
    case 'message': return `message:${JSON.stringify(mode.message)}`
  }
}

export function buildPreviewRequest(candidate: Partial<PreviewRequestBody>, mode: PreviewMode, sampleId: string | null,
  suggest?: PreviewRequestBody['suggest']): PreviewRequestBody {
  const withSuggest = suggest ? { suggest } : {}
  if (mode.data === 'message') return { ...candidate, ...withSuggest, messages: [mode.message] }
  const base: PreviewRequestBody = { ...candidate, compare: true, ...withSuggest }
  if (sampleId) return { ...base, sampleId }
  if (mode.data === 'latest') return { ...base, sample: LATEST_SAMPLE, spread: 'newest' }
  return { ...base, from: new Date(mode.from).toISOString(), to: new Date(mode.to).toISOString(), sample: WINDOW_SAMPLE, spread: 'even' }
}
```

`ui/src/hooks/useIndexPreview.ts`:

```ts
import { useEffect, useRef, useState } from 'react'
import { keepPreviousData, useQuery } from '@tanstack/react-query'
import { isProblem, ruleEditorApi, type ApiProblem, type PreviewRequestBody, type PreviewResponseBody } from '../api/ruleEditor'
import { newKey } from '../lib/ruleDraft'
import { buildPreviewRequest, PREVIEW_DEBOUNCE_MS, sampleSpec, type PreviewMode } from '../lib/previewRequest'

/** `value` after `ms` without a change, or at once when `immediateToken` changes (picks, accepts, reorders, deletes). */
export function useDebouncedKey(value: string, ms: number, immediateToken: number): string {
  const [out, setOut] = useState(value)
  const token = useRef(immediateToken)
  useEffect(() => {
    if (immediateToken !== token.current) {
      token.current = immediateToken
      setOut(value)
      return
    }
    const t = setTimeout(() => setOut(value), ms)
    return () => clearTimeout(t)
  }, [value, ms, immediateToken])
  return out
}

export interface IndexPreviewOptions {
  topic: string
  kind: string
  scope: string
  candidate: Partial<PreviewRequestBody>
  /** A canonical string of `candidate`: the cache key and the debounce input. */
  candidateKey: string
  mode: PreviewMode
  suggest?: PreviewRequestBody['suggest']
  immediateToken: number
  enabled: boolean
}

export interface IndexPreviewState {
  /** The last good preview (kept on screen when a newer one fails or is loading). */
  data: PreviewResponseBody | null
  /** `data` is not the answer for the current draft and mode. */
  stale: boolean
  loading: boolean
  /** The last failure other than 400/401/409 superseded (503, network). */
  error: Error | null
  /** 400 on the current draft: rows are marked, the preview stays dimmed. */
  invalid: ApiProblem | null
  unauthorized: boolean
  refreshSample(): void
}

/**
 * Spec 7.3: debounced (400 ms), latest wins (a newer key aborts the older fetch and the session header lets the server
 * stop its work), one sample per mode reused by `sampleId` (410 re-samples silently), cached 5 min per draft.
 */
export function useIndexPreview(o: IndexPreviewOptions): IndexPreviewState {
  const session = useRef(newKey()).current
  const sampleIds = useRef(new Map<string, string>())
  const candidates = useRef(new Map<string, Partial<PreviewRequestBody>>())
  candidates.current.set(o.candidateKey, o.candidate)
  const [generation, setGeneration] = useState(0)
  const spec = sampleSpec(o.mode)
  const key = useDebouncedKey(o.candidateKey, PREVIEW_DEBOUNCE_MS, o.immediateToken)
  const lastGood = useRef<PreviewResponseBody | null>(null)

  const q = useQuery({
    queryKey: ['index-preview', o.topic, o.kind, o.scope, spec, generation, key],
    enabled: o.enabled,
    staleTime: 5 * 60_000,
    retry: false,
    placeholderData: keepPreviousData,
    queryFn: async ({ signal }) => {
      const candidate = candidates.current.get(key) ?? o.candidate
      const run = (sampleId: string | null) =>
        ruleEditorApi.preview(o.topic, buildPreviewRequest(candidate, o.mode, sampleId, o.suggest), { session, signal })
      let res: PreviewResponseBody
      try {
        res = await run(sampleIds.current.get(spec) ?? null)
      } catch (e) {
        if (!isProblem(e, 410)) throw e
        sampleIds.current.delete(spec)
        res = await run(null)
      }
      if (res.sampleId) sampleIds.current.set(spec, res.sampleId)
      return res
    },
  })

  const fresh = q.isSuccess && !q.isPlaceholderData
  if (fresh && q.data) lastGood.current = q.data
  const err = q.error
  const superseded = isProblem(err, 409) && err.reason === 'superseded'
  return {
    data: lastGood.current,
    stale: !fresh,
    loading: q.isFetching,
    error: err && !superseded && !isProblem(err, 400) && !isProblem(err, 401) ? err : null,
    invalid: isProblem(err, 400) ? err : null,
    unauthorized: isProblem(err, 401),
    refreshSample: () => {
      sampleIds.current.delete(spec)
      setGeneration(g => g + 1)
    },
  }
}
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `cd ui && pnpm vitest run src/lib/previewRequest.test.ts src/hooks/useIndexPreview.test.tsx`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add ui/src/lib/previewRequest.ts ui/src/lib/previewRequest.test.ts ui/src/hooks/useIndexPreview.ts ui/src/hooks/useIndexPreview.test.tsx
git commit -m "UI: preview request builder and the debounced latest-wins preview hook

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task P1-19: Preview model — lanes, coverage, summaries

**Files:**
- Create: `ui/src/lib/previewModel.ts`
- Test: `ui/src/lib/previewModel.test.ts`

**Interfaces:**
- Consumes: `PreviewResponseBody`, `PreviewMessageResult`, `PreviewCompare` (P1-15); `StreamEvent` (`ui/src/api/streamTimeline.ts`).
- Produces: constants `MISS = 'miss'`, `NO_TYPE = '(none)'`, `OTHER_LANE`, `MORE_LANE`, `NO_ID_LANE`, `MAX_TYPE_LANES = 12`, `MAX_ENTITY_LANES = 20`; types `MessageView`, `PreviewLane`, `CoverageRow`, `RuleStat`; functions `messageViews(resp, type)`, `colourOf(v, labels)`, `eventOf(topic, v, lane, colour)`, `markFor(views)`, `hitsLanes(topic, views, labels)`, `entityLanes(topic, views, labels, type)`, `coverageRows(views, labels)`, `coverageSummary(views, type, compare)`, `ruleStats(resp, type)`, `statLine(label, hits, n)`, `sampleLine(resp, mode, requested)`, `saveSummary(input)`, `fmtCount(n)`.

- [ ] **Step 1: Write the failing test**

```ts
import { describe, expect, it } from 'vitest'
import type { PreviewMessageResult, PreviewResponseBody } from '../api/ruleEditor'
import {
  coverageRows, coverageSummary, entityLanes, hitsLanes, markFor, messageViews, MORE_LANE, NO_ID_LANE, OTHER_LANE, ruleStats,
  sampleLine, saveSummary, statLine,
} from './previewModel'

const msg = (offset: number, type: string | null, id: string | null, winner: number | null,
  extra: Partial<PreviewMessageResult> = {}): PreviewMessageResult => ({
  partition: 0, offset, timestamp: new Date(Date.UTC(2026, 11, 7, 10, 1) + offset * 1000).toISOString(),
  entities: id == null ? {} : { fixture: id }, matched: {}, fields: {}, skipped: [], conflicts: [], indexFailed: false,
  winners: winner == null ? {} : { fixture: winner }, stored: { messageType: type, entities: null }, storedIn: null, ...extra,
})

const resp = (messages: PreviewMessageResult[], extra: Partial<PreviewResponseBody> = {}): PreviewResponseBody => ({
  stamp: 's', messages, matcherHits: [], fieldSkips: {}, truncated: false, truncatedReason: null, indexEnabled: true,
  currentPlanUsable: true, conflictCheck: 'all', warnings: [], ...extra,
})

const labels = ['marketSet', '#2', 'fixture']

describe('previewModel', () => {
  it.each([
    [['1'], '1', null],
    [['8'], '7', 'changed'],
    [[], '9', 'gained'],
    [['3'], null, 'lost'],
    [null, '1', null],
  ] as const)('stored %j, draft %s → %s', (stored, draft, changed) => {
    const m = msg(1, 'marketSet', draft, draft == null ? null : 0,
      { stored: { messageType: 'marketSet', entities: stored == null ? null : { fixture: [...stored] } } })
    expect(messageViews(resp([m]), 'fixture')[0].changed).toBe(changed)
  })

  it('lanes per stored type: top 12 by count, then other', () => {
    const messages: PreviewMessageResult[] = []
    for (let t = 0; t < 14; t++) for (let i = 0; i <= 14 - t; i++) messages.push(msg(t * 100 + i, `t${t}`, 'x', 0))
    const lanes = hitsLanes('feed', messageViews(resp(messages), 'fixture'), labels)
    expect(lanes).toHaveLength(13)
    expect(lanes[0].key).toBe('t0')
    expect(lanes[12]).toMatchObject({ key: OTHER_LANE, isOther: true, otherValues: 2, total: 5 })
  })

  it('hits are coloured by the deciding matcher, misses are hollow, conflicts outlined', () => {
    const views = messageViews(resp([
      msg(1, 'marketSet', '1', 0),
      msg(2, null, null, null),
      msg(3, 'marketSet', '1', 0, { conflicts: [{ type: 'fixture', winnerOrdinal: 0, winnerId: '1', ordinal: 2, id: '99' }] }),
    ]), 'fixture')
    const lanes = hitsLanes('feed', views, labels)
    const events = lanes.flatMap(l => l.events)
    expect(events.map(e => e.colour)).toEqual(['marketSet', 'marketSet', 'miss'])
    const mark = markFor(views)
    expect(events.map(mark)).toEqual([null, 'outline', 'hollow'])
    expect(lanes.find(l => l.key === 'marketSet')).toMatchObject({ matched: 2, uncovered: 0, conflicts: 1 })
    expect(lanes.find(l => l.key === '(none)')).toMatchObject({ matched: 0, uncovered: 1 })
  })

  it('by entity: top 20 ids, then "+N more", then no id', () => {
    const messages: PreviewMessageResult[] = []
    for (let i = 0; i < 23; i++) messages.push(msg(i, 'm', `id${i}`, 0))
    messages.push(msg(99, 'm', 'id0', 1))
    messages.push(msg(100, null, null, null))
    const lanes = entityLanes('feed', messageViews(resp(messages), 'fixture'), labels, 'fixture')
    expect(lanes).toHaveLength(22)
    expect(lanes[0]).toMatchObject({ key: 'id0', total: 2, entityId: 'id0' })
    expect(lanes[20]).toMatchObject({ key: MORE_LANE, label: '+ 3 more', total: 3 })
    expect(lanes[21]).toMatchObject({ key: NO_ID_LANE, label: 'No fixture id', total: 1 })
  })

  it('coverage rows per stored type with the deciding matchers and conflicts', () => {
    const views = messageViews(resp([
      msg(1, 'marketSet', '1', 0), msg(2, 'marketSet', '2', 0), msg(3, 'coverage', null, null),
      msg(4, 'marketSet', '1', 0, { conflicts: [{ type: 'fixture', winnerOrdinal: 0, winnerId: '1', ordinal: 2, id: '99' }] }),
    ]), 'fixture')
    expect(coverageRows(views, labels)).toEqual([
      { messageType: 'marketSet', messages: 3, caughtBy: [{ label: '#1 · marketSet', count: 3 }], uncovered: 0,
        conflicts: [{ count: 1, later: 'fixture', winner: 'marketSet' }] },
      { messageType: 'coverage', messages: 1, caughtBy: [], uncovered: 1, conflicts: [] },
    ])
  })

  it('summarises coverage', () => {
    const views = messageViews(resp([
      msg(1, 'a', '1', 0, { stored: { messageType: 'a', entities: { fixture: ['2'] } } }), msg(2, 'b', null, null),
    ]), 'fixture')
    expect(coverageSummary(views, 'fixture', { status: 'ok', perType: { fixture: { changed: 1, gained: 0, lost: 0 } } }))
      .toBe('1 of 2 messages get a fixture id (50.0 %) · 1 uncovered in 1 message type · 0 conflicts · 1 would change from stored')
    expect(coverageSummary(views, 'fixture', null))
      .toBe('1 of 2 messages get a fixture id (50.0 %) · 1 uncovered in 1 message type · 0 conflicts')
  })

  it('per-rule stats and their line', () => {
    const r = resp([], { matcherHits: [{ type: 'fixture', ordinal: 0, hits: 412 }, { type: 'other', ordinal: 0, hits: 9 }] })
    expect(ruleStats(r, 'fixture').get(0)).toEqual({ hits: 412, conflicts: 0 })
    expect(statLine('marketSet', 412, 500)).toBe('marketSet · 412 of 500 messages')
  })

  it.each([
    ['latest', resp([msg(1, null, null, null), msg(60, null, null, null)]), 500, '2 latest messages · 10:01–10:02 UTC'],
    ['window', resp([msg(1, null, null, null)], { windowTotal: 71782 }), 2000, 'sampled 1 messages, evenly spread over 71,782 rows'],
    ['latest', resp([msg(1, null, null, null)], { truncated: true, truncatedReason: 'bytes' }), 500,
      '1 latest messages · 10:01–10:01 UTC · only the newest 1 fitted: values exceed 64 MiB'],
    ['window', resp([msg(1, null, null, null)], { windowTotal: 10, truncated: true, truncatedReason: 'bytes' }), 2000,
      'sampled 1 messages, evenly spread over 10 rows · Sample thinned to 1 messages: values exceed 64 MiB'],
    ['latest', resp([msg(1, null, null, null)], { truncated: true, truncatedReason: 'time' }), 500,
      '1 latest messages · 10:01–10:01 UTC · Evaluated 1 of 500 messages within 10 s'],
    ['latest', resp([msg(1, null, null, null)], { sampledFrom: 'entity' }), 500,
      '1 latest messages · 10:01–10:01 UTC · only messages that matched an entity when recorded (unmatched ones were not stored)'],
  ] as const)('sample line (%s)', (mode, r, requested, line) => {
    expect(sampleLine(r, mode, requested)).toBe(line)
  })

  it('save summary: compare, conflicts and uncovered types', () => {
    const r = resp([
      msg(1, 'marketSet', '1', 0, { conflicts: [{ type: 'fixture', winnerOrdinal: 0, winnerId: '1', ordinal: 2, id: '9' }] }),
      msg(2, 'coverage', null, null),
    ], { compare: { status: 'ok', perType: { fixture: { changed: 20, gained: 5, lost: 2 } } } })
    const s = saveSummary({ type: 'fixture', resp: r, labels, count: 3, renameOnly: false, renames: [] })
    expect(s.title).toBe('Save 3 matchers for fixture?')
    expect(s.lines).toEqual([
      'They apply to messages recorded from now on. Data already stored keeps the ids it was recorded with.',
      '27 of the 2 previewed messages would get a different fixture id than the one stored',
      'Matcher 3 conflicts with matcher 1 on 1 messages — matcher 1 still wins',
      '1 coverage messages stay without a fixture id',
    ])
    expect(s.compareDetail).toBe('20 changed · 5 gained · 2 lost')
  })

  it('save summary: truncated and compare skipped', () => {
    const r = resp([msg(1, 'a', '1', 0)], { truncated: true, truncatedReason: 'time', compare: { status: 'timeout', perType: {} } })
    expect(saveSummary({ type: 'fixture', resp: r, labels, count: 1, renameOnly: false, renames: [] }).lines[1])
      .toBe('Stored ids not compared (the window is too large) · of the 1 evaluated')
  })

  it('save summary: rename only', () => {
    const s = saveSummary({ type: 'fixture', resp: null, labels, count: 3, renameOnly: true,
      renames: [{ from: 'marketSet', to: 'marketSet v2', position: 1 }] })
    expect(s.lines).toEqual(["New fixture rows recorded from now on get the message type 'marketSet v2' instead of 'marketSet'"])
  })
})
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cd ui && pnpm vitest run src/lib/previewModel.test.ts`
Expected: FAIL (module not found).

- [ ] **Step 3: Implement `ui/src/lib/previewModel.ts`**

```ts
import type { StreamEvent } from '../api/streamTimeline'
import type { PreviewCompare, PreviewMessageResult, PreviewResponseBody } from '../api/ruleEditor'

export const MISS = 'miss'
export const NO_TYPE = '(none)'
export const OTHER_LANE = '__other__'
export const MORE_LANE = '__more__'
export const NO_ID_LANE = '__no_id__'
export const MAX_TYPE_LANES = 12
export const MAX_ENTITY_LANES = 20

export const fmtCount = (n: number): string => n.toLocaleString('en-US')

/** One evaluated message as the views use it, for the editor's entity type. */
export interface MessageView {
  key: string
  result: PreviewMessageResult
  messageType: string | null
  draftId: string | null
  winner: number | null
  conflicts: { later: number; winner: number; laterId: string; winnerId: string }[]
  storedIds: string[] | null
  changed: 'changed' | 'gained' | 'lost' | null
}

export function messageViews(resp: PreviewResponseBody, type: string): MessageView[] {
  return resp.messages.map(m => {
    const draftId = m.entities[type] ?? null
    const storedIds = m.stored?.entities?.[type] ?? null
    let changed: MessageView['changed'] = null
    if (storedIds != null) {
      if (storedIds.length > 0 && draftId != null && !storedIds.includes(draftId)) changed = 'changed'
      else if (storedIds.length === 0 && draftId != null) changed = 'gained'
      else if (storedIds.length > 0 && draftId == null) changed = 'lost'
    }
    return {
      key: `${m.partition}:${m.offset}`,
      result: m,
      messageType: m.stored?.messageType ?? m.messageType ?? null,
      draftId,
      winner: m.winners?.[type] ?? null,
      conflicts: m.conflicts.filter(c => c.type === type)
        .map(c => ({ later: c.ordinal, winner: c.winnerOrdinal, laterId: c.id, winnerId: c.winnerId })),
      storedIds,
      changed,
    }
  })
}

export const colourOf = (v: MessageView, labels: string[]): string =>
  v.winner == null ? MISS : (labels[v.winner] ?? `#${v.winner + 1}`)

export function eventOf(topic: string, v: MessageView, lane: string, colour: string): StreamEvent {
  return {
    topic, partition: v.result.partition, offset: v.result.offset, timestamp: v.result.timestamp,
    recordedAt: v.result.timestamp, key: null, messageType: v.messageType, lane, colour, entity: null, preview: null,
  }
}

/** Shape carries the meaning, never colour alone: misses hollow, conflicts outlined. */
export function markFor(views: MessageView[]): (e: StreamEvent) => 'hollow' | 'outline' | null {
  const byKey = new Map(views.map(v => [v.key, v]))
  return e => {
    const v = byKey.get(`${e.partition}:${e.offset}`)
    if (!v) return null
    if (v.winner == null) return 'hollow'
    return v.conflicts.length > 0 ? 'outline' : null
  }
}

export interface PreviewLane {
  key: string
  label: string
  events: StreamEvent[]
  total: number
  matched: number
  uncovered: number
  conflicts: number
  entityId: string | null
  isOther: boolean
  otherValues: number
}

function lane(topic: string, key: string, label: string, views: MessageView[], labels: string[],
  extra: Partial<PreviewLane> = {}): PreviewLane {
  return {
    key, label,
    events: views.map(v => eventOf(topic, v, key, colourOf(v, labels))),
    total: views.length,
    matched: views.filter(v => v.winner != null).length,
    uncovered: views.filter(v => v.winner == null).length,
    conflicts: views.filter(v => v.conflicts.length > 0).length,
    entityId: null, isOther: false, otherValues: 0,
    ...extra,
  }
}

function groupBy(views: MessageView[], keyOf: (v: MessageView) => string): [string, MessageView[]][] {
  const groups = new Map<string, MessageView[]>()
  for (const v of views) {
    const k = keyOf(v)
    const list = groups.get(k)
    if (list) list.push(v)
    else groups.set(k, [v])
  }
  return [...groups.entries()].sort((a, b) => b[1].length - a[1].length || a[0].localeCompare(b[0]))
}

/** Spec 7.5: one lane per stored message type, at most 12 by count, then "other". */
export function hitsLanes(topic: string, views: MessageView[], labels: string[]): PreviewLane[] {
  const groups = groupBy(views, v => v.messageType ?? NO_TYPE)
  const lanes = groups.slice(0, MAX_TYPE_LANES).map(([k, vs]) => lane(topic, k, k, vs, labels))
  const rest = groups.slice(MAX_TYPE_LANES)
  if (rest.length > 0) {
    lanes.push(lane(topic, OTHER_LANE, `other (${rest.length} types)`, rest.flatMap(([, vs]) => vs), labels,
      { isOther: true, otherValues: rest.length }))
  }
  return lanes
}

/** Spec 7.6: one lane per draft id, at most 20 by count, then "+ N more", then "No <type> id". */
export function entityLanes(topic: string, views: MessageView[], labels: string[], type: string): PreviewLane[] {
  const groups = groupBy(views.filter(v => v.draftId != null), v => v.draftId as string)
  const lanes = groups.slice(0, MAX_ENTITY_LANES).map(([id, vs]) => lane(topic, id, id, vs, labels, { entityId: id }))
  const rest = groups.slice(MAX_ENTITY_LANES)
  if (rest.length > 0) {
    lanes.push(lane(topic, MORE_LANE, `+ ${rest.length} more`, rest.flatMap(([, vs]) => vs), labels,
      { isOther: true, otherValues: rest.length }))
  }
  const missing = views.filter(v => v.draftId == null)
  if (missing.length > 0) lanes.push(lane(topic, NO_ID_LANE, `No ${type} id`, missing, labels))
  return lanes
}

export interface CoverageRow {
  messageType: string
  messages: number
  caughtBy: { label: string; count: number }[]
  uncovered: number
  conflicts: { count: number; later: string; winner: string }[]
}

const positionLabel = (labels: string[], ordinal: number) =>
  labels[ordinal] && !labels[ordinal].startsWith('#') ? `#${ordinal + 1} · ${labels[ordinal]}` : `#${ordinal + 1}`

export function coverageRows(views: MessageView[], labels: string[]): CoverageRow[] {
  return groupBy(views, v => v.messageType ?? NO_TYPE).map(([messageType, vs]) => {
    const caught = new Map<number, number>()
    const conflicts = new Map<string, { count: number; later: string; winner: string }>()
    for (const v of vs) {
      if (v.winner != null) caught.set(v.winner, (caught.get(v.winner) ?? 0) + 1)
      for (const c of v.conflicts) {
        const k = `${c.later}:${c.winner}`
        const later = labels[c.later] ?? `#${c.later + 1}`
        const winner = labels[c.winner] ?? `#${c.winner + 1}`
        const entry = conflicts.get(k) ?? { count: 0, later, winner }
        entry.count += 1
        conflicts.set(k, entry)
      }
    }
    return {
      messageType,
      messages: vs.length,
      caughtBy: [...caught.entries()].sort((a, b) => a[0] - b[0]).map(([o, count]) => ({ label: positionLabel(labels, o), count })),
      uncovered: vs.filter(v => v.winner == null).length,
      conflicts: [...conflicts.values()],
    }
  })
}

export function coverageSummary(views: MessageView[], type: string, compare: PreviewCompare | null | undefined): string {
  const n = views.length
  const covered = views.filter(v => v.draftId != null).length
  const uncovered = views.filter(v => v.draftId == null)
  const uncoveredTypes = new Set(uncovered.map(v => v.messageType ?? NO_TYPE)).size
  const conflicts = views.reduce((s, v) => s + v.conflicts.length, 0)
  const pct = n === 0 ? '0.0' : ((covered / n) * 100).toFixed(1)
  const parts = [
    `${fmtCount(covered)} of ${fmtCount(n)} messages get a ${type} id (${pct} %)`,
    `${fmtCount(uncovered.length)} uncovered in ${uncoveredTypes} message type${uncoveredTypes === 1 ? '' : 's'}`,
    `${fmtCount(conflicts)} conflicts`,
  ]
  const t = compare?.status === 'ok' ? compare.perType[type] : undefined
  if (t) parts.push(`${fmtCount(t.changed + t.gained + t.lost)} would change from stored`)
  return parts.join(' · ')
}

export interface RuleStat { hits: number; conflicts: number }

/** Wins per position (`matcherHits`) and conflicts in which the position is the later, disagreeing matcher. */
export function ruleStats(resp: PreviewResponseBody, type: string): Map<number, RuleStat> {
  const out = new Map<number, RuleStat>()
  const get = (o: number) => out.get(o) ?? out.set(o, { hits: 0, conflicts: 0 }).get(o)!
  for (const h of resp.matcherHits) if (h.type === type) get(h.ordinal).hits += h.hits
  for (const m of resp.messages) for (const c of m.conflicts) if (c.type === type) get(c.ordinal).conflicts += 1
  return out
}

export const statLine = (label: string, hits: number, n: number): string =>
  `${label} · ${fmtCount(hits)} of ${fmtCount(n)} messages`

const hhmm = (iso: string) => new Date(iso).toISOString().slice(11, 16)

export function sampleLine(resp: PreviewResponseBody, mode: 'latest' | 'window' | 'message', requested: number): string {
  const n = resp.messages.length
  if (mode === 'message') return 'This message'
  const parts: string[] = []
  if (mode === 'latest') {
    const times = resp.messages.map(m => m.timestamp).sort()
    parts.push(n === 0 ? 'Nothing recorded yet' : `${fmtCount(n)} latest messages · ${hhmm(times[0])}–${hhmm(times[times.length - 1])} UTC`)
  } else {
    parts.push(`sampled ${fmtCount(n)} messages, evenly spread over ${fmtCount(resp.windowTotal ?? 0)} rows`)
  }
  if (resp.truncatedReason === 'bytes') {
    parts.push(mode === 'latest' ? `only the newest ${fmtCount(n)} fitted: values exceed 64 MiB`
      : `Sample thinned to ${fmtCount(n)} messages: values exceed 64 MiB`)
  }
  if (resp.truncatedReason === 'time') parts.push(`Evaluated ${fmtCount(n)} of ${fmtCount(requested)} messages within 10 s`)
  if (resp.sampledFrom === 'entity') parts.push('only messages that matched an entity when recorded (unmatched ones were not stored)')
  return parts.join(' · ')
}

export interface SaveSummaryInput {
  type: string
  resp: PreviewResponseBody | null
  labels: string[]
  count: number
  renameOnly: boolean
  renames: { from: string | null; to: string | null; position: number }[]
}

/** Spec 8: the save summary dialog's title and lines (from the current preview). */
export function saveSummary(i: SaveSummaryInput): { title: string; lines: string[]; compareDetail: string | null } {
  const title = `Save ${i.count} ${i.count === 1 ? 'matcher' : 'matchers'} for ${i.type}?`
  if (i.renameOnly) {
    return {
      title,
      compareDetail: null,
      lines: i.renames.map(r => `New ${i.type} rows recorded from now on get the message type '${r.to ?? "the general row's label"}' `
        + `instead of '${r.from ?? "the general row's label"}'`),
    }
  }
  const lines = ['They apply to messages recorded from now on. Data already stored keeps the ids it was recorded with.']
  let compareDetail: string | null = null
  if (i.resp) {
    const views = messageViews(i.resp, i.type)
    const n = views.length
    const truncated = i.resp.truncated ? ` · of the ${fmtCount(n)} evaluated` : ''
    const compare = i.resp.compare
    const t = compare?.status === 'ok' ? compare.perType[i.type] : undefined
    if (t) {
      lines.push(`${fmtCount(t.changed + t.gained + t.lost)} of the ${fmtCount(n)} ${i.resp.truncated ? 'evaluated' : 'previewed'} messages `
        + `would get a different ${i.type} id than the one stored`)
      compareDetail = `${fmtCount(t.changed)} changed · ${fmtCount(t.gained)} gained · ${fmtCount(t.lost)} lost`
    } else if (compare && compare.status !== 'ok') {
      lines.push(`Stored ids not compared (${compare.status === 'timeout' ? 'the window is too large' : 'the lookup failed'})${truncated}`)
    }
    const pairs = new Map<string, { later: number; winner: number; count: number }>()
    for (const v of views) for (const c of v.conflicts) {
      const k = `${c.later}:${c.winner}`
      const e = pairs.get(k) ?? { later: c.later, winner: c.winner, count: 0 }
      e.count += 1
      pairs.set(k, e)
    }
    for (const p of pairs.values()) {
      lines.push(`Matcher ${p.later + 1} conflicts with matcher ${p.winner + 1} on ${fmtCount(p.count)} messages — matcher ${p.winner + 1} still wins`)
    }
    for (const row of coverageRows(views, i.labels)) {
      if (row.uncovered > 0) lines.push(`${fmtCount(row.uncovered)} ${row.messageType} messages stay without a ${i.type} id`)
    }
  }
  return { title, lines, compareDetail }
}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `cd ui && pnpm vitest run src/lib/previewModel.test.ts`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add ui/src/lib/previewModel.ts ui/src/lib/previewModel.test.ts
git commit -m "UI: preview model for hits and misses, by-entity lanes, coverage and save summaries

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task P1-20: Stream components for the preview — optional lane actions, a preview legend, hollow/outlined marks

**Files:**
- Modify: `ui/src/components/stream/StreamLegend.tsx`
- Modify: `ui/src/components/stream/StreamLanes.tsx`
- Modify: `ui/src/components/stream/streamDraw.ts`
- Modify: `ui/src/components/stream/StreamCanvas.tsx`
- Test: `ui/src/components/stream/StreamPreviewProps.test.tsx`
- Test: `ui/src/components/stream/streamDrawMarks.test.ts`

**Interfaces:**
- Consumes: existing stream components.
- Produces:
  - `StreamLegend.tsx`: `interface PreviewDimension { kind: 'preview'; label: string }`, `dimensionLabel(d: LaneDimension | PreviewDimension): string`; `ColourLegendProps.dimension: LaneDimension | PreviewDimension`, `filters?: FilterChip[]`, `onToggleDim?(value)` (absent: entries don't toggle).
  - `StreamLanesProps.onColour?`, `onReorder?` (absent: no colour button / no drag, grip or Alt+↑/↓), `lanesBy: LaneDimension | PreviewDimension`.
  - `DrawLane.markOf?(e: StreamEvent): 'hollow' | 'outline' | null`, `DrawLane.markColour?: string`; `StreamCanvasProps.markOf?`.

- [ ] **Step 1: Write the failing tests**

`ui/src/components/stream/StreamPreviewProps.test.tsx`:

```tsx
// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from 'vitest'
import { cleanup, fireEvent, render, screen } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { StreamLanes, type GutterLane } from './StreamLanes'
import { ColourLegend, dimensionLabel } from './StreamLegend'

const dnd = vi.hoisted(() => ({ draggables: 0, targets: 0 }))
vi.mock('@atlaskit/pragmatic-drag-and-drop/adapter/element-adapter', () => ({
  draggable: () => { dnd.draggables += 1; return () => { dnd.draggables -= 1 } },
  dropTargetForElements: () => { dnd.targets += 1; return () => { dnd.targets -= 1 } },
}))

const lane = (key: string): GutterLane => ({
  key, label: key, colour: '#3182ce', total: 3, spanMs: 60_000, pinned: false, status: null, error: false, isOther: false, otherValues: 0,
})

afterEach(() => cleanup())

describe('stream components in the preview', () => {
  it('lanes without onReorder/onColour have no drag, grip, colour button or keyboard move', () => {
    const onPin = vi.fn()
    render(
      <QueryClientProvider client={new QueryClient()}>
        <StreamLanes lanes={[lane('marketSet'), lane('(none)')]} laneHeight={36} scrollTop={0} onScroll={() => {}} palette={['#111']}
          onPin={onPin} onHide={() => {}} onRetry={() => {}} lanesBy={{ kind: 'preview', label: 'message type' }} pinned={[]} />
      </QueryClientProvider>,
    )
    expect(dnd.draggables).toBe(0)
    expect(dnd.targets).toBe(0)
    expect(screen.queryByRole('button', { name: /Choose a colour/ })).toBeNull()
    const row = screen.getByTestId('stream-lane-marketSet')
    expect(row.getAttribute('aria-label')).toBe('marketSet')
    fireEvent.keyDown(row, { key: 'ArrowDown', altKey: true })
    fireEvent.click(screen.getByRole('button', { name: 'Pin marketSet' }))
    expect(onPin).toHaveBeenCalledWith('marketSet')
  })

  it('a preview legend names its dimension and does not toggle without filters', () => {
    const onHighlight = vi.fn()
    render(<ColourLegend dimension={{ kind: 'preview', label: 'deciding matcher' }} entries={[{ value: 'marketSet', count: 3 }]}
      current={null} onHighlight={onHighlight} />)
    expect(screen.getByRole('group', { name: 'Colour legend: deciding matcher' })).toBeTruthy()
    const entry = screen.getByRole('button', { name: 'marketSet' })
    expect(entry.getAttribute('aria-pressed')).toBeNull()
    fireEvent.click(entry)
    fireEvent.pointerEnter(entry)
    expect(onHighlight).toHaveBeenCalledWith('marketSet')
    expect(dimensionLabel('topic')).toBe('topic')
  })
})
```

`ui/src/components/stream/streamDrawMarks.test.ts`:

```ts
import { describe, expect, it } from 'vitest'
import { drawLaneMarkers } from './streamDraw'
import type { StreamEvent } from '../../api/streamTimeline'

function ctx() {
  const calls: string[] = []
  const c = {
    fillStyle: '', strokeStyle: '', lineWidth: 1, globalAlpha: 1,
    fillRect: () => { calls.push(`fill:${c.fillStyle}`) },
    strokeRect: () => { calls.push(`stroke:${c.strokeStyle}`) },
  }
  return { c, calls }
}

const ev = (offset: number, colour: string): StreamEvent => ({
  topic: 't', partition: 0, offset, timestamp: new Date(5000 + offset).toISOString(), recordedAt: new Date(5000).toISOString(),
  key: null, messageType: null, lane: 't', colour, entity: null, preview: null,
})

describe('drawLaneMarkers marks', () => {
  it('draws misses hollow, conflicts outlined and hits filled', () => {
    const { c, calls } = ctx()
    drawLaneMarkers(c as unknown as CanvasRenderingContext2D, {
      top: 28, height: 44, colour: '#3182ce', buckets: [], isDimmed: () => false,
      colourOf: v => (v === 'miss' ? '#b45309' : '#38a169'), markColour: '#030712',
      markOf: e => (e.offset === 1 ? 'hollow' : e.offset === 2 ? 'outline' : null),
      events: [ev(1, 'miss'), ev(2, 'marketSet'), ev(3, 'marketSet')],
    }, { t0: 0, t1: 100_000 }, { w: 1000, h: 400, dpr: 1 })
    expect(calls).toEqual(['stroke:#b45309', 'fill:#38a169', 'stroke:#030712', 'fill:#38a169'])
  })
})
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd ui && pnpm vitest run src/components/stream/StreamPreviewProps.test.tsx src/components/stream/streamDrawMarks.test.ts`
Expected: FAIL (type errors are not checked by vitest, but the colour button/grip are still rendered, `dimensionLabel` is missing, and no `strokeRect` is drawn).

- [ ] **Step 3: Implement**

`StreamLegend.tsx`:
1. Below `LEGEND_MAX`, add:

```ts
/** A colour dimension that is not a timeline dimension (the editor preview's "deciding matcher"). */
export interface PreviewDimension { kind: 'preview'; label: string }

export const dimensionLabel = (d: LaneDimension | PreviewDimension): string => (typeof d === 'string' ? d : d.label)
```

2. In `ColourLegendProps`, change `dimension: LaneDimension` to `dimension: LaneDimension | PreviewDimension`, `filters: FilterChip[]` to `filters?: FilterChip[]` (doc: "absent: entries are not pinnable"), and `onToggleDim(value: string): void` to `onToggleDim?(value: string): void`.
3. In `EntryProps`, change `dimension: LaneDimension` to `dimension: LaneDimension | PreviewDimension` and `onToggleDim(value: string): void` to `onToggleDim: ((value: string) => void) | null`.
4. In `LegendEntryButton`, replace the `useEffect` dependency list and `getInitialData`, `activate`, `aria-pressed` and `title`:

```tsx
  const dimensionKey = dimensionLabel(dimension)
  useEffect(() => {
    const el = ref.current
    if (!el || !draggableOn || typeof dimension !== 'string') return
    return draggable({
      element: el,
      getInitialData: () => (dragRef.current ? legendDragData(dragRef.current, dimension, entry.value) : {}),
      onGenerateDragPreview: ({ nativeSetDragImage }) => setCustomNativeDragPreview({
        nativeSetDragImage,
        getOffset: pointerOutsideOfPreview({ x: '16px', y: '8px' }),
        render: ({ container }) => renderLegendPreview(container, entry.value),
      }),
      onDragStart: () => dragStartRef.current(entry.value),
    })
    // eslint-disable-next-line react-hooks/exhaustive-deps -- dimensionKey stands for dimension
  }, [draggableOn, dimensionKey, entry.value])
  const none = entry.value === NONE_LANE
  const activate = () => onToggleDim?.(entry.value)
```

and on the `<span role="button" …>`: `aria-pressed={onToggleDim ? pinned : undefined}` and
`title={`${none ? `${NONE_TITLE}. ` : ''}${onToggleDim ? `Click to ${pinned ? 'unpin' : 'pin'} a highlight.` : ''}${hint}`}`.

5. In `ColourLegend`, destructure `drag: dragProp = null` instead of `drag = null`, add `const drag = typeof dimension === 'string' ? dragProp : null` as the first statement, change `pinned` to
`const pinned = (value: string) => (filters ?? []).some(c => c.mode === 'dim' && c.key === dimension && c.value === value)`,
use `dimensionLabel(dimension)` in the group's `aria-label` (`Colour legend: …`) and the title (`Colour · …`), and pass `onToggleDim={onToggleDim ?? null}` to `LegendEntryButton`.

`StreamLanes.tsx`:
1. Import `import { dimensionLabel, type PreviewDimension } from './StreamLegend'`.
2. In `StreamLanesProps`: `onColour?(lane: string, colour: string | null): void` (doc: "absent: no colour button"), `onReorder?(lane: string, before: string | null): void` (doc: "absent: lanes can't be dragged or moved by keyboard"), `lanesBy: LaneDimension | PreviewDimension`.
3. `moveByKey`:

```ts
  const moveByKey = (lane: string, dir: -1 | 1) => {
    const reorder = propsRef.current.onReorder
    if (!reorder) return
    const o = orderRef.current
    const i = o.indexOf(lane)
    if (i < 0) return
    if (dir < 0 && i > 0) reorder(lane, o[i - 1])
    if (dir > 0 && i < o.length - 1) reorder(lane, o[i + 2] ?? null)
  }
```

4. The pin combobox:

```tsx
          suggest={(t, s) => (typeof props.lanesBy === 'string'
            ? props.suggestValues?.(props.lanesBy, t, s) ?? Promise.resolve([])
            : Promise.resolve([]))}
          suggestKey={['stream', 'pin', props.suggestValues?.scope ?? '', dimensionLabel(props.lanesBy)]} />
```

5. Colour menu buttons call `props.onColour?.(menu.lane, null)` / `props.onColour?.(menu.lane, c)`.
6. Render rows with `<LaneRow … reorderable={!!props.onReorder} colourable={!!props.onColour} />`; add `reorderable: boolean` and `colourable: boolean` to `LaneRowProps` and the destructuring.
7. In `LaneRow`'s effect: `if (!el || isOther || !reorderable) return`, dependencies `[key, isOther, reorderable, orderRef, propsRef]`, and in `onDrop`: `if (result) propsRef.current?.onReorder?.(moved, result.before)`.
8. In `LaneRow`'s JSX:

```tsx
      tabIndex={isOther ? undefined : 0}
      aria-label={isOther ? undefined : reorderable ? `${lane.label}. Alt+Up or Alt+Down moves the lane.` : lane.label}
      onKeyDown={e => {
        if (!reorderable || isOther || !e.altKey || e.target !== e.currentTarget) return
        if (e.key === 'ArrowUp' || e.key === 'ArrowDown') {
          e.preventDefault()
          onMoveKey(key, e.key === 'ArrowUp' ? -1 : 1)
        }
      }}
```

and wrap the colour button in `{!isOther && colourable && (…)}` and the grip `<svg className="sv-grip">` in `{!isOther && reorderable && (…)}`.

`streamDraw.ts`:
1. In `DrawLane` add:

```ts
  /** The preview's marks: a miss is drawn hollow, a conflict with an outline (shape, not colour alone). */
  markOf?(e: StreamEvent): 'hollow' | 'outline' | null
  /** The outline's colour (defaults to the event's). */
  markColour?: string
```

2. Replace the loop body of `drawLaneMarkers`:

```ts
  for (const e of lane.events) {
    const t = eventTime(e)
    if (t < view.t0 || t >= view.t1) continue
    ctx.globalAlpha = lane.isDimmed(e) || (lane.highlight != null && (e.colour ?? NONE_LANE) !== lane.highlight) ? FADED_ALPHA : 1
    const colour = e.colour === null || e.colour === NONE_LANE ? lane.colour : lane.colourOf(e.colour)
    const x = snap(xAt(t, view, size.w), size.dpr) - 1
    const mark = lane.markOf?.(e) ?? null
    if (mark === 'hollow') {
      ctx.strokeStyle = colour
      ctx.lineWidth = 1
      ctx.strokeRect(x - 1, y + 0.5, 4, markH - 1)
    } else {
      ctx.fillStyle = colour
      ctx.fillRect(x, y, 2, markH)
      if (mark === 'outline') {
        ctx.strokeStyle = lane.markColour ?? colour
        ctx.lineWidth = 1
        ctx.strokeRect(x - 2, y - 2, 6, markH + 4)
      }
    }
  }
```

`StreamCanvas.tsx`: add to `StreamCanvasProps`:

```ts
  /** The editor preview: per event, a hollow (miss) or outlined (conflict) mark. */
  markOf?: (e: StreamEvent) => 'hollow' | 'outline' | null
```

and in the `scratch` literal add `markOf: p.markOf, markColour: colors.text,`.

- [ ] **Step 4: Run tests to verify they pass**

Run: `cd ui && pnpm vitest run src/components/stream`
Expected: PASS (the new tests and every existing stream test).

- [ ] **Step 5: Type check**

Run: `cd ui && pnpm exec tsc -b; rm -f tsconfig.tsbuildinfo`
Expected: no errors.

- [ ] **Step 6: Commit**

```bash
git add ui/src/components/stream/StreamLegend.tsx ui/src/components/stream/StreamLanes.tsx ui/src/components/stream/streamDraw.ts \
  ui/src/components/stream/StreamCanvas.tsx ui/src/components/stream/StreamPreviewProps.test.tsx \
  ui/src/components/stream/streamDrawMarks.test.ts
git commit -m "Stream components: optional reorder/colour, a preview legend dimension, hollow and outlined marks

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task P1-21: The ordered rule list — drag, keyboard, inline edit, add, undo

**Files:**
- Create: `ui/src/components/rules/rules.css`
- Create: `ui/src/components/rules/RuleForm.tsx`
- Create: `ui/src/components/rules/RuleList.tsx`
- Test: `ui/src/components/rules/RuleList.test.tsx`

**Interfaces:**
- Consumes: `Draft`, `DraftAction`, `DraftRule`, `NewRule`, `rowMarker`, `removedRules`, `draftReducer`, `newDraft` (P1-16); `RuleKind`, `RuleIssue`, `issuesFor`, `SOURCES` (P1-16); `StreamCombobox` (existing).
- Produces:
  - `RuleForm.tsx`: `interface RuleFormOptions { valuePaths: string[]; headerKeys(q: string, signal: AbortSignal): Promise<string[]>; scope: string }`; `RuleForm(props: { kind: RuleKind; initial: NewRule; submitLabel: string; options: RuleFormOptions; lockedType?: boolean; onSubmit(rule: NewRule): void; onCancel?(): void; idPrefix: string })`; `EMPTY_RULE: NewRule`.
  - `RuleList.tsx`: `moveTarget(keys, moved, target, edge): number | null`; `RuleList(props: RuleListProps)` with `RuleListProps = { kind; draft; dispatch; issues: RuleIssue[]; stats: Map<string, string>; conflicts: Map<string, number>; readOnly: boolean; form: RuleFormOptions; focusKey: string | null; emptyText: string; lockedTypes?: Set<string>; addSeed?: NewRule | null }`.
  - CSS classes `rule-editor`, `rule-editor-body` (container query at 1100 px), `rl-*`, `re-*`.

- [ ] **Step 1: Write the failing test**

```tsx
// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from 'vitest'
import { act, cleanup, fireEvent, render, screen, within } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { useReducer } from 'react'
import { draftReducer, newDraft, type DraftRule } from '../../lib/ruleDraft'
import { entityMatcherKind } from '../../lib/ruleKinds'
import { moveTarget, RuleList } from './RuleList'

const dnd = vi.hoisted(() => ({
  targets: new Map<string, { onDrop: (a: unknown) => void }>(),
}))
vi.mock('@atlaskit/pragmatic-drag-and-drop/adapter/element-adapter', () => ({
  draggable: () => () => {},
  dropTargetForElements: (cfg: { element: HTMLElement; onDrop: (a: unknown) => void }) => {
    dnd.targets.set(cfg.element.dataset.key!, cfg)
    return () => dnd.targets.delete(cfg.element.dataset.key!)
  },
}))
vi.mock('@atlaskit/pragmatic-drag-and-drop-hitbox/closest-edge/extract-closest-edge', () => ({
  extractClosestEdge: (data: Record<string, unknown>) => data.edge ?? null,
}))
vi.mock('@atlaskit/pragmatic-drag-and-drop-hitbox/closest-edge/attach-closest-edge', () => ({
  attachClosestEdge: (data: Record<string, unknown>) => data,
}))

const kind = entityMatcherKind('fixture')
const stored = (id: number, name: string | null, expression: string): DraftRule =>
  ({ key: `id:${id}`, id, name, source: 'value', expression, origin: 'stored' })
const base = [stored(1, 'marketSet', '$.m'), stored(2, null, '$.r'), stored(3, 'fixture', '$.f')]

function Harness({ readOnly = false }: { readOnly?: boolean }) {
  const [draft, dispatch] = useReducer(draftReducer, newDraft('v1', base))
  return (
    <QueryClientProvider client={new QueryClient()}>
      <RuleList kind={kind} draft={draft} dispatch={dispatch} issues={kind.validate(draft.rules)} stats={new Map([['id:1', 'marketSet · 412 of 500 messages']])}
        conflicts={new Map([['id:3', 2]])} readOnly={readOnly} focusKey={null} emptyText="No matchers"
        form={{ valuePaths: ['$.coverage.fixtureId'], headerKeys: async () => [], scope: 'feed' }} />
    </QueryClientProvider>
  )
}

const rowNames = () => screen.getAllByRole('listitem').filter(li => li.dataset.key).map(li => li.getAttribute('aria-label'))

afterEach(() => { cleanup(); dnd.targets.clear() })

describe('RuleList', () => {
  it.each([
    [['a', 'b', 'c'], 'a', 'c', 'bottom', 2],
    [['a', 'b', 'c'], 'c', 'a', 'top', 0],
    [['a', 'b', 'c'], 'a', 'b', 'top', null],
    [['a', 'b', 'c'], 'a', 'a', 'top', null],
  ] as const)('moveTarget(%j, %s onto %s %s) = %s', (keys, moved, target, edge, to) => {
    expect(moveTarget([...keys], moved, target, edge)).toBe(to)
  })

  it('shows rows with their position, stat line and conflict badge', () => {
    render(<Harness />)
    expect(rowNames()).toEqual(['Matcher 1, marketSet', 'Matcher 2, #2', 'Matcher 3, fixture'])
    expect(screen.getByText('marketSet · 412 of 500 messages')).toBeTruthy()
    expect(screen.getByText('2 conflicts')).toBeTruthy()
    expect(screen.getByRole('button', { name: 'Reorder matcher 2, #2' })).toBeTruthy()
  })

  it('Alt+ArrowUp moves the focused row, keeps focus and announces it', () => {
    render(<Harness />)
    const row = screen.getAllByRole('listitem').find(li => li.dataset.key === 'id:3')!
    expect(row.getAttribute('aria-keyshortcuts')).toBe('Alt+ArrowUp Alt+ArrowDown')
    row.focus()
    fireEvent.keyDown(row, { key: 'ArrowUp', altKey: true })
    expect(rowNames()).toEqual(['Matcher 1, marketSet', 'Matcher 2, fixture', 'Matcher 3, #3'])
    expect(screen.getByText('Matcher 3 moved to position 2')).toBeTruthy()
    expect(document.activeElement?.getAttribute('data-key')).toBe('id:3')
  })

  it('Move up / Move down in the overflow menu', () => {
    render(<Harness />)
    fireEvent.click(screen.getByRole('button', { name: 'More actions for matcher marketSet' }))
    fireEvent.click(screen.getByRole('menuitem', { name: 'Move down' }))
    expect(rowNames()[1]).toBe('Matcher 2, marketSet')
  })

  it('a drop reorders through pragmatic-drag-and-drop', () => {
    render(<Harness />)
    act(() => dnd.targets.get('id:3')!.onDrop({ source: { data: { key: 'id:1' } }, self: { data: { edge: 'bottom' } } }))
    expect(rowNames()).toEqual(['Matcher 1, #1', 'Matcher 2, fixture', 'Matcher 3, marketSet'])
  })

  it('edits inline: Enter applies, Escape cancels', () => {
    render(<Harness />)
    fireEvent.click(screen.getByRole('button', { name: 'Edit matcher #2' }))
    const name = screen.getByLabelText('Name')
    fireEvent.change(name, { target: { value: 'resultSet' } })
    fireEvent.keyDown(name, { key: 'Enter' })
    expect(rowNames()[1]).toBe('Matcher 2, resultSet')
    expect(screen.getAllByText('edited').length).toBe(1)
    fireEvent.click(screen.getByRole('button', { name: 'Edit matcher resultSet' }))
    fireEvent.change(screen.getByLabelText('Name'), { target: { value: 'nope' } })
    fireEvent.keyDown(screen.getByLabelText('Name'), { key: 'Escape' })
    expect(rowNames()[1]).toBe('Matcher 2, resultSet')
  })

  it('a deleted stored rule is listed with Undo, which keeps its id', () => {
    render(<Harness />)
    fireEvent.click(screen.getByRole('button', { name: 'Delete matcher #2' }))
    const removed = screen.getByText(/Removed: #2/)
    expect(screen.getByText(/re-adding creates a new matcher id/)).toBeTruthy()
    fireEvent.click(within(removed.closest('li')!).getByRole('button', { name: 'Undo' }))
    expect(rowNames()).toEqual(['Matcher 1, marketSet', 'Matcher 2, #2', 'Matcher 3, fixture'])
  })

  it('adds a rule from the add row', () => {
    render(<Harness />)
    fireEvent.change(screen.getByLabelText('New matcher source'), { target: { value: 'key' } })
    fireEvent.click(screen.getByRole('button', { name: 'Add' }))
    expect(rowNames()[3]).toBe('Matcher 4, #4')
    expect(screen.getAllByText('added').length).toBe(1)
  })

  it('marks a duplicate as never reached', () => {
    render(<Harness />)
    fireEvent.change(screen.getByLabelText('New matcher expression'), { target: { value: '$.m' } })
    fireEvent.keyDown(screen.getByLabelText('New matcher expression'), { key: 'Enter' })
    expect(screen.getByText('never reached: same as #1')).toBeTruthy()
  })

  it('read-only hides the add row and disables the handles', () => {
    render(<Harness readOnly />)
    expect(screen.queryByRole('button', { name: 'Add' })).toBeNull()
    expect((screen.getByRole('button', { name: 'Reorder matcher 1, marketSet' }) as HTMLButtonElement).disabled).toBe(true)
  })
})
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cd ui && pnpm vitest run src/components/rules/RuleList.test.tsx`
Expected: FAIL (module not found).

- [ ] **Step 3: Implement**

`ui/src/components/rules/rules.css`:

```css
/* Matcher editor (spec 4): two columns that stack below 1100 px of the editor's own width (container query). */
.rule-editor { container-type: inline-size; display: flex; flex-direction: column; gap: 12px; }
.rule-editor-body { display: grid; grid-template-columns: minmax(340px, 2fr) 3fr; gap: 16px; align-items: start; }
@container (max-width: 1100px) { .rule-editor-body { grid-template-columns: 1fr; } }
.re-header { display: flex; flex-wrap: wrap; justify-content: space-between; gap: 8px; align-items: flex-start; }
.re-actions { display: flex; gap: 8px; align-items: center; }
.re-banner { padding: 8px 12px; border-radius: 6px; background: var(--surface-raised); border: 1px solid var(--rule); font-size: 13px; }
.re-banner.warn { border-color: var(--signal-warn-ink); }
.re-banner.error { border-color: var(--signal-error); }
.re-stale { opacity: 0.55; }
.re-preview { display: flex; flex-direction: column; gap: 10px; min-width: 0; }
.re-toggles { display: flex; flex-wrap: wrap; gap: 8px; align-items: center; }
.re-lanes { height: 300px; display: grid; grid-template-columns: 200px 1fr; border: 1px solid var(--rule); border-radius: 6px; overflow: hidden; }
.re-table { width: 100%; border-collapse: collapse; font-size: 12px; }
.re-table th, .re-table td { text-align: left; padding: 4px 8px; border-bottom: 1px solid var(--rule); }
.re-table tr[aria-selected="true"] { background: var(--surface-raised); }
.re-panel { border: 1px solid var(--rule); border-radius: 6px; padding: 10px; display: flex; flex-direction: column; gap: 6px; }
.re-json { font-family: var(--font-mono); font-size: 12px; white-space: pre; overflow-x: auto; }
.re-pick { opacity: 0; margin-left: 8px; font-size: 11px; }
.re-json-line:hover .re-pick, .re-pick:focus { opacity: 1; }
.rl { display: flex; flex-direction: column; gap: 8px; }
.rl-list { list-style: none; margin: 0; padding: 0; display: flex; flex-direction: column; gap: 6px; }
.rl-row { position: relative; display: grid; grid-template-columns: auto auto auto 1fr auto auto auto auto auto; gap: 6px;
  align-items: center; padding: 6px 8px; border: 1px solid var(--rule); border-radius: 6px; background: var(--surface-paper); }
.rl-row:focus-visible { outline: 2px solid var(--accent); outline-offset: 1px; }
.rl-row.drop-top { box-shadow: inset 0 2px 0 var(--accent); }
.rl-row.drop-bottom { box-shadow: inset 0 -2px 0 var(--accent); }
.rl-handle { cursor: grab; background: none; border: none; color: var(--ink-tertiary); }
.rl-pos { font-variant-numeric: tabular-nums; color: var(--ink-secondary); }
.rl-source { font-size: 11px; padding: 0 6px; border-radius: 8px; background: var(--surface-raised); }
.rl-expr { font-family: var(--font-mono); overflow-wrap: anywhere; }
.rl-stat, .rl-issue { grid-column: 3 / -1; font-size: 12px; color: var(--ink-secondary); }
.rl-issue.error { color: var(--signal-error); }
.rl-issue.warning { color: var(--signal-warn-ink); }
.rl-marker { font-size: 11px; text-transform: uppercase; color: var(--accent); }
.rl-badge { font-size: 11px; color: var(--signal-warn-ink); border: 1px solid currentColor; border-radius: 10px; padding: 0 6px; }
.rl-menu { position: absolute; right: 8px; top: 100%; z-index: 5; display: flex; flex-direction: column; background: var(--surface-paper);
  border: 1px solid var(--rule); border-radius: 6px; padding: 4px; }
.rl-form { display: flex; flex-wrap: wrap; gap: 6px; align-items: flex-end; grid-column: 1 / -1; }
.rl-field { display: flex; flex-direction: column; font-size: 11px; color: var(--ink-secondary); gap: 2px; }
.rl-removed { font-size: 12px; color: var(--ink-secondary); list-style: none; padding: 0; margin: 0; }
.rl-sr-only { position: absolute; width: 1px; height: 1px; overflow: hidden; clip: rect(0 0 0 0); white-space: nowrap; }
```

`ui/src/components/rules/RuleForm.tsx`:

```tsx
import { useState, type KeyboardEvent } from 'react'
import { StreamCombobox } from '../stream/StreamCombobox'
import type { FieldType, LabelFrom, NewRule, RuleSource } from '../../lib/ruleDraft'
import { SOURCES, type RuleKind } from '../../lib/ruleKinds'

export interface RuleFormOptions {
  /** `source: value` suggestions (normalised field paths). */
  valuePaths: string[]
  /** `source: header` suggestions for the typed text. */
  headerKeys(q: string, signal: AbortSignal): Promise<string[]>
  /** Cache scope of the header suggestions (the topic). */
  scope: string
}

export const EMPTY_RULE: NewRule = { name: null, source: 'value', expression: '' }

const FIELD_TYPES: FieldType[] = ['string', 'long', 'double', 'boolean', 'timestamp']
const LABEL_FROM: { value: LabelFrom; label: string }[] = [
  { value: 'literal', label: 'literal label' }, { value: 'value', label: 'from the extracted value' },
  { value: 'firstKey', label: 'first object key' },
]

/** Spec 5.3: the inline editor of one rule (and the add row); Enter applies, Escape cancels. */
export function RuleForm({ kind, initial, submitLabel, options, lockedType = false, onSubmit, onCancel, idPrefix }: {
  kind: RuleKind
  initial: NewRule
  submitLabel: string
  options: RuleFormOptions
  lockedType?: boolean
  onSubmit(rule: NewRule): void
  onCancel?(): void
  idPrefix: string
}) {
  const [rule, setRule] = useState<NewRule>(initial)
  const set = (patch: Partial<NewRule>) => setRule(r => ({ ...r, ...patch }))
  const submit = (expression = rule.expression) => onSubmit({ ...rule, expression: rule.source === 'key' ? null : expression })
  const keys = (e: KeyboardEvent) => {
    if (e.key === 'Enter') {
      e.preventDefault()
      submit()
    } else if (e.key === 'Escape' && onCancel) {
      e.preventDefault()
      onCancel()
    }
  }
  const nameLabel = kind.id === 'fields' ? 'Name' : kind.id === 'tagging' ? 'Label' : 'Name'
  const showName = kind.id !== 'tagging' || (rule.labelFrom ?? 'literal') === 'literal'
  const firstKey = kind.id === 'tagging' && rule.labelFrom === 'firstKey'
  const prefixLabel = idPrefix === 'new' ? `New ${kind.noun} ` : ''
  return (
    <form className="rl-form" onSubmit={e => { e.preventDefault(); submit() }}>
      {showName && (
        <span className="rl-field"><span aria-hidden="true">{nameLabel}</span>
          <input aria-label={idPrefix === 'new' ? `New ${kind.noun} ${nameLabel.toLowerCase()}` : nameLabel}
            value={rule.name ?? ''} placeholder={kind.id === 'entity' ? 'optional' : ''} onKeyDown={keys}
            onChange={e => set({ name: e.target.value })} />
        </span>
      )}
      {kind.id === 'tagging' && (
        <span className="rl-field"><span aria-hidden="true">Label from</span>
          <select aria-label={`${prefixLabel}label from`} value={rule.labelFrom ?? 'literal'} onKeyDown={keys}
            onChange={e => {
              const labelFrom = e.target.value as LabelFrom
              set(labelFrom === 'firstKey' ? { labelFrom, source: 'value', expression: null, name: null }
                : labelFrom === 'value' ? { labelFrom, name: null } : { labelFrom })
            }}>
            {LABEL_FROM.map(o => <option key={o.value} value={o.value}>{o.label}</option>)}
          </select>
        </span>
      )}
      <span className="rl-field"><span aria-hidden="true">Source</span>
        <select aria-label={idPrefix === 'new' ? `New ${kind.noun} source` : 'Source'} value={rule.source} disabled={firstKey}
          onKeyDown={keys} onChange={e => set({ source: e.target.value as RuleSource })}>
          {SOURCES.map(s => <option key={s} value={s}>{s}</option>)}
        </select>
      </span>
      {rule.source === 'value' && !firstKey && (
        <StreamCombobox label={idPrefix === 'new' ? `New ${kind.noun} expression` : 'Expression'} value={rule.expression ?? ''}
          placeholder="$.a.b" size={28} cancelOnEscape onCancel={onCancel}
          onChange={t => set({ expression: t })} onCommit={v => { set({ expression: v }); submit(v) }}
          localOptions={t => options.valuePaths.filter(p => p.toLowerCase().includes(t.toLowerCase())).slice(0, 50).map(value => ({ value }))} />
      )}
      {rule.source === 'header' && (
        <StreamCombobox label={idPrefix === 'new' ? `New ${kind.noun} expression` : 'Expression'} value={rule.expression ?? ''}
          placeholder="header name" size={24} cancelOnEscape onCancel={onCancel}
          onChange={t => set({ expression: t })} onCommit={v => { set({ expression: v }); submit(v) }}
          suggest={(t, signal) => options.headerKeys(t, signal).then(keysFound => keysFound.map(value => ({ value })))}
          suggestKey={['rule-editor', 'header-keys', options.scope]} />
      )}
      {rule.source === 'key' && <span className="rl-expr">(the key)</span>}
      {kind.id === 'fields' && (
        <span className="rl-field"><span aria-hidden="true">Type</span>
          <select aria-label={idPrefix === 'new' ? 'New field type' : 'Type'} value={rule.type ?? 'string'} disabled={lockedType}
            title={lockedType ? "A field's type can't change (it would break its statistics); add a new name instead" : undefined}
            onKeyDown={keys} onChange={e => set({ type: e.target.value as FieldType })}>
            {FIELD_TYPES.map(t => <option key={t} value={t}>{t}</option>)}
          </select>
        </span>
      )}
      <button type="submit">{submitLabel}</button>
      {onCancel && <button type="button" onClick={onCancel}>Cancel</button>}
    </form>
  )
}
```

`ui/src/components/rules/RuleList.tsx`:

```tsx
import { useEffect, useRef, useState } from 'react'
import { draggable, dropTargetForElements } from '@atlaskit/pragmatic-drag-and-drop/adapter/element-adapter'
import { attachClosestEdge } from '@atlaskit/pragmatic-drag-and-drop-hitbox/closest-edge/attach-closest-edge'
import { extractClosestEdge } from '@atlaskit/pragmatic-drag-and-drop-hitbox/closest-edge/extract-closest-edge'
import type { Edge } from '@atlaskit/pragmatic-drag-and-drop-hitbox/types'
import { removedRules, rowMarker, type Draft, type DraftAction, type DraftRule, type NewRule } from '../../lib/ruleDraft'
import { issuesFor, type RuleIssue, type RuleKind } from '../../lib/ruleKinds'
import { EMPTY_RULE, RuleForm, type RuleFormOptions } from './RuleForm'
import './rules.css'

const RULE_DND = 'joxette:rule-row'
const cap = (s: string) => s.charAt(0).toUpperCase() + s.slice(1)

/** The index `moved` lands at when dropped on `target`'s edge (in the list without it); null when nothing changes. */
export function moveTarget(keys: string[], moved: string, target: string, edge: Edge | null): number | null {
  if (moved === target || (edge !== 'top' && edge !== 'bottom')) return null
  const rest = keys.filter(k => k !== moved)
  const t = rest.indexOf(target)
  if (t < 0) return null
  const to = edge === 'top' ? t : t + 1
  return to === keys.indexOf(moved) ? null : to
}

export interface RuleListProps {
  kind: RuleKind
  draft: Draft
  dispatch(a: DraftAction): void
  /** Client and server issues per rule key ("list" issues have key ''). */
  issues: RuleIssue[]
  /** Per rule key, the stat line of the last preview. */
  stats: Map<string, string>
  /** Per rule key, conflicts in which it is the later, disagreeing rule. */
  conflicts: Map<string, number>
  readOnly: boolean
  form: RuleFormOptions
  /** A row to focus and scroll into view (a rule just added by a pick or a suggestion). */
  focusKey: string | null
  emptyText: string
  /** Indexed fields: stored names whose type is locked. */
  lockedTypes?: Set<string>
  /** A rule to put in the add row (a suggestion's Edit). */
  addSeed?: NewRule | null
}

/** Spec 5.3 / 13: the ordered rule list. */
export function RuleList(p: RuleListProps) {
  const [editing, setEditing] = useState<string | null>(null)
  const [menu, setMenu] = useState<string | null>(null)
  const [announce, setAnnounce] = useState('')
  const rows = useRef(new Map<string, HTMLLIElement>())
  const refocus = useRef<string | null>(null)
  const keys = p.draft.rules.map(r => r.key)
  const keysRef = useRef(keys)
  keysRef.current = keys

  useEffect(() => {
    const k = refocus.current ?? p.focusKey
    refocus.current = null
    if (!k) return
    const el = rows.current.get(k)
    el?.focus()
    el?.scrollIntoView?.({ block: 'nearest' })
  }, [p.draft, p.focusKey])

  const move = (key: string, to: number) => {
    const from = keysRef.current.indexOf(key)
    if (from < 0 || to < 0 || to >= keysRef.current.length || to === from) return
    refocus.current = key
    setMenu(null)
    p.dispatch({ type: 'move', key, to })
    setAnnounce(`${cap(p.kind.noun)} ${from + 1} moved to position ${to + 1}`)
  }

  const listIssues = p.issues.filter(i => i.key === '')
  const removed = removedRules(p.draft)
  return (
    <div className="rl">
      {listIssues.map(i => <div key={i.message} className={`rl-issue ${i.severity}`} role="alert">{i.message}</div>)}
      <ol role="list" className="rl-list" aria-label={`${cap(p.kind.nounPlural)} in evaluation order`}>
        {p.draft.rules.length === 0 && <li className="rl-empty">{p.emptyText}</li>}
        {p.draft.rules.map((r, i) => (
          <RuleRow key={r.key} rule={r} index={i} props={p} keysRef={keysRef} editing={editing === r.key}
            menuOpen={menu === r.key} onEdit={on => setEditing(on ? r.key : null)} onMenu={on => setMenu(on ? r.key : null)}
            onMove={move} register={el => { if (el) rows.current.set(r.key, el); else rows.current.delete(r.key) }} />
        ))}
      </ol>
      {removed.length > 0 && (
        <ul className="rl-removed" aria-label="Removed rules">
          {removed.map(r => {
            const position = p.draft.base.findIndex(b => b.key === r.key)
            return (
              <li key={r.key}>
                Removed: #{position + 1} {p.kind.label(r, position)}{' '}
                <button type="button" onClick={() => p.dispatch({ type: 'undoDelete', key: r.key })}>Undo</button>
                {r.id != null && <span> (re-adding creates a new {p.kind.noun} id; use Undo to keep the old one)</span>}
              </li>
            )
          })}
        </ul>
      )}
      {!p.readOnly && (
        <RuleForm key={`add-${p.draft.rules.length}-${p.addSeed ? JSON.stringify(p.addSeed) : ''}`} kind={p.kind}
          initial={p.addSeed ?? EMPTY_RULE} submitLabel="Add" options={p.form}
          idPrefix="new" onSubmit={rule => p.dispatch({ type: 'add', rule })} />
      )}
      <div className="rl-sr-only" aria-live="polite">{announce}</div>
    </div>
  )
}

function RuleRow({ rule, index, props: p, keysRef, editing, menuOpen, onEdit, onMenu, onMove, register }: {
  rule: DraftRule
  index: number
  props: RuleListProps
  keysRef: React.RefObject<string[]>
  editing: boolean
  menuOpen: boolean
  onEdit(on: boolean): void
  onMenu(on: boolean): void
  onMove(key: string, to: number): void
  register(el: HTMLLIElement | null): void
}) {
  const ref = useRef<HTMLLIElement | null>(null)
  const handle = useRef<HTMLButtonElement | null>(null)
  const [edge, setEdge] = useState<Edge | null>(null)
  const onMoveRef = useRef(onMove)
  onMoveRef.current = onMove
  const label = p.kind.label(rule, index)
  const noun = p.kind.noun

  useEffect(() => {
    const el = ref.current
    const h = handle.current
    if (!el || !h || p.readOnly) return
    const stopDrag = draggable({ element: el, dragHandle: h, getInitialData: () => ({ [RULE_DND]: true, key: rule.key }) })
    const stopDrop = dropTargetForElements({
      element: el,
      canDrop: ({ source }) => source.data[RULE_DND] === true,
      getData: ({ input }) => attachClosestEdge({ [RULE_DND]: true, key: rule.key }, { element: el, input, allowedEdges: ['top', 'bottom'] }),
      onDrag: ({ self, source }) => setEdge(source.data.key === rule.key ? null : extractClosestEdge(self.data)),
      onDragLeave: () => setEdge(null),
      onDrop: ({ self, source }) => {
        setEdge(null)
        const moved = source.data.key
        if (typeof moved !== 'string') return
        const to = moveTarget(keysRef.current ?? [], moved, rule.key, extractClosestEdge(self.data))
        if (to != null) onMoveRef.current(moved, to)
      },
    })
    return () => { stopDrag(); stopDrop() }
  }, [rule.key, p.readOnly, keysRef])

  const marker = rowMarker(p.draft, rule)
  const conflicts = p.conflicts.get(rule.key) ?? 0
  const rowIssues = issuesFor(p.issues, rule.key)
  return (
    <li ref={el => { ref.current = el; register(el) }} tabIndex={0} data-key={rule.key}
      className={`rl-row${edge ? ` drop-${edge}` : ''}`} aria-label={`${cap(noun)} ${index + 1}, ${label}`}
      aria-keyshortcuts="Alt+ArrowUp Alt+ArrowDown"
      onKeyDown={e => {
        if (e.target !== e.currentTarget || !e.altKey || p.readOnly) return
        if (e.key === 'ArrowUp') { e.preventDefault(); onMove(rule.key, index - 1) }
        if (e.key === 'ArrowDown') { e.preventDefault(); onMove(rule.key, index + 1) }
      }}>
      {editing ? (
        <RuleForm kind={p.kind} initial={{ name: rule.name, labelFrom: rule.labelFrom, source: rule.source, expression: rule.expression, type: rule.type }}
          submitLabel="Apply" options={p.form} idPrefix={rule.key} lockedType={p.lockedTypes?.has(rule.key) ?? false}
          onCancel={() => { onEdit(false); ref.current?.focus() }}
          onSubmit={patch => { p.dispatch({ type: 'edit', key: rule.key, patch }); onEdit(false); ref.current?.focus() }} />
      ) : (
        <>
          <button ref={handle} type="button" className="rl-handle" aria-label={`Reorder ${noun} ${index + 1}, ${label}`}
            disabled={p.readOnly}>⠿</button>
          <span className="rl-pos">{index + 1}</span>
          <span className="rl-source">{rule.source}</span>
          <code className="rl-expr">{rule.source === 'key' ? '(the key)' : rule.labelFrom === 'firstKey' ? 'first object key' : rule.expression}</code>
          {marker && <span className="rl-marker">{marker}</span>}
          {conflicts > 0 ? <span className="rl-badge">{conflicts} conflicts</span> : <span />}
          <button type="button" aria-label={`Edit ${noun} ${label}`} disabled={p.readOnly} onClick={() => onEdit(true)}>✎</button>
          <button type="button" aria-label={`Delete ${noun} ${label}`} disabled={p.readOnly}
            onClick={() => p.dispatch({ type: 'delete', key: rule.key })}>×</button>
          <button type="button" aria-label={`More actions for ${noun} ${label}`} aria-haspopup="menu" aria-expanded={menuOpen}
            disabled={p.readOnly} onClick={() => onMenu(!menuOpen)}>⋯</button>
          <div className="rl-stat">{p.stats.get(rule.key) ?? `${label} · not in the preview yet`}</div>
          {rowIssues.map(issue => <div key={issue.message} className={`rl-issue ${issue.severity}`}>{issue.message}</div>)}
          {menuOpen && (
            <div role="menu" className="rl-menu" aria-label={`Actions for ${noun} ${label}`}>
              <button type="button" role="menuitem" disabled={index === 0} onClick={() => onMove(rule.key, index - 1)}>Move up</button>
              <button type="button" role="menuitem" disabled={index === (keysRef.current?.length ?? 0) - 1}
                onClick={() => onMove(rule.key, index + 1)}>Move down</button>
            </div>
          )}
        </>
      )}
    </li>
  )
}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `cd ui && pnpm vitest run src/components/rules/RuleList.test.tsx`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add ui/src/components/rules/rules.css ui/src/components/rules/RuleForm.tsx ui/src/components/rules/RuleList.tsx \
  ui/src/components/rules/RuleList.test.tsx
git commit -m "UI: ordered rule list with drag, Alt+arrow reorder, inline edit, add row and undo

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task P1-22: Preview panels — lanes, coverage, messages table, selected message, suggestions

**Files:**
- Create: `ui/src/components/rules/PreviewLanes.tsx`
- Create: `ui/src/components/rules/CoverageTable.tsx`
- Create: `ui/src/components/rules/PreviewMessagesTable.tsx`
- Create: `ui/src/components/rules/SelectedMessagePanel.tsx`
- Create: `ui/src/components/rules/SuggestionsPanel.tsx`
- Test: `ui/src/components/rules/PreviewPanels.test.tsx`

**Interfaces:**
- Consumes: `PreviewLane`, `MessageView`, `CoverageRow`, `MISS`, `fmtCount` (P1-19); `StreamCanvas`, `StreamLanes`, `ColourLegend` with the P1-20 props; `previewValue`, `JsonLine` (streamJsonLines); `jaywayPath`, `fieldPathOf`, `proposeFieldName`, `proposeFieldType` (P1-17); `HEADER_NAME` (P1-16); `ruleEditorApi.record`, `SuppliedMessage`, `PreviewSuggestion` (P1-15); `NewRule` (P1-16).
- Produces:
  - `PreviewLanes({ topic, lanes, caption, selectedKey, onSelect, markOf, legendLabel, ariaLabel })`, `sampleView(lanes): View`.
  - `CoverageTable({ rows, selected, onSelect })`.
  - `filterViews(views, show: 'all' | 'misses' | 'conflicts' | 'changed', messageType: string | null): MessageView[]`; `PreviewMessagesTable({ views, labels, show, messageType, selectedKey, onSelect })`.
  - `PickTarget = { mode: 'jayway' | 'field'; noun: string; takenNames: string[] }`; `SelectedMessagePanel({ topic, source, view, supplied, verdict, pick, onPick, readOnly })`.
  - `dismissedKey(topic, scope)`; `SuggestionsPanel({ topic, scope, suggestions, truncated, onAccept, onEdit })`.

- [ ] **Step 1: Write the failing test**

```tsx
// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { cleanup, fireEvent, render, screen } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import type { ReactNode } from 'react'
import type { PreviewSuggestion } from '../../api/ruleEditor'
import type { MessageView } from '../../lib/previewModel'
import { CoverageTable } from './CoverageTable'
import { filterViews } from './PreviewMessagesTable'
import { SelectedMessagePanel } from './SelectedMessagePanel'
import { SuggestionsPanel } from './SuggestionsPanel'

const wrap = (ui: ReactNode) => render(<QueryClientProvider client={new QueryClient()}>{ui}</QueryClientProvider>)

const view = (offset: number, extra: Partial<MessageView> = {}): MessageView => ({
  key: `0:${offset}`, messageType: 'marketSet', draftId: '1', winner: 0, conflicts: [], storedIds: null, changed: null,
  result: { partition: 0, offset, timestamp: '2026-12-07T10:00:00Z', entities: {}, matched: {}, fields: {}, skipped: [], conflicts: [], indexFailed: false },
  ...extra,
})

beforeEach(() => localStorage.clear())
afterEach(() => cleanup())

describe('SelectedMessagePanel', () => {
  const supplied = {
    key: 'order-1', value: '{"coverage":{"fixtureId":"14782025","live":true},"order id":"o","a":{"b":{"c":{"d":{"e":{"f":{"g":1}}}}}}}',
    headers: [{ key: 'x-fixture-id', value: '9' }, { key: 'bad key!', value: '1' }],
  }

  it('offers every scalar line, header and the key as a matcher', () => {
    const onPick = vi.fn()
    wrap(<SelectedMessagePanel topic="feed" source={{ kind: 'topics', topics: ['feed'] }} view={null} supplied={supplied}
      verdict={[]} pick={{ mode: 'jayway', noun: 'matcher', takenNames: [] }} onPick={onPick} readOnly={false} />)
    fireEvent.click(screen.getByRole('button', { name: 'Use as matcher: $.coverage.fixtureId' }))
    expect(onPick).toHaveBeenLastCalledWith({ name: null, source: 'value', expression: '$.coverage.fixtureId' })
    expect(screen.getByRole('button', { name: "Use as matcher: $['order id']" })).toBeTruthy()
    fireEvent.click(screen.getByRole('button', { name: 'Use header x-fixture-id' }))
    expect(onPick).toHaveBeenLastCalledWith({ name: null, source: 'header', expression: 'x-fixture-id' })
    fireEvent.click(screen.getByRole('button', { name: 'Use the key' }))
    expect(onPick).toHaveBeenLastCalledWith({ name: null, source: 'key', expression: null })
  })

  it('for indexed fields: only allowlisted paths of at most 6 steps, with a proposed name and type', () => {
    const onPick = vi.fn()
    wrap(<SelectedMessagePanel topic="feed" source={{ kind: 'topics', topics: ['feed'] }} view={null} supplied={supplied}
      verdict={[]} pick={{ mode: 'field', noun: 'field', takenNames: ['fixtureId'] }} onPick={onPick} readOnly={false} />)
    fireEvent.click(screen.getByRole('button', { name: 'Use as field: $.coverage.live' }))
    expect(onPick).toHaveBeenLastCalledWith({ name: 'live', source: 'value', expression: '$.coverage.live', type: 'boolean' })
    fireEvent.click(screen.getByRole('button', { name: 'Use as field: $.coverage.fixtureId' }))
    expect(onPick).toHaveBeenLastCalledWith({ name: 'fixtureId2', source: 'value', expression: '$.coverage.fixtureId', type: 'string' })
    expect(screen.queryByRole('button', { name: /order id/ })).toBeNull()
    expect(screen.queryByRole('button', { name: /\$\.a\.b\.c\.d\.e\.f\.g/ })).toBeNull()
    expect(screen.queryByRole('button', { name: 'Use header bad key!' })).toBeNull()
  })

  it('a value that is not JSON offers key and header picks only', () => {
    wrap(<SelectedMessagePanel topic="feed" source={{ kind: 'topics', topics: ['feed'] }} view={null}
      supplied={{ key: null, value: 'plain text', headers: [] }} verdict={['no fixture id']}
      pick={{ mode: 'jayway', noun: 'matcher', takenNames: [] }} onPick={() => {}} readOnly={false} />)
    expect(screen.getByText('value-source rules need a JSON value')).toBeTruthy()
    expect(screen.getByText('no fixture id')).toBeTruthy()
  })
})

describe('SuggestionsPanel', () => {
  const s: PreviewSuggestion = { source: 'value', expression: '$.coverage.fixtureId', group: 'coverage', groupSize: 23, present: 23,
    distinct: 9, agreesWith: { ordinal: 0, agreeing: 40, compared: 40 }, nameHint: true }

  it('renders, accepts, edits and dismisses (remembered per topic and type)', () => {
    const onAccept = vi.fn()
    const onEdit = vi.fn()
    wrap(<SuggestionsPanel topic="feed" scope="fixture" suggestions={[s]} truncated={false} onAccept={onAccept} onEdit={onEdit} />)
    expect(screen.getByText('value · in 23 of 23 coverage messages · 9 distinct ids · agrees with matcher 1')).toBeTruthy()
    fireEvent.click(screen.getByRole('button', { name: 'Accept $.coverage.fixtureId' }))
    expect(onAccept).toHaveBeenCalledWith(s)
    fireEvent.click(screen.getByRole('button', { name: 'Edit $.coverage.fixtureId' }))
    expect(onEdit).toHaveBeenCalledWith(s)
    fireEvent.click(screen.getByRole('button', { name: 'Dismiss $.coverage.fixtureId' }))
    expect(screen.queryByText('$.coverage.fixtureId')).toBeNull()
    cleanup()
    wrap(<SuggestionsPanel topic="feed" scope="fixture" suggestions={[s]} truncated={false} onAccept={onAccept} onEdit={onEdit} />)
    expect(screen.queryByText('$.coverage.fixtureId')).toBeNull()
  })
})

describe('CoverageTable and the messages filter', () => {
  it('a row filters the messages table to its type', () => {
    const onSelect = vi.fn()
    render(<CoverageTable rows={[{ messageType: 'coverage', messages: 23, caughtBy: [], uncovered: 23, conflicts: [] }]}
      selected={null} onSelect={onSelect} />)
    fireEvent.click(screen.getByRole('button', { name: 'Show the coverage messages' }))
    expect(onSelect).toHaveBeenCalledWith('coverage')
  })

  it.each([
    ['all', null, [1, 2, 3, 4]],
    ['misses', null, [2]],
    ['conflicts', null, [3]],
    ['changed', null, [4]],
    ['all', 'coverage', [2]],
  ] as const)('show=%s type=%s', (show, type, offsets) => {
    const views = [view(1), view(2, { winner: null, draftId: null, messageType: 'coverage' }),
      view(3, { conflicts: [{ later: 1, winner: 0, laterId: '9', winnerId: '1' }] }), view(4, { changed: 'changed' })]
    expect(filterViews(views, show, type).map(v => v.result.offset)).toEqual(offsets)
  })
})
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cd ui && pnpm vitest run src/components/rules/PreviewPanels.test.tsx`
Expected: FAIL (modules not found).

- [ ] **Step 3: Implement**

`ui/src/components/rules/PreviewLanes.tsx`:

```tsx
import { useEffect, useMemo, useState } from 'react'
import type { StreamEvent } from '../../api/streamTimeline'
import { MISS, type PreviewLane } from '../../lib/previewModel'
import { ABS_MAX_SPAN_MS, ABS_MIN_SPAN_MS } from '../../stores/timeWindow'
import { StreamCanvas, type CanvasLane } from '../stream/StreamCanvas'
import { StreamLanes, type GutterLane } from '../stream/StreamLanes'
import { ColourLegend } from '../stream/StreamLegend'
import { colourIndex, readStreamColors } from '../stream/streamDraw'
import type { View } from '../stream/streamLayout'
import { colourLegend } from '../stream/streamView'
import '../stream/stream.css'

const LANE_HEIGHT = 36
const LIMITS = { minMs: ABS_MIN_SPAN_MS, maxMs: ABS_MAX_SPAN_MS }

/** The sample's own span (spec 7.5: the view is the sample, not the global window). */
export function sampleView(lanes: PreviewLane[]): View {
  const ts = lanes.flatMap(l => l.events.map(e => Date.parse(e.timestamp)))
  if (ts.length === 0) {
    const now = Date.now()
    return { t0: now - 60_000, t1: now }
  }
  const min = Math.min(...ts)
  const max = Math.max(...ts)
  const pad = Math.max(1000, (max - min) * 0.02)
  return { t0: min - pad, t1: max + pad }
}

/**
 * Spec 7.5/7.6: the stream timeline's canvas, gutter and legend over synthesized events. Pin and hide are local; the
 * canvas is aria-hidden (the coverage and messages tables are the accessible path).
 */
export function PreviewLanes({ topic, lanes, caption, selectedKey, onSelect, markOf, legendLabel, ariaLabel }: {
  topic: string
  lanes: PreviewLane[]
  caption(l: PreviewLane): string
  /** `<partition>:<offset>` of the selected message. */
  selectedKey: string | null
  onSelect(key: string | null): void
  markOf: (e: StreamEvent) => 'hollow' | 'outline' | null
  legendLabel: string
  ariaLabel: string
}) {
  const colors = useMemo(() => readStreamColors(), [])
  const span = sampleView(lanes)
  const spanKey = `${span.t0}:${span.t1}`
  const [view, setView] = useState<View>(span)
  useEffect(() => setView(sampleView(lanes)), [spanKey])   // a new sample resets the view
  const [scrollTop, setScrollTop] = useState(0)
  const [pinned, setPinned] = useState<string[]>([])
  const [hidden, setHidden] = useState<string[]>([])
  const [highlight, setHighlight] = useState<string | null>(null)
  const [hover, setHover] = useState<string | null>(null)
  const shown = [...lanes.filter(l => pinned.includes(l.key)), ...lanes.filter(l => !pinned.includes(l.key))]
    .filter(l => !hidden.includes(l.key))
  const colourOfValue = (v: string) => (v === MISS ? colors.warn : colors.palette[colourIndex(v, colors.palette.length)])
  const canvasLanes: CanvasLane[] = shown.map((l, i) => ({
    key: l.key, label: l.label, colour: colors.palette[i % colors.palette.length], mode: 'events', buckets: [], events: l.events,
    message: null, messageTone: 'warn',
  }))
  const gutter: GutterLane[] = shown.map((l, i) => ({
    key: l.key, label: caption(l), colour: canvasLanes[i].colour, total: l.total, spanMs: view.t1 - view.t0,
    pinned: pinned.includes(l.key), status: null, error: false, isOther: l.isOther, otherValues: l.otherValues,
  }))
  return (
    <section className="re-panel" aria-label={ariaLabel}>
      <div className="re-lanes">
        <StreamLanes lanes={gutter} laneHeight={LANE_HEIGHT} scrollTop={scrollTop} onScroll={setScrollTop} palette={colors.palette}
          onPin={k => setPinned(p => (p.includes(k) ? p.filter(x => x !== k) : [...p, k]))}
          onHide={k => setHidden(h => [...h, k])} onRetry={() => {}}
          lanesBy={{ kind: 'preview', label: 'lane' }} pinned={pinned} />
        <div aria-hidden="true" style={{ position: 'relative', minWidth: 0 }}>
          <StreamCanvas lanes={canvasLanes} view={view} live={false} stepSeconds={1} laneHeight={LANE_HEIGHT} scrollTop={scrollTop}
            limits={LIMITS} compact selectedKey={selectedKey ? `${topic}:${selectedKey}` : null} trace={[]} isDimmed={() => false}
            colourOfValue={colourOfValue} colourBy={legendLabel} highlight={highlight} onHoverColour={setHover} markOf={markOf}
            onView={v => setView(v)} onSelect={e => onSelect(e ? `${e.partition}:${e.offset}` : null)} />
        </div>
      </div>
      <ColourLegend dimension={{ kind: 'preview', label: legendLabel }} entries={colourLegend(canvasLanes, view, 1)}
        current={hover} onHighlight={setHighlight} />
      {hidden.length > 0 && (
        <button type="button" onClick={() => setHidden([])}>Show {hidden.length} hidden lane{hidden.length === 1 ? '' : 's'}</button>
      )}
    </section>
  )
}
```

`ui/src/components/rules/CoverageTable.tsx`:

```tsx
import { fmtCount, type CoverageRow } from '../../lib/previewModel'

/** Spec 7.5: per stored message type; a row filters the messages table. */
export function CoverageTable({ rows, selected, onSelect }: {
  rows: CoverageRow[]
  selected: string | null
  onSelect(messageType: string | null): void
}) {
  return (
    <table className="re-table" aria-label="Coverage by message type">
      <thead>
        <tr><th>Message type</th><th>Messages</th><th>Caught by</th><th>Uncovered</th><th>Conflicts</th></tr>
      </thead>
      <tbody>
        {rows.map(r => (
          <tr key={r.messageType} aria-selected={selected === r.messageType}>
            <td>
              <button type="button" aria-label={`Show the ${r.messageType} messages`}
                onClick={() => onSelect(selected === r.messageType ? null : r.messageType)}>{r.messageType}</button>
            </td>
            <td>{fmtCount(r.messages)}</td>
            <td>{r.caughtBy.map(c => `${c.label} · ${fmtCount(c.count)}`).join(', ') || '—'}</td>
            <td>{fmtCount(r.uncovered)}</td>
            <td>{r.conflicts.length === 0 ? '0' : r.conflicts.map(c => (
              <span key={`${c.later}-${c.winner}`} title={`${c.later} gives another id than ${c.winner}`}>
                {fmtCount(c.count)} ({c.later} gives another id)
              </span>
            ))}</td>
          </tr>
        ))}
      </tbody>
    </table>
  )
}
```

`ui/src/components/rules/PreviewMessagesTable.tsx`:

```tsx
import { useRef } from 'react'
import { createColumnHelper, flexRender, tableFeatures, useTable } from '@tanstack/react-table'
import { useVirtualizer } from '@tanstack/react-virtual'
import { NO_TYPE, type MessageView } from '../../lib/previewModel'

export type ShowFilter = 'all' | 'misses' | 'conflicts' | 'changed'

export function filterViews(views: MessageView[], show: ShowFilter, messageType: string | null): MessageView[] {
  return views.filter(v => {
    if (messageType != null && (v.messageType ?? NO_TYPE) !== messageType) return false
    switch (show) {
      case 'misses': return v.winner == null
      case 'conflicts': return v.conflicts.length > 0
      case 'changed': return v.changed != null
      default: return true
    }
  })
}

const features = tableFeatures({})
const col = createColumnHelper<typeof features, MessageView>()

/** Spec 7.5: the accessible equivalent of the canvas (TanStack Table, virtual rows). */
export function PreviewMessagesTable({ views, labels, show, messageType, selectedKey, onSelect }: {
  views: MessageView[]
  labels: string[]
  show: ShowFilter
  messageType: string | null
  selectedKey: string | null
  onSelect(key: string): void
}) {
  const rowsShown = filterViews(views, show, messageType)
  const columns = col.columns([
    col.accessor('key', { header: 'Time', cell: i => i.row.original.result.timestamp.slice(11, 23) }),
    col.accessor('result', { header: 'Partition:offset', cell: i => i.row.original.key }),
    col.accessor('messageType', { header: 'Message type', cell: i => i.row.original.messageType ?? NO_TYPE }),
    col.accessor('draftId', { header: 'Draft id', cell: i => i.row.original.draftId ?? '—' }),
    col.accessor('winner', {
      header: 'Deciding matcher',
      cell: i => (i.row.original.winner == null ? '—' : labels[i.row.original.winner] ?? `#${i.row.original.winner + 1}`),
    }),
    col.accessor('storedIds', {
      header: 'Stored id(s)',
      cell: i => (i.row.original.storedIds == null ? 'not compared' : i.row.original.storedIds.join(', ') || 'none'),
    }),
    col.accessor('changed', {
      header: 'Marker',
      cell: i => {
        const v = i.row.original
        return [v.winner == null ? 'miss' : null, v.conflicts.length > 0 ? 'conflict' : null, v.changed,
          v.result.indexFailed ? 'indexFailed' : null].filter(Boolean).join(' · ')
      },
    }),
  ])
  const table = useTable({ features, data: rowsShown, columns })
  const scrollRef = useRef<HTMLDivElement>(null)
  const rows = table.getRowModel().rows
  const virtualizer = useVirtualizer({ count: rows.length, getScrollElement: () => scrollRef.current, estimateSize: () => 28, overscan: 12 })
  const items = virtualizer.getVirtualItems()
  const top = items.length > 0 ? items[0].start : 0
  const bottom = items.length > 0 ? virtualizer.getTotalSize() - items[items.length - 1].end : 0
  return (
    <div ref={scrollRef} style={{ maxHeight: 360, overflow: 'auto' }}>
      <table className="re-table" aria-label="Previewed messages" aria-rowcount={rows.length}>
        <thead>
          {table.getHeaderGroups().map(hg => (
            <tr key={hg.id}>{hg.headers.map(h => <th key={h.id}>{flexRender(h.column.columnDef.header, h.getContext())}</th>)}</tr>
          ))}
        </thead>
        <tbody>
          {top > 0 && <tr style={{ height: top }} />}
          {items.map(item => {
            const row = rows[item.index]
            const key = row.original.key
            return (
              <tr key={row.id} aria-selected={selectedKey === key} tabIndex={0} onClick={() => onSelect(key)}
                onKeyDown={e => { if (e.key === 'Enter') onSelect(key) }}>
                {row.getVisibleCells().map(c => <td key={c.id}>{flexRender(c.column.columnDef.cell, c.getContext())}</td>)}
              </tr>
            )
          })}
          {bottom > 0 && <tr style={{ height: bottom }} />}
        </tbody>
      </table>
    </div>
  )
}
```

`ui/src/components/rules/SelectedMessagePanel.tsx`:

```tsx
import { useQuery } from '@tanstack/react-query'
import type { Header } from '../../api/client'
import { ruleEditorApi, type SuppliedMessage } from '../../api/ruleEditor'
import type { StreamSource } from '../../api/streamTimeline'
import type { MessageView } from '../../lib/previewModel'
import type { NewRule } from '../../lib/ruleDraft'
import { HEADER_NAME } from '../../lib/ruleKinds'
import { fieldPathOf, jaywayPath, proposeFieldName, proposeFieldType } from '../../lib/rulePaths'
import { previewValue, type JsonLine } from '../stream/streamJsonLines'

export interface PickTarget { mode: 'jayway' | 'field'; noun: string; takenNames: string[] }

const SCALAR = new Set(['s', 'n', 'b'])

/**
 * Spec 6.1 / 7.10: the selected message with the draft's verdict; every scalar line, header and the key can become a
 * rule ("Use as matcher: …"). Sampled messages are fetched by position from /timeline/record (aborted on change).
 */
export function SelectedMessagePanel({ topic, source, view, supplied, verdict, pick, onPick, readOnly }: {
  topic: string
  source: StreamSource
  view: MessageView | null
  supplied: SuppliedMessage | null
  verdict: string[]
  pick: PickTarget
  onPick(rule: NewRule): void
  readOnly: boolean
}) {
  // an entity-sampled message (entity_only topic) is read from the entity type that holds it (spec 6.1)
  const recordSource: StreamSource = view?.result.storedIn ? { kind: 'entityType', type: view.result.storedIn } : source
  const record = useQuery({
    queryKey: ['preview-record', topic, JSON.stringify(recordSource), view?.key, view?.result.timestamp],
    enabled: !supplied && view != null,
    queryFn: ({ signal }) => ruleEditorApi.record(topic, recordSource,
      { partition: view!.result.partition, offset: view!.result.offset, timestamp: view!.result.timestamp }, signal),
  })
  if (!supplied && !view) return <section className="re-panel" aria-label="Selected message">Select a message to see it here.</section>
  const value = supplied ? supplied.value : record.data?.value ?? null
  const headers: Header[] = supplied ? supplied.headers : record.data?.headers ?? []
  const preview = previewValue(value)
  const pickLine = (line: JsonLine) => {
    if (pick.mode === 'jayway') return { name: null, source: 'value' as const, expression: jaywayPath(line.path) }
    const expression = fieldPathOf(line)
    if (!expression) return null
    return { name: proposeFieldName(line.path, pick.takenNames), source: 'value' as const, expression,
      type: proposeFieldType(JSON.parse(line.text)) }
  }
  return (
    <section className="re-panel" aria-label="Selected message">
      {view && <div>Partition {view.result.partition} · offset {view.result.offset} · {view.result.timestamp}
        {view.messageType ? ` · ${view.messageType}` : ''}</div>}
      {verdict.map(v => <div key={v}>{v}</div>)}
      <div>
        Key{supplied?.key ? <>: <code>{supplied.key}</code></> : null}{' '}
        {!readOnly && <button type="button" onClick={() => onPick({ name: null, source: 'key', expression: null })}>Use the key</button>}
      </div>
      {headers.length > 0 && (
        <div className="rl-stat">
          Header values that weren't UTF-8 are stored, shown and matched as base64 text; a null header value is stored as "".
        </div>
      )}
      {headers.length > 0 && (
        <ul aria-label="Headers" style={{ listStyle: 'none', padding: 0, margin: 0 }}>
          {headers.map(h => (
            <li key={h.key}>
              <code>{h.key}</code>: {h.value}{' '}
              {!readOnly && (pick.mode === 'jayway' || HEADER_NAME.test(h.key)) && (
                <button type="button" onClick={() => onPick({
                  name: pick.mode === 'field' ? proposeFieldName([h.key], pick.takenNames) : null, source: 'header', expression: h.key,
                  ...(pick.mode === 'field' ? { type: 'string' as const } : {}),
                })}>Use header {h.key}</button>
              )}
            </li>
          ))}
        </ul>
      )}
      {record.isLoading && <div>Loading the message…</div>}
      {preview?.kind === 'text' && <div>value-source rules need a JSON value<pre className="re-json">{preview.text}</pre></div>}
      {preview?.kind === 'json' && (
        <div className="re-json" aria-label="Value">
          {preview.lines.map((line, i) => {
            const offered = SCALAR.has(line.kind) && line.path.length > 0 && !readOnly ? pickLine(line) : null
            const expression = offered?.expression
            return (
              <div key={i} className="re-json-line" style={{ paddingLeft: line.indent * 7 }}>
                {line.key !== undefined && <span>{JSON.stringify(line.key)}: </span>}
                <span>{line.text}</span>{line.suffix}
                {offered && expression && (
                  <button type="button" className="re-pick" onClick={() => onPick(offered)}>Use as {pick.noun}: {expression}</button>
                )}
                {!offered && pick.mode === 'field' && SCALAR.has(line.kind) && line.path.length > 0 && (
                  <span className="re-pick" title="outside the indexed-field path subset" aria-hidden="true">—</span>
                )}
              </div>
            )
          })}
        </div>
      )}
    </section>
  )
}
```

`ui/src/components/rules/SuggestionsPanel.tsx`:

```tsx
import { useState } from 'react'
import type { PreviewSuggestion } from '../../api/ruleEditor'
import { fmtCount } from '../../lib/previewModel'

export const dismissedKey = (topic: string, scope: string): string => `joxette:rule-suggestions-dismissed:${topic}:${scope}`
const idOf = (s: PreviewSuggestion) => `${s.source}\u0000${s.expression ?? ''}\u0000${s.labelFrom ?? ''}`

function readDismissed(key: string): string[] {
  try {
    const raw = localStorage.getItem(key)
    return raw ? (JSON.parse(raw) as string[]) : []
  } catch {
    return []
  }
}

function detail(s: PreviewSuggestion): string {
  if (s.purity != null || s.entropy != null) {
    const parts = [`${s.source} · in ${fmtCount(s.present)} of ${fmtCount(s.groupSize)} messages · ${fmtCount(s.distinct)} values`]
    if (s.purity != null) parts.push(`${(s.purity * 100).toFixed(0)} % agree with the stored types`)
    return parts.join(' · ')
  }
  const parts = [`${s.source} · in ${fmtCount(s.present)} of ${fmtCount(s.groupSize)} ${s.group} messages · ${fmtCount(s.distinct)} distinct ids`]
  if (s.agreesWith) parts.push(`agrees with matcher ${s.agreesWith.ordinal + 1}`)
  return parts.join(' · ')
}

/** Spec 6.2: server suggestions with Accept / Edit / Dismiss (dismissals per browser, topic and type). */
export function SuggestionsPanel({ topic, scope, suggestions, truncated, onAccept, onEdit }: {
  topic: string
  scope: string
  suggestions: PreviewSuggestion[]
  truncated: boolean
  onAccept(s: PreviewSuggestion): void
  onEdit(s: PreviewSuggestion): void
}) {
  const key = dismissedKey(topic, scope)
  const [dismissed, setDismissed] = useState<string[]>(() => readDismissed(key))
  const shown = suggestions.filter(s => !dismissed.includes(idOf(s)))
  const dismiss = (s: PreviewSuggestion) => {
    const next = [...dismissed, idOf(s)]
    setDismissed(next)
    try {
      localStorage.setItem(key, JSON.stringify(next))
    } catch {
      // storage unavailable: dismissed for this page only
    }
  }
  return (
    <section className="re-panel" aria-label="Suggested">
      <strong>Suggested</strong>
      {truncated && <div>Suggestions skipped: the preview used most of its 10 s budget.</div>}
      {shown.length === 0 && !truncated && <div>No suggestions for this sample.</div>}
      <ul style={{ listStyle: 'none', padding: 0, margin: 0, display: 'flex', flexDirection: 'column', gap: 6 }}>
        {shown.map(s => {
          const name = s.labelFrom === 'firstKey' ? 'first object key' : s.expression ?? 'the key'
          return (
            <li key={idOf(s)}>
              <code>{name}</code>
              <div>{detail(s)}</div>
              <button type="button" aria-label={`Accept ${name}`} onClick={() => onAccept(s)}>Accept</button>{' '}
              <button type="button" aria-label={`Edit ${name}`} onClick={() => onEdit(s)}>Edit</button>{' '}
              <button type="button" aria-label={`Dismiss ${name}`} onClick={() => dismiss(s)}>Dismiss</button>
            </li>
          )
        })}
      </ul>
    </section>
  )
}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `cd ui && pnpm vitest run src/components/rules/PreviewPanels.test.tsx`
Expected: PASS.

- [ ] **Step 5: Type check and commit**

Run: `cd ui && pnpm exec tsc -b; rm -f tsconfig.tsbuildinfo`
Expected: no errors.

```bash
git add ui/src/components/rules/PreviewLanes.tsx ui/src/components/rules/CoverageTable.tsx \
  ui/src/components/rules/PreviewMessagesTable.tsx ui/src/components/rules/SelectedMessagePanel.tsx \
  ui/src/components/rules/SuggestionsPanel.tsx ui/src/components/rules/PreviewPanels.test.tsx
git commit -m "UI: preview lanes, coverage and messages tables, selected message picks, suggestions

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task P1-23: Save summary and version conflict dialogs

**Files:**
- Create: `ui/src/components/rules/SaveSummaryDialog.tsx`
- Create: `ui/src/components/rules/VersionConflictDialog.tsx`
- Test: `ui/src/components/rules/RuleDialogs.test.tsx`

**Interfaces:**
- Consumes: `ModalDialog` (existing).
- Produces:
  - `SaveSummaryDialog({ title, lines, compareDetail, waiting, previewFailed, saving, onCancel, onSave })`.
  - `VersionConflictDialog({ noun, theirs: string[], mine: string[], recreated: string[], onLoadTheirs, onKeepMine, onReview })`.

- [ ] **Step 1: Write the failing test**

```tsx
// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from 'vitest'
import { cleanup, fireEvent, render, screen } from '@testing-library/react'
import { SaveSummaryDialog } from './SaveSummaryDialog'
import { VersionConflictDialog } from './VersionConflictDialog'

afterEach(() => cleanup())

describe('SaveSummaryDialog', () => {
  it('shows the summary and saves', () => {
    const onSave = vi.fn()
    render(<SaveSummaryDialog title="Save 3 matchers for fixture?" compareDetail="20 changed · 5 gained · 2 lost"
      lines={['They apply to messages recorded from now on.', '27 of the 2,000 previewed messages would get a different fixture id than the one stored']}
      waiting={false} previewFailed={false} saving={false} onCancel={() => {}} onSave={onSave} />)
    expect(screen.getByRole('dialog', { name: 'Save 3 matchers for fixture?' })).toBeTruthy()
    expect(screen.getByText(/27 of the 2,000/).getAttribute('title')).toBe('20 changed · 5 gained · 2 lost')
    fireEvent.click(screen.getByRole('button', { name: 'Save' }))
    expect(onSave).toHaveBeenCalled()
  })

  it('says it is waiting for the preview of this draft, and when the latest one failed', () => {
    render(<SaveSummaryDialog title="t" lines={[]} compareDetail={null} waiting previewFailed saving={false}
      onCancel={() => {}} onSave={() => {}} />)
    expect(screen.getByRole('status').textContent).toBe('Waiting for the preview of this draft…')
    expect(screen.getByText(/The latest preview failed/)).toBeTruthy()
  })
})

describe('VersionConflictDialog', () => {
  it('compares both lists, names re-created rules and offers three actions', () => {
    const actions = { onLoadTheirs: vi.fn(), onKeepMine: vi.fn(), onReview: vi.fn() }
    render(<VersionConflictDialog noun="matcher" theirs={['marketSet', '#2']} mine={['marketSet', 'resultSet']}
      recreated={['#2 resultSet']} {...actions} />)
    expect(screen.getByRole('dialog', { name: 'These matchers were changed after you opened them' })).toBeTruthy()
    expect(screen.getByRole('list', { name: 'Their list' }).textContent).toContain('#2')
    expect(screen.getByRole('list', { name: 'Your draft' }).textContent).toContain('resultSet')
    expect(screen.getByText('#2 resultSet was deleted by someone else and will be re-created with a new id')).toBeTruthy()
    fireEvent.click(screen.getByRole('button', { name: 'Keep mine' }))
    fireEvent.click(screen.getByRole('button', { name: 'Load theirs' }))
    fireEvent.click(screen.getByRole('button', { name: 'Review' }))
    expect(actions.onKeepMine).toHaveBeenCalled()
    expect(actions.onLoadTheirs).toHaveBeenCalled()
    expect(actions.onReview).toHaveBeenCalled()
  })
})
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cd ui && pnpm vitest run src/components/rules/RuleDialogs.test.tsx`
Expected: FAIL (modules not found).

- [ ] **Step 3: Implement**

`ui/src/components/rules/SaveSummaryDialog.tsx`:

```tsx
import { ModalDialog } from '../ModalDialog'

/** Spec 8: what the draft would change, from the current preview, before saving forward-only. */
export function SaveSummaryDialog({ title, lines, compareDetail, waiting, previewFailed, saving, onCancel, onSave }: {
  title: string
  lines: string[]
  compareDetail: string | null
  waiting: boolean
  previewFailed: boolean
  saving: boolean
  onCancel(): void
  onSave(): void
}) {
  return (
    <ModalDialog title={title} onClose={onCancel}>
      {waiting && <div role="status">Waiting for the preview of this draft…</div>}
      {previewFailed && <div>The latest preview failed: these numbers are from an earlier draft, or missing.</div>}
      <ul>
        {lines.map(l => (
          <li key={l} title={compareDetail != null && l.includes('would get a different') ? compareDetail : undefined}>{l}</li>
        ))}
      </ul>
      <div style={{ display: 'flex', gap: 8, justifyContent: 'flex-end' }}>
        <button type="button" onClick={onCancel}>Cancel</button>
        <button type="button" disabled={saving} onClick={onSave}>{saving ? 'Saving…' : 'Save'}</button>
      </div>
    </ModalDialog>
  )
}
```

`ui/src/components/rules/VersionConflictDialog.tsx`:

```tsx
import { ModalDialog } from '../ModalDialog'

/** Spec 5.6: a 412 (or a session draft on an old base): their list next to the draft, and what to do. */
export function VersionConflictDialog({ noun, theirs, mine, recreated, onLoadTheirs, onKeepMine, onReview }: {
  noun: string
  theirs: string[]
  mine: string[]
  recreated: string[]
  onLoadTheirs(): void
  onKeepMine(): void
  onReview(): void
}) {
  return (
    <ModalDialog title={`These ${noun}s were changed after you opened them`} onClose={onReview}>
      <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: 16 }}>
        <div><strong>Theirs</strong><ol aria-label="Their list">{theirs.map((t, i) => <li key={`${i}-${t}`}>{t}</li>)}</ol></div>
        <div><strong>Yours</strong><ol aria-label="Your draft">{mine.map((m, i) => <li key={`${i}-${m}`}>{m}</li>)}</ol></div>
      </div>
      {recreated.length > 0 && (
        <ul>{recreated.map(r => <li key={r}>{r} was deleted by someone else and will be re-created with a new id</li>)}</ul>
      )}
      <div style={{ display: 'flex', gap: 8, justifyContent: 'flex-end' }}>
        <button type="button" onClick={onLoadTheirs}>Load theirs</button>
        <button type="button" onClick={onKeepMine}>Keep mine</button>
        <button type="button" onClick={onReview}>Review</button>
      </div>
    </ModalDialog>
  )
}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `cd ui && pnpm vitest run src/components/rules/RuleDialogs.test.tsx`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add ui/src/components/rules/SaveSummaryDialog.tsx ui/src/components/rules/VersionConflictDialog.tsx \
  ui/src/components/rules/RuleDialogs.test.tsx
git commit -m "UI: save summary and version conflict dialogs

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task P1-24a: Editor shell and the entity matcher route

**Files:**
- Create: `ui/src/components/rules/editorSearch.ts`
- Create: `ui/src/components/rules/editorWindow.ts`
- Create: `ui/src/components/rules/RuleEditor.tsx`
- Create: `ui/src/components/rules/EntityPreview.tsx`
- Create: `ui/src/routes/topics/$topic_.matchers.$entityType.tsx`
- Modify: `ui/src/routeTree.gen.ts` (regenerated by `pnpm build`)
- Modify: `CLAUDE.md` (UI note)
- Test: `ui/src/components/rules/editorSearch.test.ts`
- Test: `ui/src/components/rules/editorWindow.test.ts`
- Test: `ui/src/components/rules/RuleEditor.test.tsx`

**Interfaces:**
- Consumes: everything from P1-15..P1-23; the `timeWindow` store (`useTimeWindowState`, `resolveWindow`, `DEFAULT_SPAN_MS`).
- Produces:
  - `editorSearch.ts`: `EditorSearch = { view: 'hits' | 'entity'; data: 'latest' | 'window' | 'message'; sel: string | null; show: ShowFilter }`, `parseEditorSearch(search)`, `applyEditorSearch(search, patch)`, `useEditorSearch(): [EditorSearch, (patch) => void]`, `selectedKeyOf(sel)`.
  - `editorWindow.ts`: `EDITOR_DEFAULT_SPAN_MS`, `editorWindow(state, range, now)`, `useEditorWindow(source)` (used by every editor route; P2-7, P2-8).
  - `RuleEditor.tsx`: `StoredList = { version; rules }`, `PreviewContext`, `RuleEditorProps`, `RuleEditor(props)`, `serverIssues(problem, draft)` (an error `field` ending in `[i]` without a sub-field lands on the row's source).
  - `EntityPreview.tsx`: `EntityPreview(props)`, `entityRuleStats(resp, draft, type, kind)`, `entityVerdict(view, type, labels)`.
  - Route `/topics/$topic/matchers/$entityType`.

- [ ] **Step 1: Write the failing tests**

`ui/src/components/rules/editorSearch.test.ts`:

```ts
import { describe, expect, it } from 'vitest'
import { applyEditorSearch, parseEditorSearch, selectedKeyOf } from './editorSearch'

describe('editor URL state', () => {
  it.each([
    ['', { view: 'hits', data: 'latest', sel: null, show: 'all' }],
    ['?view=entity&data=window&sel=0:12@1700000000000&show=misses', { view: 'entity', data: 'window', sel: '0:12@1700000000000', show: 'misses' }],
    ['?view=bogus&data=bogus&show=bogus&sel=x', { view: 'hits', data: 'latest', sel: null, show: 'all' }],
  ] as const)('parses %s', (search, state) => {
    expect(parseEditorSearch(search)).toEqual(state)
  })

  it('writes only its own keys, keeping from/to and dropping defaults', () => {
    expect(applyEditorSearch('?from=a&to=b&view=entity', { view: 'hits', show: 'conflicts' })).toBe('?from=a&to=b&show=conflicts')
    expect(applyEditorSearch('?data=window', { data: 'latest' })).toBe('')
  })

  it('the selection key is partition:offset', () => {
    expect(selectedKeyOf('0:12@1700000000000')).toBe('0:12')
    expect(selectedKeyOf(null)).toBeNull()
  })
})
```

`ui/src/components/rules/editorWindow.test.ts`:

```ts
import { describe, expect, it } from 'vitest'
import { DEFAULT_SPAN_MS } from '../../stores/timeWindow'
import { EDITOR_DEFAULT_SPAN_MS, editorWindow } from './editorWindow'

const NOW = Date.UTC(2026, 11, 10, 12)
const HOUR = 3_600_000

describe('editorWindow', () => {
  it.each([
    ['a fixed app window', { live: false, from: NOW - 5 * HOUR, to: NOW - HOUR, spanMs: 4 * HOUR }, null, { from: NOW - 5 * HOUR, to: NOW - HOUR }],
    ['a live span the user chose', { live: true, from: null, to: null, spanMs: 6 * HOUR }, null, { from: NOW - 6 * HOUR, to: NOW }],
    ['the default live span: last 24 h', { live: true, from: null, to: null, spanMs: DEFAULT_SPAN_MS }, null,
      { from: NOW - EDITOR_DEFAULT_SPAN_MS, to: NOW }],
    ['…clipped to the recorded range', { live: true, from: null, to: null, spanMs: DEFAULT_SPAN_MS },
      { from: new Date(NOW - 3 * HOUR).toISOString(), to: new Date(NOW).toISOString() }, { from: NOW - 3 * HOUR, to: NOW }],
    ['…and never wider than 24 h', { live: true, from: null, to: null, spanMs: DEFAULT_SPAN_MS },
      { from: new Date(NOW - 90 * 24 * HOUR).toISOString(), to: null }, { from: NOW - EDITOR_DEFAULT_SPAN_MS, to: NOW }],
  ] as const)('%s', (_n, state, range, expected) => {
    expect(editorWindow(state, range, NOW)).toEqual(expected)
  })
})
```

`ui/src/components/rules/RuleEditor.test.tsx`:

```tsx
// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { ApiProblem, ruleEditorApi, type PreviewResponseBody } from '../../api/ruleEditor'
import { draftStorageKey, newDraft, saveDraft, type DraftRule } from '../../lib/ruleDraft'
import { entityMatcherKind } from '../../lib/ruleKinds'
import { saveSummary } from '../../lib/previewModel'
import { RuleEditor, type RuleEditorProps, type StoredList } from './RuleEditor'
import { entityRuleStats, entityVerdict } from './EntityPreview'

const kind = entityMatcherKind('fixture')
const stored = (id: number, name: string | null, expression: string): DraftRule =>
  ({ key: `id:${id}`, id, name, source: 'value', expression, origin: 'stored' })
const v1: StoredList = { version: 'v1', rules: [stored(1, 'marketSet', '$.m')] }
const preview = (): PreviewResponseBody => ({
  stamp: 's', messages: [], matcherHits: [], fieldSkips: {}, truncated: false, truncatedReason: null, indexEnabled: true,
  currentPlanUsable: true, conflictCheck: 'all', warnings: [], sampleId: 's-1', compare: { status: 'ok', perType: {} },
})

function setup(extra: Partial<RuleEditorProps> = {}) {
  const props: RuleEditorProps = {
    kind, topic: 'feed', scope: 'fixture', storageKey: draftStorageKey('entity', 'feed', 'fixture'), title: <h1>Matchers</h1>,
    stored: v1, storedError: null,
    save: vi.fn(async (rules: DraftRule[]) => ({ version: 'v2', rules: rules.map((r, i) => ({ ...r, id: r.id ?? 10 + i, key: `id:${r.id ?? 10 + i}`, origin: 'stored' as const })) })),
    reload: vi.fn(async () => v1),
    suggest: { type: 'fixture' }, pick: { mode: 'jayway', noun: 'matcher' }, recordSource: { kind: 'topics', topics: ['feed'] },
    valuePaths: [], headerKeys: async () => [], views: ['hits', 'entity'],
    search: { view: 'hits', data: 'latest', sel: null, show: 'all' }, onSearch: vi.fn(), supplied: null,
    window: { from: 0, to: 1 }, emptyText: 'No matchers',
    summary: ({ draft, preview: resp, labels }) => saveSummary({ type: 'fixture', resp, labels, count: draft.rules.length, renameOnly: false, renames: [] }),
    stats: (resp, draft) => entityRuleStats(resp, draft, 'fixture', kind),
    verdict: v => (v ? entityVerdict(v, 'fixture', []) : []),
    ruleFromSuggestion: s => ({ name: null, source: s.source, expression: s.expression }),
    renderPreview: () => <div>preview body</div>,
    onSaved: vi.fn(), onDirtyChange: vi.fn(),
    ...extra,
  }
  render(<QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}><RuleEditor {...props} /></QueryClientProvider>)
  return props
}

beforeEach(() => sessionStorage.clear())
afterEach(() => { cleanup(); vi.restoreAllMocks() })

describe('RuleEditor', () => {
  it('previews the stored list, then the draft at once after an add', async () => {
    const spy = vi.spyOn(ruleEditorApi, 'preview').mockResolvedValue(preview())
    setup()
    await waitFor(() => expect(spy).toHaveBeenCalledTimes(1))
    expect(spy.mock.calls[0][1]).toMatchObject({ entities: { fixture: [{ id: 1, idSource: 'value', idExpression: '$.m' }] }, sample: 500, compare: true })
    fireEvent.change(screen.getByLabelText('New matcher source'), { target: { value: 'key' } })
    fireEvent.click(screen.getByRole('button', { name: 'Add' }))
    await waitFor(() => expect(spy).toHaveBeenCalledTimes(2))
    expect(spy.mock.calls[1][1]).toMatchObject({ sampleId: 's-1' })
    expect(screen.getByText('1 unsaved changes')).toBeTruthy()
  })

  it('saves through the summary with If-Match and clears the session draft', async () => {
    vi.spyOn(ruleEditorApi, 'preview').mockResolvedValue(preview())
    const props = setup()
    fireEvent.change(screen.getByLabelText('New matcher source'), { target: { value: 'key' } })
    fireEvent.click(screen.getByRole('button', { name: 'Add' }))
    fireEvent.click(screen.getByRole('button', { name: 'Save 2 matchers' }))
    fireEvent.click(await screen.findByRole('button', { name: 'Save' }))
    await waitFor(() => expect(props.save).toHaveBeenCalledTimes(1))
    expect((props.save as ReturnType<typeof vi.fn>).mock.calls[0][1]).toBe('v1')
    await waitFor(() => expect(props.onSaved).toHaveBeenCalled())
    expect(sessionStorage.getItem(props.storageKey)).toBeNull()
  })

  it('a 412 opens the conflict dialog; Keep mine saves again on their version', async () => {
    vi.spyOn(ruleEditorApi, 'preview').mockResolvedValue(preview())
    const save = vi.fn()
      .mockRejectedValueOnce(new ApiProblem(412, { errorCode: 'ERR_PRECONDITION_FAILED', currentVersion: 'v3' }))
      .mockResolvedValueOnce({ version: 'v4', rules: [] })
    setup({ save, reload: vi.fn(async () => ({ version: 'v3', rules: [] })) })
    fireEvent.click(screen.getByRole('button', { name: 'Delete matcher marketSet' }))
    fireEvent.click(screen.getByRole('button', { name: 'Save 0 matchers' }))
    fireEvent.click(await screen.findByRole('button', { name: 'Save' }))
    fireEvent.click(await screen.findByRole('button', { name: 'Keep mine' }))
    await waitFor(() => expect(save).toHaveBeenCalledTimes(2))
    expect(save.mock.calls[1][1]).toBe('v3')
  })

  it('a 401 from the preview switches to read-only mode', async () => {
    vi.spyOn(ruleEditorApi, 'preview').mockRejectedValue(new ApiProblem(401, { errorCode: 'ERR_UNAUTHORIZED' }))
    setup()
    expect(await screen.findByText(/Changes need an API key on this deployment/)).toBeTruthy()
    expect(screen.queryByRole('button', { name: 'Add' })).toBeNull()
  })

  it('a fields 503 stamp-not-registered is treated as saved', async () => {
    vi.spyOn(ruleEditorApi, 'preview').mockResolvedValue(preview())
    const reload = vi.fn(async () => v1)
    setup({ save: vi.fn().mockRejectedValue(new ApiProblem(503, { errorCode: 'ERR_UPSTREAM_UNAVAILABLE', reason: 'stamp-not-registered' })), reload })
    fireEvent.click(screen.getByRole('button', { name: 'Delete matcher marketSet' }))
    fireEvent.click(screen.getByRole('button', { name: 'Save 0 matchers' }))
    fireEvent.click(await screen.findByRole('button', { name: 'Save' }))
    expect(await screen.findByText('Saved; this node records the topic without metadata until its next reload')).toBeTruthy()
    expect(reload).toHaveBeenCalled()
  })

  it('any other 503 keeps the draft and offers Retry', async () => {
    vi.spyOn(ruleEditorApi, 'preview').mockResolvedValue(preview())
    setup({ save: vi.fn().mockRejectedValue(new ApiProblem(503, { errorCode: 'ERR_UPSTREAM_UNAVAILABLE' })) })
    fireEvent.click(screen.getByRole('button', { name: 'Delete matcher marketSet' }))
    fireEvent.click(screen.getByRole('button', { name: 'Save 0 matchers' }))
    fireEvent.click(await screen.findByRole('button', { name: 'Save' }))
    expect(await screen.findByText(/Not saved: the service is unavailable/)).toBeTruthy()
    expect(screen.getByRole('button', { name: 'Retry' })).toBeTruthy()
    expect(screen.getByText('1 unsaved changes')).toBeTruthy()
  })

  it('a session draft on an old base opens the conflict choice', async () => {
    vi.spyOn(ruleEditorApi, 'preview').mockResolvedValue(preview())
    const old = newDraft('v0', [stored(1, 'marketSet', '$.m')])
    saveDraft(draftStorageKey('entity', 'feed', 'fixture'), { ...old, rules: [stored(1, 'renamed', '$.m')] })
    setup()
    expect(await screen.findByRole('dialog', { name: 'These matchers were changed after you opened them' })).toBeTruthy()
  })
})
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd ui && pnpm vitest run src/components/rules/editorSearch.test.ts src/components/rules/editorWindow.test.ts src/components/rules/RuleEditor.test.tsx`
Expected: FAIL (modules not found).

- [ ] **Step 3: Implement the URL state**

`ui/src/components/rules/editorSearch.ts`:

```ts
import { useRouter, useRouterState } from '@tanstack/react-router'
import { replaceUrlInPlace } from '../../hooks/replaceUrlInPlace'
import type { ShowFilter } from './PreviewMessagesTable'

/** Spec 3.2: the editor's deep-linkable state (`from`/`to` belong to TimeWindowUrlSync). */
export interface EditorSearch {
  view: 'hits' | 'entity'
  data: 'latest' | 'window' | 'message'
  sel: string | null
  show: ShowFilter
}

const SEL = /^\d+:\d+@\d+$/
const DEFAULTS: EditorSearch = { view: 'hits', data: 'latest', sel: null, show: 'all' }

export function parseEditorSearch(search: string): EditorSearch {
  const q = new URLSearchParams(search)
  const view = q.get('view')
  const data = q.get('data')
  const show = q.get('show')
  const sel = q.get('sel')
  return {
    view: view === 'entity' ? 'entity' : 'hits',
    data: data === 'window' || data === 'message' ? data : 'latest',
    sel: sel && SEL.test(sel) ? sel : null,
    show: show === 'misses' || show === 'conflicts' || show === 'changed' ? show : 'all',
  }
}

export function applyEditorSearch(search: string, patch: Partial<EditorSearch>): string {
  const q = new URLSearchParams(search)
  const next = { ...parseEditorSearch(search), ...patch }
  for (const k of ['view', 'data', 'sel', 'show'] as const) {
    const v = next[k]
    if (v == null || v === DEFAULTS[k]) q.delete(k)
    else q.set(k, v)
  }
  const s = q.toString()
  return s === '' ? '' : `?${s}`
}

export const selectedKeyOf = (sel: string | null): string | null => (sel ? sel.split('@')[0] : null)

export function useEditorSearch(): [EditorSearch, (patch: Partial<EditorSearch>) => void] {
  const router = useRouter()
  const searchStr = useRouterState({ select: s => s.location.searchStr })
  const set = (patch: Partial<EditorSearch>) => {
    const loc = router.history.location
    replaceUrlInPlace(router, `${loc.pathname}${applyEditorSearch(loc.search, patch)}${loc.hash}`)
  }
  return [parseEditorSearch(searchStr), set]
}
```

- [ ] **Step 4: Implement the shared editor window**

`ui/src/components/rules/editorWindow.ts` (the one place all three editors take their `data=window` range from):

```ts
import { useMemo } from 'react'
import { useQuery } from '@tanstack/react-query'
import { streamTimelineApi, type StreamRange, type StreamSource } from '../../api/streamTimeline'
import { DEFAULT_SPAN_MS, resolveWindow, useTimeWindowState, type TimeWindowState } from '../../stores/timeWindow'

export const EDITOR_DEFAULT_SPAN_MS = 24 * 60 * 60 * 1000

/**
 * Spec 7.1 (amended 2026-12-10): the app's current time window when one is set — a fixed window, or a live span the user
 * chose (a span other than the app default) — else the last 24 h clipped to the source's recorded range.
 */
export function editorWindow(state: TimeWindowState, range: StreamRange | null | undefined, now: number): { from: number; to: number } {
  if (!state.live || state.spanMs !== DEFAULT_SPAN_MS) {
    const w = resolveWindow(state, now)
    return { from: w.from, to: w.to }
  }
  const first = range?.from ? Date.parse(range.from) : null
  const from = Math.max(now - EDITOR_DEFAULT_SPAN_MS, first ?? now - EDITOR_DEFAULT_SPAN_MS)
  return { from: Math.min(from, now - 60_000), to: now }
}

/** Resolved once per window-store change (a live window does not move on every render, which would re-sample). */
export function useEditorWindow(source: StreamSource): { from: number; to: number } {
  const state = useTimeWindowState()
  const range = useQuery({
    queryKey: ['rule-editor', 'range', JSON.stringify(source)],
    queryFn: ({ signal }) => streamTimelineApi.range(source, signal),
  })
  return useMemo(() => editorWindow(state, range.data, Date.now()), [state, range.data])
}
```

- [ ] **Step 5: Implement the editor shell**

`ui/src/components/rules/RuleEditor.tsx`:

```tsx
import { useEffect, useMemo, useReducer, useState, type ReactNode } from 'react'
import { isProblem, type ApiProblem, type PreviewRequestBody, type PreviewResponseBody, type PreviewSuggestion,
  type SuppliedMessage } from '../../api/ruleEditor'
import type { StreamSource } from '../../api/streamTimeline'
import { useIndexPreview } from '../../hooks/useIndexPreview'
import { messageViews, type MessageView } from '../../lib/previewModel'
import { LATEST_SAMPLE, WINDOW_SAMPLE, type PreviewMode } from '../../lib/previewRequest'
import {
  changeCount, clearDraft, draftReducer, isDirty, loadDraft, newDraft, newKey, rebaseOnto, saveDraft,
  type Draft, type DraftAction, type DraftRule, type NewRule,
} from '../../lib/ruleDraft'
import type { RuleIssue, RuleKind } from '../../lib/ruleKinds'
import { ConfirmDialog } from '../ConfirmDialog'
import { selectedKeyOf, type EditorSearch } from './editorSearch'
import { RuleList } from './RuleList'
import { SaveSummaryDialog } from './SaveSummaryDialog'
import { SelectedMessagePanel, type PickTarget } from './SelectedMessagePanel'
import { SuggestionsPanel } from './SuggestionsPanel'
import { VersionConflictDialog } from './VersionConflictDialog'
import './rules.css'

export interface StoredList { version: string; rules: DraftRule[] }

export interface PreviewContext {
  preview: PreviewResponseBody | null
  stale: boolean
  draft: Draft
  labels: string[]
  search: EditorSearch
  onSearch(patch: Partial<EditorSearch>): void
  selectedKey: string | null
  onSelect(key: string | null): void
  mode: PreviewMode
  requested: number
}

export interface RuleEditorProps {
  kind: RuleKind
  topic: string
  /** Entity type for the entity editor; '' for topic-level lists. */
  scope: string
  storageKey: string
  title: ReactNode
  stored: StoredList | undefined
  storedError: Error | null
  save(rules: DraftRule[], ifMatch: string): Promise<StoredList>
  reload(): Promise<StoredList>
  suggest?: PreviewRequestBody['suggest']
  pick: Omit<PickTarget, 'takenNames'>
  recordSource: StreamSource
  valuePaths: string[]
  headerKeys(q: string, signal: AbortSignal): Promise<string[]>
  views: ('hits' | 'entity')[]
  search: EditorSearch
  onSearch(patch: Partial<EditorSearch>): void
  supplied: SuppliedMessage | null
  window: { from: number; to: number }
  windowBar?: ReactNode
  banners?(preview: PreviewResponseBody | null): ReactNode
  emptyText: string
  /** The save dialog's content; null saves at once (no routing change worth a summary). */
  summary(ctx: { draft: Draft; preview: PreviewResponseBody | null; labels: string[] }):
    { title: string; lines: string[]; compareDetail: string | null } | null
  stats(preview: PreviewResponseBody | null, draft: Draft): { stats: Map<string, string>; conflicts: Map<string, number> }
  verdict(view: MessageView | null, preview: PreviewResponseBody | null): string[]
  ruleFromSuggestion(s: PreviewSuggestion): NewRule
  renderPreview(ctx: PreviewContext): ReactNode
  /** Rows blocked by preview warnings (indexed fields' 409 conditions). */
  blocking?(preview: PreviewResponseBody | null, draft: Draft): RuleIssue[]
  onSaved(result: StoredList): void
  onDirtyChange(dirty: boolean): void
  lockedTypes?: Set<string>
}

/** A preview 400's indexed `field` (`…[i].expression`) placed on the draft's i-th rule. */
export function serverIssues(problem: ApiProblem | null, draft: Draft): RuleIssue[] {
  if (!problem) return []
  const message = problem.body?.errors?.[0]?.message ?? problem.message
  // `…[i].idExpression`, or `…[i]` for an entry without an expression (a duplicate key or firstKey rule)
  const m = problem.field ? /\[(\d+)\](?:\.(\w+))?$/.exec(problem.field) : null
  if (!m) return [{ key: '', field: 'list', message, severity: 'error' }]
  const rule = draft.rules[Number(m[1])]
  if (m[2] === undefined) return [{ key: rule?.key ?? '', field: 'source', message, severity: 'error' }]
  const fields: Record<string, RuleIssue['field']> = {
    idExpression: 'expression', expression: 'expression', idSource: 'source', source: 'source', name: 'name', type: 'type',
    labelFrom: 'labelFrom', messageType: 'name', id: 'expression',
  }
  return [{ key: rule?.key ?? '', field: fields[m[2]] ?? 'expression', message, severity: 'error' }]
}

interface Conflict { theirs: StoredList; rebased: Draft; recreated: DraftRule[] }

/** Spec 4–8: one rule list's editor (list, suggestions, preview, save) for any {@link RuleKind}. */
export function RuleEditor(p: RuleEditorProps) {
  const [draft, dispatchRaw] = useReducer(draftReducer, undefined, () => newDraft('', []))
  const [ready, setReady] = useState(false)
  const [token, setToken] = useState(0)
  const [focusKey, setFocusKey] = useState<string | null>(null)
  const [addSeed, setAddSeed] = useState<NewRule | null>(null)
  const [readOnly, setReadOnly] = useState(false)
  const [dialog, setDialog] = useState<null | 'summary' | 'discard'>(null)
  const [conflict, setConflict] = useState<Conflict | null>(null)
  const [rebased, setRebased] = useState(false)
  const [saving, setSaving] = useState(false)
  const [notice, setNotice] = useState<{ tone: 'info' | 'error'; text: string; retry: boolean } | null>(null)

  useEffect(() => {
    if (!p.stored || ready) return
    const theirs = p.stored
    const saved = loadDraft(p.storageKey)
    if (saved && saved.baseVersion === theirs.version) {
      dispatchRaw({ type: 'replace', draft: saved })
    } else {
      dispatchRaw({ type: 'reset', baseVersion: theirs.version, base: theirs.rules })
      if (saved && isDirty(saved)) {
        const r = rebaseOnto(saved, theirs.version, theirs.rules)
        setConflict({ theirs, rebased: r.draft, recreated: r.recreated })
      }
    }
    setReady(true)
  }, [p.stored, ready, p.storageKey])

  const dirty = isDirty(draft)
  useEffect(() => {
    if (!ready) return
    if (dirty) saveDraft(p.storageKey, draft)
    else clearDraft(p.storageKey)
    p.onDirtyChange(dirty)
    // eslint-disable-next-line react-hooks/exhaustive-deps -- onDirtyChange is a callback prop
  }, [draft, ready, dirty, p.storageKey])

  /** Spec 7.3: picks, accepts, reorders, deletes and adds preview at once; edits are debounced. */
  const dispatch = (a: DraftAction) => {
    dispatchRaw(a)
    if (a.type !== 'edit') setToken(t => t + 1)
  }
  const add = (rule: NewRule) => {
    const key = newKey()
    dispatch({ type: 'add', rule, key })
    setFocusKey(key)
  }

  const mode: PreviewMode = p.search.data === 'message' && p.supplied ? { data: 'message', message: p.supplied }
    : p.search.data === 'window' ? { data: 'window', from: p.window.from, to: p.window.to } : { data: 'latest' }
  const requested = mode.data === 'window' ? WINDOW_SAMPLE : mode.data === 'latest' ? LATEST_SAMPLE : 1
  const candidate = useMemo(() => p.kind.candidate(draft.rules), [p.kind, draft.rules])
  const preview = useIndexPreview({
    topic: p.topic, kind: p.kind.id, scope: p.scope, candidate, candidateKey: JSON.stringify(candidate), mode, suggest: p.suggest,
    immediateToken: token, enabled: ready && !readOnly,
  })
  useEffect(() => { if (preview.unauthorized) setReadOnly(true) }, [preview.unauthorized])

  const labels = draft.rules.map((r, i) => p.kind.label(r, i))
  const issues = [...p.kind.validate(draft.rules), ...serverIssues(preview.invalid, draft), ...(p.blocking?.(preview.data, draft) ?? [])]
  const { stats, conflicts } = p.stats(preview.data, draft)
  const hasErrors = issues.some(i => i.severity === 'error')
  const views = preview.data ? messageViews(preview.data, p.scope) : []
  const selectedKey = selectedKeyOf(p.search.sel) ?? (mode.data === 'message' ? views[0]?.key ?? null : null)
  const selected = views.find(v => v.key === selectedKey) ?? null
  const onSelect = (key: string | null) => {
    const v = key ? views.find(x => x.key === key) : null
    p.onSearch({ sel: v ? `${v.key}@${Date.parse(v.result.timestamp)}` : null })
  }

  async function doSave(d: Draft) {
    setSaving(true)
    setNotice(null)
    try {
      const result = await p.save(d.rules, d.baseVersion)
      dispatchRaw({ type: 'reset', baseVersion: result.version, base: result.rules })
      clearDraft(p.storageKey)
      setRebased(false)
      p.onSaved(result)
      setNotice({ tone: 'info', text: 'Saved. The rules apply to messages recorded from now on.', retry: false })
    } catch (e) {
      if (isProblem(e, 412)) {
        const theirs = await p.reload()
        const r = rebaseOnto(d, theirs.version, theirs.rules)
        setConflict({ theirs, rebased: r.draft, recreated: r.recreated })
      } else if (isProblem(e, 401)) {
        setReadOnly(true)
      } else if (isProblem(e, 503) && e.reason === 'stamp-not-registered') {
        const theirs = await p.reload()
        dispatchRaw({ type: 'reset', baseVersion: theirs.version, base: theirs.rules })
        clearDraft(p.storageKey)
        p.onSaved(theirs)
        setNotice({ tone: 'info', text: 'Saved; this node records the topic without metadata until its next reload', retry: false })
      } else if (isProblem(e, 503)) {
        setNotice({ tone: 'error', text: 'Not saved: the service is unavailable', retry: true })
      } else {
        setNotice({ tone: 'error', text: `Not saved: ${(e as Error).message}`, retry: false })
      }
    } finally {
      setSaving(false)
      setDialog(null)
    }
  }

  const summary = dialog === 'summary' ? p.summary({ draft, preview: preview.data, labels }) : null
  const startSave = () => {
    if (p.summary({ draft, preview: preview.data, labels })) setDialog('summary')
    else void doSave(draft)
  }
  const nounFor = (n: number) => (n === 1 ? p.kind.noun : p.kind.nounPlural)
  const previewError = preview.error
    ? isProblem(preview.error, 503)
      ? mode.data === 'window' ? 'The preview timed out reading the window: try a shorter window.' : 'The preview timed out.'
      : `The preview failed: ${preview.error.message}`
    : null
  const ctx: PreviewContext = {
    preview: preview.data, stale: preview.stale, draft, labels, search: p.search, onSearch: p.onSearch, selectedKey, onSelect, mode,
    requested,
  }

  return (
    <div className="rule-editor">
      <header className="re-header">
        <div>{p.title}</div>
        <div className="re-actions">
          {dirty && <span>{changeCount(draft)} unsaved changes</span>}
          <button type="button" disabled={!dirty} onClick={() => setDialog('discard')}>Discard</button>
          <button type="button" disabled={!dirty || hasErrors || readOnly || saving} onClick={startSave}>
            Save {draft.rules.length} {nounFor(draft.rules.length)}
          </button>
        </div>
      </header>
      {readOnly && (
        <div className="re-banner warn" role="status">
          Changes need an API key on this deployment. The stored {p.kind.nounPlural} are shown; Save and the preview are disabled.
        </div>
      )}
      {rebased && <div className="re-banner warn">Your draft is now based on their list. Review it, then save again.</div>}
      {notice && (
        <div className={`re-banner${notice.tone === 'error' ? ' error' : ''}`} role={notice.tone === 'error' ? 'alert' : 'status'}>
          {notice.text}{' '}
          {notice.retry && <button type="button" onClick={() => void doSave(draft)}>Retry</button>}
        </div>
      )}
      {p.storedError && <div className="re-banner error" role="alert">Could not load the stored {p.kind.nounPlural}: {p.storedError.message}</div>}
      {p.banners?.(preview.data)}
      <div className="rule-editor-body">
        <div className="rl-column">
          <RuleList kind={p.kind} draft={draft} dispatch={dispatch} issues={issues} stats={stats} conflicts={conflicts}
            readOnly={readOnly} form={{ valuePaths: p.valuePaths, headerKeys: p.headerKeys, scope: p.topic }} focusKey={focusKey}
            emptyText={p.emptyText} lockedTypes={p.lockedTypes} addSeed={addSeed} />
          {p.suggest && !readOnly && (
            <SuggestionsPanel topic={p.topic} scope={p.scope || p.kind.id} suggestions={preview.data?.suggestions ?? []}
              truncated={preview.data?.suggestionsTruncated ?? false}
              onAccept={s => add(p.ruleFromSuggestion(s))} onEdit={s => setAddSeed(p.ruleFromSuggestion(s))} />
          )}
        </div>
        <div className={`re-preview${preview.stale && preview.data ? ' re-stale' : ''}`} aria-busy={preview.loading}>
          <div className="re-toggles" role="group" aria-label="Preview data">
            <button type="button" aria-pressed={mode.data === 'latest'} onClick={() => p.onSearch({ data: 'latest', sel: null })}>
              Latest 500
            </button>
            <button type="button" aria-pressed={mode.data === 'window'} onClick={() => p.onSearch({ data: 'window', sel: null })}>
              Timeline window
            </button>
            {p.supplied && (
              <button type="button" aria-pressed={mode.data === 'message'} onClick={() => p.onSearch({ data: 'message', sel: null })}>
                This message
              </button>
            )}
            {p.views.length > 1 && (
              <span role="group" aria-label="Preview view">
                <button type="button" aria-pressed={p.search.view === 'hits'} onClick={() => p.onSearch({ view: 'hits' })}>Hits &amp; misses</button>
                <button type="button" aria-pressed={p.search.view === 'entity'} onClick={() => p.onSearch({ view: 'entity' })}>By entity</button>
              </span>
            )}
            {mode.data !== 'message' && <button type="button" onClick={preview.refreshSample}>Refresh sample</button>}
          </div>
          {mode.data === 'window' && p.windowBar}
          {preview.invalid && preview.data && <div className="re-banner warn">Preview of an earlier draft</div>}
          {previewError && (
            <div className="re-banner error" role="alert">{previewError}{' '}
              <button type="button" onClick={preview.refreshSample}>Retry</button>
            </div>
          )}
          {preview.data && preview.data.messages.length === 0 && (
            <div className="re-banner">{mode.data === 'window' ? 'Nothing recorded in this window: widen it in the window bar.'
              : 'Nothing recorded yet.'}</div>
          )}
          {p.renderPreview(ctx)}
          <SelectedMessagePanel topic={p.topic} source={p.recordSource} view={selected}
            supplied={mode.data === 'message' ? p.supplied : null} verdict={p.verdict(selected, preview.data)}
            pick={{ ...p.pick, takenNames: draft.rules.map(r => r.name ?? '').filter(Boolean) }} onPick={add} readOnly={readOnly} />
        </div>
      </div>
      {summary && (
        <SaveSummaryDialog title={summary.title} lines={summary.lines} compareDetail={summary.compareDetail}
          waiting={preview.loading && preview.stale} previewFailed={preview.error != null} saving={saving}
          onCancel={() => setDialog(null)} onSave={() => void doSave(draft)} />
      )}
      {dialog === 'discard' && (
        <ConfirmDialog message={`Discard ${changeCount(draft)} unsaved changes?`}
          onConfirm={() => { dispatch({ type: 'discard' }); setDialog(null) }} onCancel={() => setDialog(null)} />
      )}
      {conflict && (
        <VersionConflictDialog noun={p.kind.noun}
          theirs={conflict.theirs.rules.map((r, i) => p.kind.label(r, i))} mine={conflict.rebased.rules.map((r, i) => p.kind.label(r, i))}
          recreated={conflict.recreated.map(r => `#${conflict.rebased.rules.indexOf(r) + 1} ${p.kind.label(r, conflict.rebased.rules.indexOf(r))}`)}
          onLoadTheirs={() => {
            dispatchRaw({ type: 'reset', baseVersion: conflict.theirs.version, base: conflict.theirs.rules })
            clearDraft(p.storageKey)
            setConflict(null)
          }}
          onKeepMine={() => {
            dispatchRaw({ type: 'replace', draft: conflict.rebased })
            setConflict(null)
            void doSave(conflict.rebased)
          }}
          onReview={() => {
            dispatchRaw({ type: 'replace', draft: conflict.rebased })
            setRebased(true)
            setConflict(null)
          }} />
      )}
    </div>
  )
}
```

- [ ] **Step 6: Implement the entity preview**

`ui/src/components/rules/EntityPreview.tsx`:

```tsx
import { useState } from 'react'
import { Link } from '@tanstack/react-router'
import type { PreviewResponseBody } from '../../api/ruleEditor'
import {
  coverageRows, coverageSummary, entityLanes, fmtCount, hitsLanes, markFor, messageViews, ruleStats, sampleLine, statLine,
  type MessageView, type PreviewLane,
} from '../../lib/previewModel'
import type { Draft } from '../../lib/ruleDraft'
import type { RuleKind } from '../../lib/ruleKinds'
import { CoverageTable } from './CoverageTable'
import { PreviewLanes } from './PreviewLanes'
import { PreviewMessagesTable, type ShowFilter } from './PreviewMessagesTable'
import type { PreviewContext } from './RuleEditor'

export function entityRuleStats(resp: PreviewResponseBody | null, draft: Draft, type: string, kind: RuleKind) {
  const stats = new Map<string, string>()
  const conflicts = new Map<string, number>()
  if (!resp) return { stats, conflicts }
  const byOrdinal = ruleStats(resp, type)
  draft.rules.forEach((r, i) => {
    const s = byOrdinal.get(i)
    stats.set(r.key, statLine(kind.label(r, i), s?.hits ?? 0, resp.messages.length))
    if (s?.conflicts) conflicts.set(r.key, s.conflicts)
  })
  return { stats, conflicts }
}

/** Spec 7.10: "fixture 14782025 by #1 (marketSet) · stored 14782025" and the rest of the verdict. */
export function entityVerdict(v: MessageView, type: string, labels: string[]): string[] {
  const lines: string[] = []
  const storedText = v.storedIds == null ? '' : v.storedIds.length === 0 ? ' · nothing stored' : ` · stored ${v.storedIds.join(', ')}`
  if (v.draftId != null && v.winner != null) {
    lines.push(`${type} ${v.draftId} by #${v.winner + 1} (${labels[v.winner] ?? `#${v.winner + 1}`})${storedText}`)
  } else {
    lines.push(`no ${type} id${v.storedIds?.length ? ` · stored ${v.storedIds.join(', ')} (would be lost)` : storedText}`)
  }
  for (const c of v.conflicts) lines.push(`#${c.later + 1} gives ${c.laterId}`)
  if (v.result.skipped.length > 0) lines.push(`skipped fields: ${v.result.skipped.join(', ')}`)
  if (v.result.indexFailed) lines.push('building the metadata failed; ingest would record this message without metadata')
  return lines
}

/** Spec 7.5–7.7 for entity matchers: summary, hits & misses or by entity, coverage, messages. */
export function EntityPreview({ ctx, topic, type }: { ctx: PreviewContext; topic: string; type: string }) {
  if (!ctx.preview) return <div className="re-panel">Loading the preview…</div>
  const views = messageViews(ctx.preview, type)
  const byEntity = ctx.search.view === 'entity'
  const lanes = byEntity ? entityLanes(topic, views, ctx.labels, type) : hitsLanes(topic, views, ctx.labels)
  const caption = (l: PreviewLane) => (byEntity
    ? `${l.label} · ${fmtCount(l.total)}${l.entityId ? ` · ${views.filter(v => v.draftId === l.entityId && v.changed).length} had another id stored` : ''}`
    : `${l.label} · ${fmtCount(l.matched)} matched · ${fmtCount(l.uncovered)} uncovered${l.conflicts ? ` · ${l.conflicts} conflicts` : ''}`)
  return (
    <>
      <div>{sampleLine(ctx.preview, ctx.mode.data, ctx.requested)}</div>
      <div><strong>{coverageSummary(views, type, ctx.preview.compare)}</strong></div>
      {ctx.preview.compare && ctx.preview.compare.status !== 'ok' && (
        <div className="re-banner warn">
          Stored ids not compared ({ctx.preview.compare.status === 'timeout' ? 'the window is too large' : 'the lookup failed'})
        </div>
      )}
      <PreviewLanes topic={topic} lanes={lanes} caption={caption} selectedKey={ctx.selectedKey} onSelect={ctx.onSelect}
        markOf={markFor(views)} legendLabel="deciding matcher" ariaLabel={byEntity ? 'By entity' : 'Hits and misses'} />
      {byEntity && (
        <ul aria-label="Entity timelines" style={{ display: 'flex', flexWrap: 'wrap', gap: 8, listStyle: 'none', padding: 0 }}>
          {lanes.filter(l => l.entityId).map(l => (
            <li key={l.key}>
              <Link to="/entities/$entityType/$entityId/timeline" params={{ entityType: type, entityId: l.entityId! }}>
                Open {l.entityId}'s timeline
              </Link>
            </li>
          ))}
        </ul>
      )}
      <EntityTables ctx={ctx} views={views} />
    </>
  )
}

/** Coverage per stored type (a row filters the messages table to its type) and the messages table. */
function EntityTables({ ctx, views }: { ctx: PreviewContext; views: MessageView[] }) {
  const [typeFilter, setTypeFilter] = useState<string | null>(null)
  return (
    <>
      <CoverageTable rows={coverageRows(views, ctx.labels)} selected={typeFilter} onSelect={setTypeFilter} />
      <label>Show{' '}
        <select value={ctx.search.show} onChange={e => ctx.onSearch({ show: e.target.value as ShowFilter })}>
          <option value="all">all messages</option>
          <option value="misses">misses</option>
          <option value="conflicts">conflicts</option>
          <option value="changed">changed from stored</option>
        </select>
      </label>
      {typeFilter && <button type="button" onClick={() => setTypeFilter(null)}>All message types</button>}
      <PreviewMessagesTable views={views} labels={ctx.labels} show={ctx.search.show} messageType={typeFilter}
        selectedKey={ctx.selectedKey} onSelect={ctx.onSelect} />
    </>
  )
}
```

- [ ] **Step 7: Implement the entity matcher route**

`ui/src/routes/topics/$topic_.matchers.$entityType.tsx`:

```tsx
import { createFileRoute, Link, useBlocker } from '@tanstack/react-router'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { useMemo, useState } from 'react'
import { cassettesApi, topicsApi } from '../../api/client'
import { ruleEditorApi, type EntityMatcherEntry, type PreviewResponseBody } from '../../api/ruleEditor'
import { streamTimelineApi, type StreamSource } from '../../api/streamTimeline'
import { Layout } from '../../components/Layout'
import { TimeWindowBar } from '../../components/TimeWindowBar'
import { EntityPreview, entityRuleStats, entityVerdict } from '../../components/rules/EntityPreview'
import { useEditorSearch } from '../../components/rules/editorSearch'
import { RuleEditor, type StoredList } from '../../components/rules/RuleEditor'
import { isRenameOnly, renames, draftStorageKey } from '../../lib/ruleDraft'
import { entityMatcherKind } from '../../lib/ruleKinds'
import { normaliseFieldSuggestions } from '../../lib/rulePaths'
import { saveSummary } from '../../lib/previewModel'
import { useEditorWindow } from '../../components/rules/editorWindow'

export const Route = createFileRoute('/topics/$topic_/matchers/$entityType')({
  component: EntityMatcherEditorPage,
})

const DAY_MS = 24 * 60 * 60 * 1000

function EntityMatcherEditorPage() {
  const { topic, entityType } = Route.useParams()
  const qc = useQueryClient()
  const kind = useMemo(() => entityMatcherKind(entityType), [entityType])
  const storedQ = useQuery({
    queryKey: ['rule-list', 'entity', entityType, topic],
    queryFn: async (): Promise<StoredList> => {
      const r = await ruleEditorApi.getEntityMatchers(entityType, topic)
      return { version: r.version, rules: kind.fromStored(r.items) }
    },
  })
  const topicQ = useQuery({ queryKey: ['topics', topic], queryFn: () => topicsApi.get(topic) })
  const entityOnly = topicQ.data?.mode === 'entity_only'
  const recordSource: StreamSource = entityOnly ? { kind: 'entityType', type: entityType } : { kind: 'topics', topics: [topic] }
  const fieldsQ = useQuery({
    queryKey: ['rule-editor', 'fields', topic, entityOnly ? entityType : ''],
    queryFn: () => (entityOnly ? cassettesApi.getEntityFields(entityType) : cassettesApi.getTopicFields(topic)),
  })
  const [search, setSearch] = useEditorSearch()
  const win = useEditorWindow(recordSource)
  const [dirty, setDirty] = useState(false)
  useBlocker({
    shouldBlockFn: () => !window.confirm('Leave the matcher editor? Your unsaved draft stays in this tab until you discard it.'),
    enableBeforeUnload: () => dirty,
    disabled: !dirty,
  })
  const headerKeys = async (q: string, signal: AbortSignal) => (await streamTimelineApi.headerKeys(recordSource, Date.now() - DAY_MS,
    Date.now(), { q: q || undefined, limit: 20 }, signal)).keys.map(k => k.key)

  const banners = (resp: PreviewResponseBody | null) => (
    <>
      {resp?.warnings.some(w => w.field === 'entities') && (
        <div className="re-banner warn">This topic records in general mode: matchers run once its mode is both or entity_only.</div>
      )}
      {resp && !resp.indexEnabled && (
        <div className="re-banner">The metadata index is off: matchers still route entity rows; indexed fields are not written.</div>
      )}
      {resp && !resp.currentPlanUsable && (
        <div className="re-banner warn">This node records the topic without metadata: its index plan failed to build or register. Routing is unaffected.</div>
      )}
      {entityOnly && (
        <div className="re-banner">Sampled from the {entityType} table: only messages that matched an entity when recorded (unmatched ones were not stored).</div>
      )}
    </>
  )

  return (
    <Layout>
      <RuleEditor
        kind={kind} topic={topic} scope={entityType} storageKey={draftStorageKey('entity', topic, entityType)}
        title={(
          <>
            <nav aria-label="Breadcrumb">
              <Link to="/entities">Entities</Link> / <Link to="/entities/$entityType" params={{ entityType }}>{entityType}</Link>
              {' / Sources / '}<Link to="/topics/$topic" params={{ topic }}>{topic}</Link>
            </nav>
            <h1>Matchers for {entityType} from {topic}</h1>
            <p>Matchers run in order; the first one that extracts an id decides the message's <b>{entityType}</b> id.</p>
          </>
        )}
        stored={storedQ.data} storedError={storedQ.error as Error | null}
        save={async (rules, ifMatch) => {
          const r = await ruleEditorApi.putEntityMatchers(entityType, topic, kind.toEntries(rules) as EntityMatcherEntry[], ifMatch)
          return { version: r.version, rules: kind.fromStored(r.items) }
        }}
        reload={async () => (await storedQ.refetch()).data as StoredList}
        suggest={{ type: entityType }}
        pick={{ mode: 'jayway', noun: 'matcher' }}
        recordSource={recordSource}
        valuePaths={normaliseFieldSuggestions(fieldsQ.data ?? [], 'jayway')}
        headerKeys={headerKeys}
        views={['hits', 'entity']}
        search={search} onSearch={setSearch} supplied={null} window={win}
        windowBar={<TimeWindowBar compact />}
        banners={banners}
        emptyText={`No matchers: ${entityType} ids can't be extracted from this topic. Pick a field in a message or accept a suggestion.`}
        summary={({ draft, preview, labels }) => {
          const base = saveSummary({ type: entityType, resp: preview, labels, count: draft.rules.length,
            renameOnly: isRenameOnly(draft), renames: renames(draft) })
          if (draft.rules.length === 0 && draft.base.length > 0) {
            base.lines.unshift(`The topic will stop producing ${entityType} ids.`)
          }
          if (preview?.warnings.some(w => w.field === 'entities')) {
            base.lines.unshift('This topic records in general mode: matchers run once its mode is both or entity_only.')
          }
          return base
        }}
        stats={(resp, draft) => entityRuleStats(resp, draft, entityType, kind)}
        verdict={view => (view ? entityVerdict(view, entityType, (storedQ.data?.rules ?? []).map((r, i) => kind.label(r, i))) : [])}
        ruleFromSuggestion={s => ({ name: null, source: s.source, expression: s.expression })}
        renderPreview={ctx => <EntityPreview ctx={ctx} topic={topic} type={entityType} />}
        onSaved={() => {
          void qc.invalidateQueries({ queryKey: ['entities', entityType, 'sources'] })
          void qc.invalidateQueries({ queryKey: ['topics', topic, 'index'] })
          void qc.invalidateQueries({ queryKey: ['rule-list', 'entity', entityType, topic] })
        }}
        onDirtyChange={setDirty}
      />
    </Layout>
  )
}
```

`CLAUDE.md` — under "### Metadata Index", append one sentence: `The matcher editor (\`/topics/{topic}/matchers/{type}\`) previews a draft matcher list on POST …/index/preview (sampleId, compare, suggestions) and saves with If-Match; docs/metadata-index.md "Matcher editor (P1)".`

- [ ] **Step 8: Run the tests**

Run: `cd ui && pnpm vitest run src/components/rules src/components/stream src/lib src/hooks src/api/ruleEditor.test.ts`
Expected: PASS.

- [ ] **Step 9: Regenerate the route tree, type check**

Run: `cd ui && pnpm build && pnpm exec tsc -b; rm -f tsconfig.tsbuildinfo && git diff --stat src/routeTree.gen.ts`
Expected: build succeeds, no type errors, `routeTree.gen.ts` gains `/topics/$topic_/matchers/$entityType`.

- [ ] **Step 10: Commit**

```bash
git add ui/src/components/rules/editorSearch.ts ui/src/components/rules/editorSearch.test.ts \
  ui/src/components/rules/editorWindow.ts ui/src/components/rules/editorWindow.test.ts \
  ui/src/components/rules/RuleEditor.tsx ui/src/components/rules/RuleEditor.test.tsx \
  ui/src/components/rules/EntityPreview.tsx 'ui/src/routes/topics/$topic_.matchers.$entityType.tsx' \
  ui/src/routeTree.gen.ts CLAUDE.md
git commit -m "UI: entity matcher editor shell and route with live preview

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task P1-24b: Editor entry points — read-only Sources card, topic "Entity sources", toast action, dead helpers

**Files:**
- Create: `ui/src/components/rules/TopicEntitySources.tsx`
- Modify: `ui/src/components/Toast.tsx` (optional toast action)
- Modify: `ui/src/routes/entities/$entityType/index.tsx` (read-only `SourceCard` with "Edit matchers"; `AddSourceModal` toast action)
- Modify: `ui/src/routes/topics/$topic.tsx` (insert `TopicEntitySources` in Settings)
- Modify: `ui/src/lib/matchers.ts`, `ui/src/lib/matchers.test.ts` (drop `toEntry`, `moveMatcher`, `fromEntries`: no callers left)
- Test: `ui/src/components/Toast.action.test.tsx`

**Interfaces:**
- Consumes: the route of P1-24a.
- Produces: `TopicEntitySources({ topic })`; `useToast().addToast(message, type?, action?: { label: string; onClick(): void })`; `lib/matchers.ts` keeps only `matcherLabel`.

- [ ] **Step 1: Write the failing test**

`ui/src/components/Toast.action.test.tsx`:

```tsx
// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from 'vitest'
import { cleanup, fireEvent, render, screen } from '@testing-library/react'
import { ToastProvider, useToast } from './Toast'

function Trigger({ onClick }: { onClick(): void }) {
  const { addToast } = useToast()
  return <button type="button" onClick={() => addToast('Source added', 'success', { label: 'Open matcher editor', onClick })}>go</button>
}

afterEach(() => cleanup())

describe('toast action', () => {
  it('shows the action, runs it and closes the toast', () => {
    const onClick = vi.fn()
    render(<ToastProvider><Trigger onClick={onClick} /></ToastProvider>)
    fireEvent.click(screen.getByRole('button', { name: 'go' }))
    fireEvent.click(screen.getByRole('button', { name: 'Open matcher editor' }))
    expect(onClick).toHaveBeenCalled()
    expect(screen.queryByText('Source added')).toBeNull()
  })
})
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cd ui && pnpm vitest run src/components/Toast.action.test.tsx`
Expected: FAIL (no action button).

- [ ] **Step 3: Implement the toast action**

In `ui/src/components/Toast.tsx`:
- `interface ToastItem { id: number; message: string; type: 'success' | 'error' | 'info'; action?: { label: string; onClick(): void } }`
- `addToast: (message: string, type?: ToastItem['type'], action?: ToastItem['action']) => void` in `ToastContextValue`
- in `ToastProvider`:

```tsx
  const addToast = useCallback((message: string, type: ToastItem['type'] = 'info', action?: ToastItem['action']) => {
    const id = ++nextId
    setToasts((prev) => [...prev, { id, message, type, action }])
    setTimeout(() => {
      setToasts((prev) => prev.filter((t) => t.id !== id))
    }, action ? 8000 : 3500)
  }, [])
```

- replace `{t.message}` with:

```tsx
            {t.message}
            {t.action && (
              <button type="button" style={{ marginLeft: 12 }} onClick={() => {
                t.action!.onClick()
                setToasts((prev) => prev.filter((x) => x.id !== t.id))
              }}>{t.action.label}</button>
            )}
```

- [ ] **Step 4: Implement the entry points**

`ui/src/components/rules/TopicEntitySources.tsx`:

```tsx
import { Link } from '@tanstack/react-router'
import { useQueries, useQuery } from '@tanstack/react-query'
import { entitiesApi } from '../../api/client'

/** Spec 3.1: the topic Settings view's "Entity sources": one editor link per entity type the topic feeds. */
export function TopicEntitySources({ topic }: { topic: string }) {
  const types = useQuery({ queryKey: ['entities'], queryFn: () => entitiesApi.list() })
  const sources = useQueries({
    queries: (types.data ?? []).map(t => ({
      queryKey: ['entities', t.entityType, 'sources'],
      queryFn: () => entitiesApi.getSources(t.entityType),
    })),
  })
  const fed = (types.data ?? []).filter((_, i) => sources[i]?.data?.some(s => s.topic === topic))
  return (
    <section aria-label="Entity sources">
      <h3>Entity sources</h3>
      {fed.length === 0 && <p>This topic feeds no entity type.</p>}
      <ul>
        {fed.map(t => (
          <li key={t.entityType}>
            <Link to="/topics/$topic/matchers/$entityType" params={{ topic, entityType: t.entityType }}>
              Edit matchers · {t.entityType}
            </Link>
          </li>
        ))}
      </ul>
    </section>
  )
}
```

`ui/src/routes/entities/$entityType/index.tsx`:
1. Replace the whole `SourceCard` function with the read-only card:

```tsx
function SourceCard({
  entityType,
  source,
  onDeleteSource,
}: {
  entityType: string
  source: EntitySourceConfig
  onDeleteSource: (topic: string) => void
}) {
  return (
    <div style={sourceCardStyle}>
      <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', marginBottom: '0.6rem' }}>
        <div style={{ display: 'flex', alignItems: 'center', gap: 8 }}>
          <span style={{ fontWeight: 600, fontSize: 14 }}>{source.topic}</span>
          <span style={modeBadgeStyle(source.mode)}>{source.mode}</span>
        </div>
        <div style={{ display: 'flex', gap: 6 }}>
          <Link to="/topics/$topic/matchers/$entityType" params={{ topic: source.topic, entityType }} style={secondaryBtnSmall}>
            Edit matchers
          </Link>
          <button style={dangerBtnSmall} onClick={() => onDeleteSource(source.topic)}>Delete Source</button>
        </div>
      </div>
      {source.matchers.length === 0 ? (
        <p style={{ fontSize: 12, color: '#a0aec0', margin: '0 0 0.4rem' }}>No matchers — entity IDs cannot be extracted from this source.</p>
      ) : (
        <table aria-label="Entity ID matchers for this source" style={{ ...tableStyle, marginBottom: '0.5rem' }}>
          <thead>
            <tr>
              <th style={{ ...thStyle, width: 32 }}>#</th>
              <th style={thStyle}>Name</th>
              <th style={thStyle}>ID Source</th>
              <th style={thStyle}>ID Expression</th>
            </tr>
          </thead>
          <tbody>
            {source.matchers.map((m, i) => (
              <tr key={m.id ?? `${i}-${m.idSource}-${m.idExpression}`}>
                <td style={tdStyle}>{i + 1}</td>
                <td style={tdStyle}><code style={monoStyle}>{matcherLabel(m)}</code></td>
                <td style={tdStyle}>{m.idSource}</td>
                <td style={tdStyle}><code style={monoStyle}>{m.idExpression}</code></td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </div>
  )
}
```

2. Change the matchers import to `import { matcherLabel } from '../../../lib/matchers'`.
3. In `AddSourceModal`, add `const navigate = useNavigate()` and change `onSuccess` to:

```tsx
    onSuccess: (_src, d) => {
      void qc.invalidateQueries({ queryKey: ['entities', entityType, 'sources'] })
      addToast('Source added', 'success', {
        label: 'Open matcher editor',
        onClick: () => void navigate({ to: '/topics/$topic/matchers/$entityType', params: { topic: d.topic, entityType } }),
      })
      onClose()
    },
```

4. Run the type check (Step 6) and delete exactly the imports it reports as unused in this file (the old card's `useForm`/`ConfirmDialog`/`FieldCombobox`/`AddEntityMatcherRequest`/`ReplaceMatcherEntry` users are gone; keep any still used by `AddSourceModal`).

`ui/src/routes/topics/$topic.tsx`: add `import { TopicEntitySources } from '../../components/rules/TopicEntitySources'` and, directly before the `{/* ── Matchers ──` comment in the Settings view, insert:

```tsx
            <section style={sectionStyle}>
              <TopicEntitySources topic={topic} />
            </section>
```

- [ ] **Step 5: Drop the dead matcher helpers**

`moveMatcher`, `fromEntries` and `toEntry` in `ui/src/lib/matchers.ts` had one caller, the old `SourceCard`. Replace the
file with:

```ts
import type { MatcherConfig } from '../api/client'

/** How a matcher shows: its name, or `#<position>` (1-based) when unnamed — as `/timeline/matchers` labels it. */
export function matcherLabel(m: MatcherConfig): string {
  return m.messageType || `#${(m.ordinal ?? 0) + 1}`
}
```

and `ui/src/lib/matchers.test.ts` with:

```ts
import { describe, expect, it } from 'vitest'
import { matcherLabel } from './matchers'
import type { MatcherConfig } from '../api/client'

const list: MatcherConfig[] = [
  { id: 1, ordinal: 0, messageType: 'marketSet', idSource: 'value', idExpression: '$.marketSet.fixtureId' },
  { id: 2, ordinal: 1, messageType: null, idSource: 'value', idExpression: '$.fixture.id' },
  { id: 3, ordinal: 2, idSource: 'header', idExpression: 'fixture-id' },
]

describe('matcherLabel', () => {
  it('shows the name, or #<position> for an unnamed matcher', () => {
    expect(matcherLabel(list[0])).toBe('marketSet')
    expect(matcherLabel(list[1])).toBe('#2')
    expect(matcherLabel(list[2])).toBe('#3')
  })
})
```

- [ ] **Step 6: Run the tests, build, type check**

Run: `cd ui && pnpm vitest run src/components/Toast.action.test.tsx src/lib/matchers.test.ts src/routes && pnpm build && pnpm exec tsc -b; rm -f tsconfig.tsbuildinfo`
Expected: PASS, no type errors.

- [ ] **Step 7: Commit**

```bash
git add ui/src/components/rules/TopicEntitySources.tsx ui/src/components/Toast.tsx ui/src/components/Toast.action.test.tsx \
  'ui/src/routes/entities/$entityType/index.tsx' 'ui/src/routes/topics/$topic.tsx' ui/src/lib/matchers.ts ui/src/lib/matchers.test.ts
git commit -m "UI: read-only Sources card with Edit matchers, topic Entity sources, toast action; drop dead matcher helpers

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task P1-25: Mocked end-to-end flows for the entity matcher editor

**Files:**
- Create: `ui/e2e/matcher-editor.e2e.ts`

**Interfaces:**
- Consumes: the P1 UI (routes and components) and the backend contracts it calls (mocked with `page.route`).
- Produces: the e2e file P2-10 extends (`setup(page, options)`, `previewFor(body)`, `Mock`).

- [ ] **Step 1: Write the e2e test**

```ts
import { expect, test, type Page } from '@playwright/test'

const API = 'http://localhost:8080'
const T = Date.UTC(2026, 11, 7, 10, 0, 0)
const iso = (ms: number) => new Date(ms).toISOString()

export interface Mock {
  previews: Record<string, any>[]
  puts: { body: any; ifMatch: string | null }[]
  version: string
  conflictOnce: boolean
}

const STORED = [
  { id: 1, ordinal: 0, messageType: 'marketSet', idSource: 'value', idExpression: '$.marketSet.fixtureId' },
  { id: 2, ordinal: 1, idSource: 'header', idExpression: 'fixture-id' },
]

const message = (offset: number, type: string, id: string | null, winner: number | null) => ({
  partition: 0, offset, timestamp: iso(T + offset * 1000), entities: id ? { fixture: id } : {}, matched: {}, fields: {}, skipped: [],
  conflicts: [], indexFailed: false, winners: winner == null ? {} : { fixture: winner },
  stored: { messageType: type, entities: { fixture: id && type === 'marketSet' ? [id] : [] } }, storedIn: null,
})

/** A preview answer for the request's candidate: message 2 (coverage) is covered once a matcher reads $.coverage.fixtureId. */
export function previewFor(body: any) {
  const matchers: any[] = body.entities?.fixture ?? []
  const pos = (expr: string) => matchers.findIndex(m => m.idExpression === expr)
  const market = pos('$.marketSet.fixtureId')
  const coverage = pos('$.coverage.fixtureId')
  return {
    stamp: 's', fieldSkips: {}, truncated: false, truncatedReason: null, indexEnabled: true, currentPlanUsable: true,
    conflictCheck: 'all', warnings: [], sampleId: 's-1', sampledFrom: 'general', sampledAt: iso(T),
    messages: [
      message(1, 'marketSet', market >= 0 ? '14782025' : null, market >= 0 ? market : null),
      message(2, 'coverage', coverage >= 0 ? '14782025' : null, coverage >= 0 ? coverage : null),
    ],
    matcherHits: [
      ...(market >= 0 ? [{ type: 'fixture', ordinal: market, hits: 1 }] : []),
      ...(coverage >= 0 ? [{ type: 'fixture', ordinal: coverage, hits: 1 }] : []),
    ],
    compare: { status: 'ok', perType: { fixture: { changed: 0, gained: coverage >= 0 ? 1 : 0, lost: 0 } } },
    suggestions: coverage >= 0 ? [] : [
      { source: 'value', expression: '$.coverage.fixtureId', group: 'coverage', groupSize: 1, present: 1, distinct: 1, agreesWith: null, nameHint: true },
      { source: 'header', expression: 'x-trace', group: 'coverage', groupSize: 1, present: 1, distinct: 1, agreesWith: null, nameHint: false },
    ],
    suggestionsTruncated: false,
  }
}

export async function setup(page: Page, options: { conflictOnce?: boolean } = {}): Promise<Mock> {
  const mock: Mock = { previews: [], puts: [], version: 'v1', conflictOnce: options.conflictOnce ?? false }
  await page.route(`${API}/**`, route => route.fulfill({ json: [] }))      // registered first, matches last
  await page.route(`${API}/v1/topics/feed`, route => route.fulfill({ json: { topic: 'feed', mode: 'both', paused: false, active: true } }))
  await page.route(`${API}/v1/entities/fixture/sources/feed/matchers`, async route => {
    if (route.request().method() === 'PUT') {
      const body = route.request().postDataJSON()
      mock.puts.push({ body, ifMatch: route.request().headers()['if-match'] ?? null })
      if (mock.conflictOnce) {
        mock.conflictOnce = false
        mock.version = 'v2'
        return route.fulfill({ status: 412, contentType: 'application/problem+json',
          json: { status: 412, errorCode: 'ERR_PRECONDITION_FAILED', currentVersion: 'v2', detail: 'changed' } })
      }
      mock.version = 'v3'
      return route.fulfill({ json: body.map((m: any, i: number) => ({ ...m, id: m.id ?? 10 + i, ordinal: i })), headers: { ETag: '"v3"' } })
    }
    return route.fulfill({ json: { version: mock.version, matchers: STORED }, headers: { ETag: `"${mock.version}"` } })
  })
  await page.route(`${API}/v1/cassettes/topics/feed/fields**`, route => route.fulfill({
    json: { fields: ['$.key', '$.value.coverage.fixtureId', '$.value.marketSet.fixtureId'] },
  }))
  await page.route(`${API}/v1/timeline/range**`, route => route.fulfill({ json: { from: iso(T), to: iso(T + 3_600_000) } }))
  await page.route(`${API}/v1/timeline/header-keys**`, route => route.fulfill({ json: { keys: [], sampled: 0 } }))
  await page.route(`${API}/v1/timeline/record**`, route => route.fulfill({
    json: { value: '{"coverage":{"fixtureId":"14782025"}}', headers: [{ key: 'x-trace', value: 't1' }] },
  }))
  await page.route(`${API}/v1/topics/feed/index/preview`, route => {
    const body = route.request().postDataJSON()
    mock.previews.push(body)
    return route.fulfill({ json: previewFor(body) })
  })
  return mock
}

const rows = (page: Page) => page.locator('li[data-key]')

test.describe('entity matcher editor', () => {
  test('picking a field in a message adds a matcher and re-previews the same sample', async ({ page }) => {
    const mock = await setup(page)
    await page.goto('/topics/feed/matchers/fixture')
    await expect.poll(() => mock.previews.length).toBeGreaterThan(0)
    expect(mock.previews[0]).toMatchObject({ sample: 500, spread: 'newest', compare: true, suggest: { type: 'fixture' } })
    await expect(page.getByText('1 of 2 messages get a fixture id')).toBeVisible()
    await page.getByRole('table', { name: 'Previewed messages' }).getByText('0:2').click()
    await page.getByRole('button', { name: 'Use as matcher: $.coverage.fixtureId' }).click()
    await expect(rows(page)).toHaveCount(3)
    await expect.poll(() => mock.previews.at(-1)?.sampleId).toBe('s-1')
    expect(mock.previews.at(-1)?.entities.fixture).toHaveLength(3)
    await expect(page.getByText('2 of 2 messages get a fixture id')).toBeVisible()
  })

  test('suggestions can be dismissed and accepted', async ({ page }) => {
    await setup(page)
    await page.goto('/topics/feed/matchers/fixture')
    await page.getByRole('button', { name: 'Dismiss x-trace' }).click()
    await expect(page.getByRole('button', { name: 'Accept x-trace' })).toHaveCount(0)
    await page.getByRole('button', { name: 'Accept $.coverage.fixtureId' }).click()
    await expect(rows(page)).toHaveCount(3)
    await expect(rows(page).nth(2)).toHaveAttribute('aria-label', 'Matcher 3, #3')
  })

  test('reorder by keyboard and by drag', async ({ page }) => {
    const mock = await setup(page)
    await page.goto('/topics/feed/matchers/fixture')
    const first = page.getByRole('listitem', { name: 'Matcher 1, marketSet' })
    await first.focus()
    await page.keyboard.press('Alt+ArrowDown')
    await expect(rows(page).nth(1)).toHaveAttribute('aria-label', 'Matcher 2, marketSet')
    await expect.poll(() => mock.previews.at(-1)?.entities.fixture.map((m: any) => m.id)).toEqual([2, 1])
    await page.getByRole('button', { name: 'Reorder matcher 2, marketSet' })
      .dragTo(page.getByRole('listitem', { name: 'Matcher 1, #1' }), { targetPosition: { x: 20, y: 2 } })
    await expect(rows(page).first()).toHaveAttribute('aria-label', 'Matcher 1, marketSet')
  })

  test('Save sends the ordered list with If-Match; a 412 offers Keep mine', async ({ page }) => {
    const mock = await setup(page, { conflictOnce: true })
    await page.goto('/topics/feed/matchers/fixture')
    await page.getByRole('listitem', { name: 'Matcher 1, marketSet' }).focus()
    await page.keyboard.press('Alt+ArrowDown')
    await page.getByRole('button', { name: 'Save 2 matchers' }).click()
    const dialog = page.getByRole('dialog', { name: 'Save 2 matchers for fixture?' })
    await expect(dialog).toContainText('They apply to messages recorded from now on')
    await dialog.getByRole('button', { name: 'Save' }).click()
    await page.getByRole('dialog', { name: 'These matchers were changed after you opened them' })
      .getByRole('button', { name: 'Keep mine' }).click()
    await expect.poll(() => mock.puts.length).toBe(2)
    expect(mock.puts[0].ifMatch).toBe('"v1"')
    expect(mock.puts[1].ifMatch).toBe('"v2"')
    expect(mock.puts[1].body).toEqual([
      { id: 2, idSource: 'header', idExpression: 'fixture-id' },
      { id: 1, messageType: 'marketSet', idSource: 'value', idExpression: '$.marketSet.fixtureId' },
    ])
    await expect(page.getByText('Saved. The rules apply to messages recorded from now on.')).toBeVisible()
  })

  test('the Sources card opens the editor', async ({ page }) => {
    await setup(page)
    await page.route(`${API}/v1/entities/fixture`, route => route.fulfill({ json: { entityType: 'fixture', buckets: 16 } }))
    await page.route(`${API}/v1/entities/fixture/sources`, route => route.fulfill({
      json: [{ entityType: 'fixture', topic: 'feed', mode: 'both', matchers: STORED, matchersVersion: 'v1' }],
    }))
    await page.route(/\/v1\/cassettes\/entities\/fixture(\?|$)/, route => route.fulfill({ json: { data: [], hasMore: false, cursor: null } }))
    await page.goto('/entities/fixture')
    await page.getByRole('link', { name: 'Edit matchers' }).click()
    await expect(page).toHaveURL(/\/topics\/feed\/matchers\/fixture/)
  })
})
```

- [ ] **Step 2: Run the e2e test**

Run: `cd ui && pnpm exec playwright test e2e/matcher-editor.e2e.ts`
Expected: 5 passed (Playwright starts Vite on 5179; nothing touches 5173 or 8080).

- [ ] **Step 3: Run the whole UI unit suite and the type check**

Run: `cd ui && pnpm vitest run && pnpm exec tsc -b; rm -f tsconfig.tsbuildinfo`
Expected: all tests pass, no type errors.

- [ ] **Step 4: Commit**

```bash
git add ui/e2e/matcher-editor.e2e.ts
git commit -m "UI e2e: entity matcher editor flows (pick, suggestions, reorder, save with If-Match, 412)

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

# Phase P2

### Task P2-1: Ordered tagging rules — table rebuild, `labelFrom`, repository, versions

**Files:**
- Create: `joxette-service/src/main/java/com/joxette/management/LabelFrom.java`
- Modify: `joxette-service/src/main/java/com/joxette/management/TopicMatcherConfig.java`
- Modify: `joxette-service/src/main/java/com/joxette/management/RuleListVersion.java`
- Modify: `joxette-service/src/main/java/com/joxette/management/ConfigRepository.java` (tagging section replaced)
- Modify: `joxette-service/src/main/java/com/joxette/db/SchemaManager.java`
- Modify: `joxette-service/src/main/java/com/joxette/erasure/NodeCapabilities.java`
- Modify: `joxette-service/src/test/java/com/joxette/support/DuckDBTestSupport.java`
- Modify: `joxette-service/src/main/resources/db/init.sql`, `joxette-service/src/main/resources/db/jooq-codegen-schema.sql`
- Modify: `joxette-service/src/test/java/com/joxette/management/RuleListVersionTest.java`
- Test: `joxette-service/src/test/java/com/joxette/db/TaggingRulesMigrationTest.java`
- Test: `joxette-service/src/test/java/com/joxette/management/ConfigRepositoryTaggingRulesTest.java`

**Interfaces:**
- Consumes: `RuleListVersion.version`, `putInt`, `putText`, `newArray` (P1-2); `PreconditionFailedException`, `ConfigTransactions.isWriteConflict` (P1-1, P1-3).
- Produces:
  - `enum LabelFrom { LITERAL("literal"), VALUE("value"), FIRST_KEY("firstKey") }` with `wire()` (`@JsonValue`) and `fromWire(String)` (`@JsonCreator`; null → `LITERAL`; unknown → 400).
  - `record TopicMatcherConfig(String topic, Integer id, Integer ordinal, String messageType, LabelFrom labelFrom, IdSource idSource, String idExpression)` + the old 4-arg constructor + `withId(Integer)`.
  - `RuleListVersion.taggingRules(List<TopicMatcherConfig>)`, `canonicalTaggingRules(…)`.
  - `SchemaManager.TOPIC_MESSAGE_TYPE_MATCHERS_DDL` (format string), `static void migrateTopicMessageTypeMatchers(Connection)`.
  - `ConfigRepository`: `MAX_TAGGING_RULES = 32`, `interface SqlSupplier<T>`, `<T> T underConfigLock(SqlSupplier<T>)`, `record VersionedTagging(String version, List<TopicMatcherConfig> rules)`, `listTopicMatchers`, `listAllTopicMatchers` (by ordinal), `versionedTaggingRules(topic)`, `replaceTaggingRules(topic, rules, ifMatch)`, `insertTaggingRule(topic, rule, position)`, `updateTaggingRule(topic, id, messageType, labelFrom, idSource, idExpression)`, `deleteTaggingRuleById(topic, id)`, deprecated `upsertTopicMatcher(topic, messageType, idSource, idExpression)` and `deleteTopicMatcher(topic, messageType)`, `static normalizeTaggingRule`, `static validateTaggingRule`, `static validateTaggingRules`, `static taggingDuplicateOf`.
  - `NodeCapabilities.TAGGING_RULES_V2 = "tagging-rules-v2"` (advertised with `deletion-ledger`).

- [ ] **Step 1: Write the failing tests**

Append to `RuleListVersionTest.java`:

```java
    @Test
    void taggingRuleVector() {
        List<TopicMatcherConfig> rules = List.of(
                new TopicMatcherConfig("feed", 1, 0, "marketSet", LabelFrom.LITERAL, IdSource.VALUE, "$.marketSet"),
                new TopicMatcherConfig("feed", 2, 1, null, LabelFrom.FIRST_KEY, IdSource.VALUE, null),
                new TopicMatcherConfig("feed", 3, 2, null, LabelFrom.VALUE, IdSource.HEADER, "__TypeId__"));
        assertThat(RuleListVersion.canonicalTaggingRules(rules)).isEqualTo(
                "[{\"id\":1,\"idExpression\":\"$.marketSet\",\"idSource\":\"value\",\"labelFrom\":\"literal\",\"messageType\":\"marketSet\"},"
                        + "{\"id\":2,\"idExpression\":null,\"idSource\":\"value\",\"labelFrom\":\"firstKey\",\"messageType\":null},"
                        + "{\"id\":3,\"idExpression\":\"__TypeId__\",\"idSource\":\"header\",\"labelFrom\":\"value\",\"messageType\":null}]");
        assertThat(RuleListVersion.taggingRules(rules)).isEqualTo("c35484ce4941a173");
    }
```

`TaggingRulesMigrationTest.java`:

```java
package com.joxette.db;

import com.joxette.config.JoxetteProperties;
import com.joxette.management.ConfigRepository;
import com.joxette.management.LabelFrom;
import com.joxette.management.TopicMatcherConfig;
import com.joxette.support.DuckDBTestSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TaggingRulesMigrationTest {

    Connection conn;

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newConnection();
        try (Statement st = conn.createStatement()) {
            st.execute("DROP TABLE topic_message_type_matchers");
            st.execute("""
                    CREATE TABLE topic_message_type_matchers (
                        topic VARCHAR NOT NULL, message_type VARCHAR NOT NULL, id_source VARCHAR NOT NULL,
                        id_expression VARCHAR NOT NULL, PRIMARY KEY (topic, message_type))""");
            st.execute("INSERT INTO topic_message_type_matchers VALUES ('a', 'Second', 'value', '$.s')");
            st.execute("INSERT INTO topic_message_type_matchers VALUES ('a', 'First', 'header', 'x-type')");
            st.execute("INSERT INTO topic_message_type_matchers VALUES ('b', 'Only', 'key', '')");
        }
    }

    @AfterEach
    void tearDown() throws Exception {
        conn.close();
    }

    @Test
    void theRebuildKeepsEvaluationOrderAndLabels_andIsIdempotent() throws Exception {
        SchemaManager.migrateTopicMessageTypeMatchers(conn);
        SchemaManager.migrateTopicMessageTypeMatchers(conn);
        ConfigRepository repo = new ConfigRepository(conn, new JoxetteProperties());
        assertThat(repo.listTopicMatchers("a")).extracting(TopicMatcherConfig::messageType, TopicMatcherConfig::ordinal,
                TopicMatcherConfig::labelFrom).containsExactly(
                org.assertj.core.groups.Tuple.tuple("Second", 0, LabelFrom.LITERAL),
                org.assertj.core.groups.Tuple.tuple("First", 1, LabelFrom.LITERAL));
        assertThat(repo.listTopicMatchers("b")).extracting(TopicMatcherConfig::ordinal).containsExactly(0);
        assertThat(repo.listTopicMatchers("a")).allMatch(r -> r.id() != null);
    }

    @Test
    void theCheckTiesTheLabelToLabelFrom() throws Exception {
        SchemaManager.migrateTopicMessageTypeMatchers(conn);
        try (Statement st = conn.createStatement()) {
            assertThatThrownBy(() -> st.execute("INSERT INTO topic_message_type_matchers (topic, ordinal, message_type, label_from, "
                    + "id_source, id_expression) VALUES ('c', 0, 'x', 'value', 'value', '$.t')")).isInstanceOf(SQLException.class);
            assertThatThrownBy(() -> st.execute("INSERT INTO topic_message_type_matchers (topic, ordinal, message_type, label_from, "
                    + "id_source, id_expression) VALUES ('c', 0, NULL, 'literal', 'value', '$.t')")).isInstanceOf(SQLException.class);
        }
    }
}
```

`ConfigRepositoryTaggingRulesTest.java`:

```java
package com.joxette.management;

import com.joxette.api.error.ConflictException;
import com.joxette.api.error.PreconditionFailedException;
import com.joxette.api.error.ValidationException;
import com.joxette.config.JoxetteProperties;
import com.joxette.support.DuckDBTestSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.sql.Connection;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ConfigRepositoryTaggingRulesTest {

    Connection conn;
    ConfigRepository repo;

    static TopicMatcherConfig rule(String label, LabelFrom from, IdSource source, String expression) {
        return new TopicMatcherConfig("feed", null, null, label, from, source, expression);
    }

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newConnection();
        repo = new ConfigRepository(conn, new JoxetteProperties());
        repo.replaceTaggingRules("feed", List.of(
                rule("marketSet", LabelFrom.LITERAL, IdSource.VALUE, "$.marketSet"),
                rule(null, LabelFrom.VALUE, IdSource.HEADER, "__TypeId__")), null);
    }

    @AfterEach
    void tearDown() throws Exception {
        conn.close();
    }

    @Test
    void replaceKeepsIdsAndOrder_andReturnsTheVersion() throws Exception {
        List<TopicMatcherConfig> stored = repo.listTopicMatchers("feed");
        ConfigRepository.VersionedTagging v = repo.replaceTaggingRules("feed", List.of(stored.get(1),
                rule(null, LabelFrom.FIRST_KEY, IdSource.VALUE, null), stored.get(0)), null);
        assertThat(v.rules()).extracting(TopicMatcherConfig::id).containsExactly(stored.get(1).id(), v.rules().get(1).id(), stored.get(0).id());
        assertThat(v.rules()).extracting(TopicMatcherConfig::ordinal).containsExactly(0, 1, 2);
        assertThat(v.version()).isEqualTo(RuleListVersion.taggingRules(repo.listTopicMatchers("feed")));
    }

    @Test
    void aStaleIfMatchIsRefused() {
        assertThatThrownBy(() -> repo.replaceTaggingRules("feed", List.of(), "0000000000000000"))
                .isInstanceOf(PreconditionFailedException.class);
    }

    static Stream<Arguments> invalid() {
        return Stream.of(
                Arguments.of("firstKey on a header", List.of(rule(null, LabelFrom.FIRST_KEY, IdSource.HEADER, null)), "idSource"),
                Arguments.of("firstKey with an expression", List.of(rule(null, LabelFrom.FIRST_KEY, IdSource.VALUE, "$.a")), "idExpression"),
                Arguments.of("value with a literal label", List.of(rule("x", LabelFrom.VALUE, IdSource.VALUE, "$.a")), "messageType"),
                Arguments.of("literal without a label", List.of(rule("  ", LabelFrom.LITERAL, IdSource.VALUE, "$.a")), "messageType"),
                Arguments.of("value without an expression", List.of(rule("x", LabelFrom.LITERAL, IdSource.VALUE, null)), "idExpression"),
                Arguments.of("duplicate whatever the labels", List.of(rule("x", LabelFrom.LITERAL, IdSource.VALUE, "$.a"),
                        rule("y", LabelFrom.LITERAL, IdSource.VALUE, " $.a ")), "rules"));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("invalid")
    void invalidRulesAre400s(String name, List<TopicMatcherConfig> rules, String field) {
        assertThatThrownBy(() -> repo.replaceTaggingRules("feed", rules, null))
                .isInstanceOfSatisfying(ValidationException.class, e -> assertThat(e.errors().getFirst().get("field")).isEqualTo(field));
    }

    @Test
    void theSameExpressionWithAnotherLabelSourceIsNoDuplicate() throws Exception {
        repo.replaceTaggingRules("feed", List.of(rule("x", LabelFrom.LITERAL, IdSource.VALUE, "$.a"),
                rule(null, LabelFrom.VALUE, IdSource.VALUE, "$.a")), null);
        assertThat(repo.listTopicMatchers("feed")).hasSize(2);
    }

    @Test
    void atMost32Rules() {
        List<TopicMatcherConfig> many = new ArrayList<>();
        for (int i = 0; i < 33; i++) many.add(rule("t" + i, LabelFrom.LITERAL, IdSource.VALUE, "$.f" + i));
        assertThatThrownBy(() -> repo.replaceTaggingRules("feed", many, null)).isInstanceOf(ValidationException.class);
    }

    @Test
    void insertAtAPosition_updateInPlace_deleteById() throws Exception {
        TopicMatcherConfig inserted = repo.insertTaggingRule("feed", rule("fixture", LabelFrom.LITERAL, IdSource.KEY, null), 0);
        assertThat(inserted.ordinal()).isZero();
        TopicMatcherConfig updated = repo.updateTaggingRule("feed", inserted.id(), "fixtureV2", null, null, null);
        assertThat(updated.id()).isEqualTo(inserted.id());
        assertThat(updated.messageType()).isEqualTo("fixtureV2");
        assertThat(repo.deleteTaggingRuleById("feed", inserted.id())).isTrue();
        assertThat(repo.listTopicMatchers("feed")).hasSize(2);
    }

    @Test
    @SuppressWarnings("deprecation")
    void theDeprecatedLabelUpsertUpdatesInPlaceOrAppends() throws Exception {
        int id = repo.listTopicMatchers("feed").getFirst().id();
        TopicMatcherConfig updated = repo.upsertTopicMatcher("feed", "marketSet", "value", "$.ms");
        assertThat(updated.id()).isEqualTo(id);
        assertThat(updated.idExpression()).isEqualTo("$.ms");
        TopicMatcherConfig appended = repo.upsertTopicMatcher("feed", "resultSet", "value", "$.rs");
        assertThat(appended.ordinal()).isEqualTo(2);
        assertThat(repo.deleteTopicMatcher("feed", "resultSet")).isTrue();
        assertThat(repo.deleteTopicMatcher("feed", "nope")).isFalse();
    }

    @Test
    @SuppressWarnings("deprecation")
    void aLabelSeveralLiteralRulesShareIsAmbiguous() throws Exception {
        repo.replaceTaggingRules("feed", List.of(rule("same", LabelFrom.LITERAL, IdSource.VALUE, "$.a"),
                rule("same", LabelFrom.LITERAL, IdSource.VALUE, "$.b")), null);
        assertThatThrownBy(() -> repo.upsertTopicMatcher("feed", "same", "value", "$.c")).isInstanceOf(ConflictException.class);
    }

    @Test
    void storedDuplicatesMakeAPutOfTheStoredList400NamingBoth() throws Exception {
        try (Statement st = conn.createStatement()) {
            st.execute("INSERT INTO topic_message_type_matchers (topic, ordinal, message_type, label_from, id_source, id_expression) "
                    + "VALUES ('feed', 2, 'again', 'literal', 'value', '$.marketSet')");
        }
        List<TopicMatcherConfig> stored = repo.listTopicMatchers("feed");
        assertThatThrownBy(() -> repo.replaceTaggingRules("feed", stored, null))
                .isInstanceOf(ValidationException.class).hasMessageContaining("[0]").hasMessageContaining("[2]");
    }
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest='RuleListVersionTest,TaggingRulesMigrationTest,ConfigRepositoryTaggingRulesTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: compilation FAILS (`LabelFrom` missing).

- [ ] **Step 3: Implement the model and the table**

`LabelFrom.java`:

```java
package com.joxette.management;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonValue;
import com.joxette.api.error.ValidationException;

/** Spec 9.1: where a tagging rule's label comes from. */
public enum LabelFrom {
    LITERAL("literal"), VALUE("value"), FIRST_KEY("firstKey");

    private final String wire;

    LabelFrom(String wire) {
        this.wire = wire;
    }

    @JsonValue
    public String wire() {
        return wire;
    }

    /** Null is {@code literal} (the release-before-P2 shape). */
    @JsonCreator
    public static LabelFrom fromWire(String raw) {
        if (raw == null) return LITERAL;
        for (LabelFrom l : values()) if (l.wire.equals(raw)) return l;
        throw ValidationException.field("labelFrom", "must be literal, value or firstKey (got '" + raw + "')");
    }
}
```

`TopicMatcherConfig.java` (replace the record):

```java
package com.joxette.management;

/**
 * One message tagging rule ({@code topic_message_type_matchers}, spec 9.1). Rules run in {@code ordinal} order; the
 * first that extracts a label wins and the general row's {@code message_type} is that label: the literal
 * {@code messageType} ({@code labelFrom = literal}), the extracted value ({@code value}, 1–128 characters of
 * {@code [A-Za-z0-9._:/-]}), or the value's first object key ({@code firstKey}, source value, no expression).
 */
public record TopicMatcherConfig(
        String topic,
        Integer id,
        Integer ordinal,
        String messageType,
        LabelFrom labelFrom,
        IdSource idSource,
        String idExpression
) {
    /** A literal rule (the shape before P2). */
    public TopicMatcherConfig(String topic, String messageType, IdSource idSource, String idExpression) {
        this(topic, null, null, messageType, LabelFrom.LITERAL, idSource, idExpression);
    }

    public TopicMatcherConfig withId(Integer newId) {
        return new TopicMatcherConfig(topic, newId, ordinal, messageType, labelFrom, idSource, idExpression);
    }
}
```

`RuleListVersion.java` — add (import `java.util.List` already there):

```java
    public static String taggingRules(List<TopicMatcherConfig> list) {
        return version(taggingArray(list));
    }

    public static String canonicalTaggingRules(List<TopicMatcherConfig> list) {
        return JSON.writeValueAsString(taggingArray(list));
    }

    private static ArrayNode taggingArray(List<TopicMatcherConfig> list) {
        ArrayNode array = JSON.createArrayNode();
        for (TopicMatcherConfig r : list) {
            ObjectNode o = array.addObject();
            putInt(o, "id", r.id());
            putText(o, "idExpression", r.idExpression());
            putText(o, "idSource", r.idSource() == null ? null : r.idSource().getValue());
            putText(o, "labelFrom", (r.labelFrom() == null ? LabelFrom.LITERAL : r.labelFrom()).wire());
            putText(o, "messageType", r.messageType());
        }
        return array;
    }
```

`SchemaManager.java` — add the constant next to `ENTITY_SOURCE_MATCHERS_DDL`:

```java
    /**
     * Matcher-editor spec 9.1: ordered tagging rules. {@code ordinal} is the evaluation order (dense), {@code id} the API
     * identity; {@code message_type} is the literal label, NULL unless {@code label_from = 'literal'}.
     */
    public static final String TOPIC_MESSAGE_TYPE_MATCHERS_DDL = """
            CREATE TABLE IF NOT EXISTS %s (
                id            INTEGER PRIMARY KEY DEFAULT nextval('seq_topic_message_type_matchers'),
                topic         VARCHAR NOT NULL,
                ordinal       INTEGER NOT NULL CHECK (ordinal >= 0),
                message_type  VARCHAR,
                label_from    VARCHAR NOT NULL DEFAULT 'literal' CHECK (label_from IN ('literal', 'value', 'firstKey')),
                id_source     VARCHAR NOT NULL CHECK (id_source IN ('key', 'value', 'header')),
                id_expression VARCHAR,
                UNIQUE (topic, ordinal),
                CHECK ((label_from = 'literal') = (message_type IS NOT NULL))
            )
            """;
```

In `createConfigTables`, replace the `CREATE TABLE IF NOT EXISTS topic_message_type_matchers (…)` statement with:

```java
            stmt.execute("CREATE SEQUENCE IF NOT EXISTS seq_topic_message_type_matchers START 1");
            // Ordered tagging rules (spec 9.1); a release-before-P2 table is rebuilt by migrateTopicMessageTypeMatchers.
            stmt.execute(TOPIC_MESSAGE_TYPE_MATCHERS_DDL.formatted("topic_message_type_matchers"));
```

after `migrateEntitySourceMatchers(conn);` add `migrateTopicMessageTypeMatchers(conn);`, and add the migration next to `migrateEntitySourceMatchers`:

```java
    /**
     * Spec 9.1: rebuilds {@code topic_message_type_matchers} once with ids, {@code ordinal} and {@code label_from}; today's
     * order ({@code rowid}) becomes the ordinal and every rule is literal, so tagging doesn't change. Runs only when the
     * table has no {@code ordinal}, in one transaction on the shared connection.
     */
    static void migrateTopicMessageTypeMatchers(Connection conn) throws SQLException {
        synchronized (conn) {
            if (hasColumn(conn, "topic_message_type_matchers", "ordinal")) return;
            boolean autoCommit = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try (Statement st = conn.createStatement()) {
                st.execute("CREATE SEQUENCE IF NOT EXISTS seq_topic_message_type_matchers START 1");
                st.execute("DROP TABLE IF EXISTS topic_message_type_matchers_v2");
                st.execute(TOPIC_MESSAGE_TYPE_MATCHERS_DDL.formatted("topic_message_type_matchers_v2"));
                st.execute("""
                        INSERT INTO topic_message_type_matchers_v2
                            (topic, ordinal, message_type, label_from, id_source, id_expression)
                        SELECT topic, CAST(row_number() OVER (PARTITION BY topic ORDER BY rowid) - 1 AS INTEGER),
                               message_type, 'literal', id_source, id_expression
                        FROM topic_message_type_matchers ORDER BY topic, rowid
                        """);
                st.execute("DROP TABLE topic_message_type_matchers");
                st.execute("ALTER TABLE topic_message_type_matchers_v2 RENAME TO topic_message_type_matchers");
                conn.commit();
                log.info("topic_message_type_matchers migrated: ids, explicit ordinal, label_from");
            } catch (SQLException e) {
                conn.rollback();
                throw e;
            } finally {
                conn.setAutoCommit(autoCommit);
            }
        }
    }
```

`DuckDBTestSupport.initSchema` — replace the old `topic_message_type_matchers` statement with:

```java
            st.execute("CREATE SEQUENCE IF NOT EXISTS seq_topic_message_type_matchers START 1");
            st.execute(com.joxette.db.SchemaManager.TOPIC_MESSAGE_TYPE_MATCHERS_DDL.formatted("topic_message_type_matchers"));
```

`db/init.sql` — replace the `topic_message_type_matchers` table with:

```sql
CREATE SEQUENCE IF NOT EXISTS seq_topic_message_type_matchers START 1;
CREATE TABLE IF NOT EXISTS topic_message_type_matchers (
    id            INTEGER PRIMARY KEY DEFAULT nextval('seq_topic_message_type_matchers'),
    topic         VARCHAR NOT NULL,
    ordinal       INTEGER NOT NULL CHECK (ordinal >= 0),
    message_type  VARCHAR,
    label_from    VARCHAR NOT NULL DEFAULT 'literal' CHECK (label_from IN ('literal', 'value', 'firstKey')),
    id_source     VARCHAR NOT NULL CHECK (id_source IN ('key', 'value', 'header')),
    id_expression VARCHAR,
    UNIQUE (topic, ordinal),
    CHECK ((label_from = 'literal') = (message_type IS NOT NULL))
);
```

`db/jooq-codegen-schema.sql` — replace the `topic_message_type_matchers` table with:

```sql
CREATE TABLE topic_message_type_matchers (
    id            INTEGER PRIMARY KEY,
    topic         VARCHAR NOT NULL,
    ordinal       INTEGER NOT NULL,
    message_type  VARCHAR,
    label_from    VARCHAR NOT NULL,
    id_source     VARCHAR NOT NULL,
    id_expression VARCHAR,
    UNIQUE (topic, ordinal)
);
```

`NodeCapabilities.java` — add `public static final String TAGGING_RULES_V2 = "tagging-rules-v2";` and make the Spring constructor advertise `List.of(DELETION_LEDGER, TAGGING_RULES_V2)`.

- [ ] **Step 4: Implement the repository**

`ConfigRepository.java` — add imports `com.joxette.api.error.PreconditionFailedException` (if not already) and replace the whole "Topic message-type matchers CRUD" section (`listTopicMatchers` … `deleteTopicMatcher`) with:

```java
    // -------------------------------------------------------------------------
    // Message tagging rules (matcher-editor spec 9.1): ordered, ids, labelFrom
    // -------------------------------------------------------------------------

    public static final int MAX_TAGGING_RULES = 32;

    @FunctionalInterface
    public interface SqlSupplier<T> {
        T get() throws SQLException;
    }

    /**
     * Runs {@code work} under this repository's {@code synchronized (duckDB)}: a read-decide-write sequence (and the
     * version a response names) sees no other config writer of this process in between.
     */
    public <T> T underConfigLock(SqlSupplier<T> work) throws SQLException {
        synchronized (duckDB) {
            return work.get();
        }
    }

    /** A topic's stored tagging rules with their version (spec 5.6). */
    public record VersionedTagging(String version, List<TopicMatcherConfig> rules) {}

    public List<TopicMatcherConfig> listTopicMatchers(String topic) throws SQLException {
        List<TopicMatcherConfig> result = new ArrayList<>();
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement(
                    "SELECT topic, id, ordinal, message_type, label_from, id_source, id_expression"
                    + " FROM topic_message_type_matchers WHERE topic = ? ORDER BY ordinal")) {
                ps.setString(1, topic);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) result.add(readTaggingRule(rs));
                }
            }
        }
        return result;
    }

    public List<TopicMatcherConfig> listAllTopicMatchers() throws SQLException {
        List<TopicMatcherConfig> result = new ArrayList<>();
        synchronized (duckDB) {
            try (Statement st = duckDB.createStatement();
                 ResultSet rs = st.executeQuery("SELECT topic, id, ordinal, message_type, label_from, id_source, id_expression"
                         + " FROM topic_message_type_matchers ORDER BY topic, ordinal")) {
                while (rs.next()) result.add(readTaggingRule(rs));
            }
        }
        return result;
    }

    public VersionedTagging versionedTaggingRules(String topic) throws SQLException {
        List<TopicMatcherConfig> rules = listTopicMatchers(topic);
        return new VersionedTagging(RuleListVersion.taggingRules(rules), rules);
    }

    /**
     * Replaces the topic's rules (also the reorder operation), conditional on {@code ifMatch} (null: unconditional): read,
     * check and rewrite in ONE transaction; an entry with one of the topic's ids keeps it.
     */
    public VersionedTagging replaceTaggingRules(String topic, List<TopicMatcherConfig> rules, String ifMatch) throws SQLException {
        List<TopicMatcherConfig> normalized = rules.stream().map(ConfigRepository::normalizeTaggingRule).toList();
        validateTaggingRules(normalized);
        synchronized (duckDB) {
            try {
                inTransaction(() -> {
                    List<TopicMatcherConfig> current = listTopicMatchers(topic);
                    String version = RuleListVersion.taggingRules(current);
                    if (ifMatch != null && !ifMatch.equals(version)) {
                        throw PreconditionFailedException.listChanged("tagging rules of topic '" + topic + "'", ifMatch, version);
                    }
                    Set<Integer> own = new HashSet<>();
                    for (TopicMatcherConfig r : current) own.add(r.id());
                    Set<Integer> listed = new HashSet<>();
                    for (TopicMatcherConfig r : normalized) {
                        if (r.id() == null) continue;
                        if (!own.contains(r.id())) throw ValidationException.field("rules", "rule id " + r.id() + " does not belong to topic " + topic);
                        if (!listed.add(r.id())) throw ValidationException.field("rules", "rule id " + r.id() + " is listed more than once");
                    }
                    rewriteTaggingRules(topic, normalized);
                });
            } catch (SQLException e) {
                if (ifMatch != null && com.joxette.db.ConfigTransactions.lostRace(e)) {
                    throw PreconditionFailedException.concurrentWrite("tagging rules of topic '" + topic + "'");
                }
                throw e;
            }
            return versionedTaggingRules(topic);
        }
    }

    /** Inserts {@code rule} at {@code position} (null = append). */
    public TopicMatcherConfig insertTaggingRule(String topic, TopicMatcherConfig rule, Integer position) throws SQLException {
        TopicMatcherConfig r = normalizeTaggingRule(rule).withId(null);
        synchronized (duckDB) {
            List<TopicMatcherConfig> list = new ArrayList<>(listTopicMatchers(topic));
            int at = position == null ? list.size() : position;
            if (at < 0 || at > list.size()) throw ValidationException.field("position", "must be between 0 and " + list.size());
            list.add(at, r);
            if (list.size() > MAX_TAGGING_RULES) throw tooManyTaggingRules();
            validateTaggingChange(list, at);
            rewriteTaggingRules(topic, list);
            return listTopicMatchers(topic).get(at);
        }
    }

    /** Changes one rule in place; null arguments keep the current value. */
    public TopicMatcherConfig updateTaggingRule(String topic, int id, String messageType, LabelFrom labelFrom, IdSource idSource,
                                                String idExpression) throws SQLException {
        synchronized (duckDB) {
            List<TopicMatcherConfig> list = new ArrayList<>(listTopicMatchers(topic));
            int index = indexOfTaggingRule(list, id);
            if (index < 0) throw new ResourceNotFoundException("No tagging rule " + id + " for topic " + topic);
            TopicMatcherConfig old = list.get(index);
            LabelFrom from = labelFrom == null ? old.labelFrom() : labelFrom;
            String label = messageType != null ? messageType : from == LabelFrom.LITERAL ? old.messageType() : null;
            TopicMatcherConfig updated = normalizeTaggingRule(new TopicMatcherConfig(topic, old.id(), old.ordinal(), label, from,
                    idSource == null ? old.idSource() : idSource, idExpression == null ? old.idExpression() : idExpression));
            list.set(index, updated);
            validateTaggingChange(list, index);
            rewriteTaggingRules(topic, list);
            return listTopicMatchers(topic).get(index);
        }
    }

    public boolean deleteTaggingRuleById(String topic, int id) throws SQLException {
        synchronized (duckDB) {
            List<TopicMatcherConfig> list = new ArrayList<>(listTopicMatchers(topic));
            int index = indexOfTaggingRule(list, id);
            if (index < 0) return false;
            list.remove(index);
            rewriteTaggingRules(topic, list);
            return true;
        }
    }

    /**
     * Deprecated label-addressed upsert (one release, spec 9.1): exactly one literal rule labelled {@code messageType} is
     * updated in place; none: a literal rule is appended; several: 409.
     */
    @Deprecated
    public TopicMatcherConfig upsertTopicMatcher(String topic, String messageType, String idSource, String idExpression)
            throws SQLException {
        IdSource source = IdSource.fromValue(idSource);
        synchronized (duckDB) {
            List<TopicMatcherConfig> list = new ArrayList<>(listTopicMatchers(topic));
            int index = indexOfLiteral(list, messageType, topic);
            if (index < 0) return insertTaggingRule(topic, new TopicMatcherConfig(topic, messageType, source, idExpression), null);
            TopicMatcherConfig old = list.get(index);
            list.set(index, normalizeTaggingRule(new TopicMatcherConfig(topic, old.id(), old.ordinal(), messageType,
                    LabelFrom.LITERAL, source, idExpression)));
            validateTaggingChange(list, index);
            rewriteTaggingRules(topic, list);
            return listTopicMatchers(topic).get(index);
        }
    }

    /** Deprecated label-addressed delete (one release): false when no literal rule has the label; 409 when several do. */
    @Deprecated
    public boolean deleteTopicMatcher(String topic, String messageType) throws SQLException {
        synchronized (duckDB) {
            List<TopicMatcherConfig> list = listTopicMatchers(topic);
            int index = indexOfLiteral(list, messageType, topic);
            return index >= 0 && deleteTaggingRuleById(topic, list.get(index).id());
        }
    }

    /** Null labelFrom → literal; a blank label or expression → null; labels trimmed. */
    public static TopicMatcherConfig normalizeTaggingRule(TopicMatcherConfig r) {
        LabelFrom from = r.labelFrom() == null ? LabelFrom.LITERAL : r.labelFrom();
        String label = r.messageType() == null || r.messageType().isBlank() ? null : r.messageType().trim();
        String expression = r.idExpression() == null || r.idExpression().isBlank() ? null : r.idExpression();
        return new TopicMatcherConfig(r.topic(), r.id(), r.ordinal(), label, from, r.idSource(), expression);
    }

    /** One rule's own fields (spec 9.1). */
    public static void validateTaggingRule(TopicMatcherConfig r) {
        if (r.idSource() == null) throw ValidationException.field("idSource", "is required (key, value or header)");
        LabelFrom from = r.labelFrom() == null ? LabelFrom.LITERAL : r.labelFrom();
        if (from == LabelFrom.LITERAL && r.messageType() == null) {
            throw ValidationException.field("messageType", "is required for labelFrom literal");
        }
        if (from != LabelFrom.LITERAL && r.messageType() != null) {
            throw ValidationException.field("messageType", "must be empty unless labelFrom is literal (the label comes from the message)");
        }
        if (from == LabelFrom.FIRST_KEY) {
            if (r.idSource() != IdSource.VALUE) throw ValidationException.field("idSource", "must be value for labelFrom firstKey");
            if (r.idExpression() != null) throw ValidationException.field("idExpression", "must be empty for labelFrom firstKey");
            return;
        }
        if (r.idSource() != IdSource.KEY && r.idExpression() == null) {
            throw ValidationException.field("idExpression", "an expression is required for source " + r.idSource().getValue());
        }
    }

    /** At most 32; each rule valid; no exact duplicates (source, expression and labelFrom, whatever the labels). */
    public static void validateTaggingRules(List<TopicMatcherConfig> rules) {
        if (rules.size() > MAX_TAGGING_RULES) throw tooManyTaggingRules();
        Map<String, Integer> seen = new HashMap<>();
        for (int i = 0; i < rules.size(); i++) {
            TopicMatcherConfig r = rules.get(i);
            validateTaggingRule(r);
            Integer first = seen.putIfAbsent(taggingIdentity(r), i);
            if (first != null) throw duplicateTaggingRule(rules, first, i);
        }
    }

    /** Index of the later rule of the first exact duplicate pair, or -1. */
    public static int taggingDuplicateOf(List<TopicMatcherConfig> rules) {
        Set<String> seen = new HashSet<>();
        for (int i = 0; i < rules.size(); i++) {
            if (rules.get(i) == null || rules.get(i).idSource() == null) continue;
            if (!seen.add(taggingIdentity(rules.get(i)))) return i;
        }
        return -1;
    }

    private void validateTaggingChange(List<TopicMatcherConfig> list, int changed) {
        TopicMatcherConfig r = list.get(changed);
        validateTaggingRule(r);
        String identity = taggingIdentity(r);
        for (int i = 0; i < list.size(); i++) {
            if (i != changed && taggingIdentity(list.get(i)).equals(identity)) throw duplicateTaggingRule(list, Math.min(i, changed), Math.max(i, changed));
        }
    }

    private static String taggingIdentity(TopicMatcherConfig r) {
        LabelFrom from = r.labelFrom() == null ? LabelFrom.LITERAL : r.labelFrom();
        String source = r.idSource() == null ? "" : r.idSource().getValue();
        String expression = r.idSource() == IdSource.KEY || from == LabelFrom.FIRST_KEY || r.idExpression() == null
                ? "" : r.idExpression().trim();
        return source + '\u0000' + expression + '\u0000' + from.wire();
    }

    private static ValidationException tooManyTaggingRules() {
        return ValidationException.field("rules", "at most " + MAX_TAGGING_RULES + " tagging rules per topic");
    }

    private static ValidationException duplicateTaggingRule(List<TopicMatcherConfig> list, int first, int second) {
        TopicMatcherConfig r = list.get(second);
        return ValidationException.field("rules", "duplicate rule (" + r.idSource().getValue()
                + (r.idExpression() == null ? "" : " " + r.idExpression()) + ", labelFrom " + r.labelFrom().wire() + "): "
                + describeTagging(list, first) + " and " + describeTagging(list, second)
                + " are the same; the second can never win, remove one");
    }

    private static String describeTagging(List<TopicMatcherConfig> list, int index) {
        TopicMatcherConfig r = list.get(index);
        List<String> parts = new ArrayList<>();
        if (r.id() != null) parts.add("id " + r.id());
        if (r.messageType() != null) parts.add("label '" + r.messageType() + "'");
        return "[" + index + "]" + (parts.isEmpty() ? "" : " (" + String.join(", ", parts) + ")");
    }

    private static int indexOfTaggingRule(List<TopicMatcherConfig> list, int id) {
        for (int i = 0; i < list.size(); i++) if (list.get(i).id() != null && list.get(i).id() == id) return i;
        return -1;
    }

    private static int indexOfLiteral(List<TopicMatcherConfig> list, String label, String topic) {
        int found = -1;
        for (int i = 0; i < list.size(); i++) {
            TopicMatcherConfig r = list.get(i);
            if (r.labelFrom() != LabelFrom.LITERAL || !label.equals(r.messageType())) continue;
            if (found >= 0) throw new ConflictException("Several tagging rules of topic " + topic + " are labelled '" + label
                    + "'; address them by id");
            found = i;
        }
        return found;
    }

    private static TopicMatcherConfig readTaggingRule(ResultSet rs) throws SQLException {
        return new TopicMatcherConfig(rs.getString("topic"), rs.getInt("id"), rs.getInt("ordinal"), rs.getString("message_type"),
                LabelFrom.fromWire(rs.getString("label_from")), IdSource.fromValue(rs.getString("id_source")),
                rs.getString("id_expression"));
    }

    /** DELETE + INSERT in one transaction; ordinal = list index; kept ids are re-used. */
    private void rewriteTaggingRules(String topic, List<TopicMatcherConfig> rules) throws SQLException {
        synchronized (duckDB) {
            inTransaction(() -> {
                Set<Integer> existing = new HashSet<>();
                try (PreparedStatement ps = duckDB.prepareStatement("SELECT id FROM topic_message_type_matchers WHERE topic = ?")) {
                    ps.setString(1, topic);
                    try (ResultSet rs = ps.executeQuery()) {
                        while (rs.next()) existing.add(rs.getInt(1));
                    }
                }
                try (PreparedStatement del = duckDB.prepareStatement("DELETE FROM topic_message_type_matchers WHERE topic = ?")) {
                    del.setString(1, topic);
                    del.executeUpdate();
                }
                if (rules.isEmpty()) return;
                try (PreparedStatement kept = duckDB.prepareStatement("""
                        INSERT INTO topic_message_type_matchers (topic, ordinal, message_type, label_from, id_source, id_expression, id)
                        VALUES (?, ?, ?, ?, ?, ?, ?)""");
                     PreparedStatement fresh = duckDB.prepareStatement("""
                        INSERT INTO topic_message_type_matchers (topic, ordinal, message_type, label_from, id_source, id_expression)
                        VALUES (?, ?, ?, ?, ?, ?)""")) {
                    for (int i = 0; i < rules.size(); i++) {
                        TopicMatcherConfig r = rules.get(i);
                        boolean keep = r.id() != null && existing.contains(r.id());
                        PreparedStatement ps = keep ? kept : fresh;
                        ps.setString(1, topic);
                        ps.setInt(2, i);
                        ps.setString(3, r.messageType());
                        ps.setString(4, (r.labelFrom() == null ? LabelFrom.LITERAL : r.labelFrom()).wire());
                        ps.setString(5, r.idSource().getValue());
                        ps.setString(6, r.idExpression());
                        if (keep) ps.setInt(7, r.id());
                        ps.executeUpdate();
                    }
                }
            });
        }
    }
```

Note on `storedDuplicatesMakeAPutOfTheStoredList400NamingBoth`: the test bypasses validation by a direct INSERT; `replaceTaggingRules` validates the whole list first, so the 400 names `[0]` and `[2]`.

- [ ] **Step 5: Run tests to verify they pass**

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest='RuleListVersionTest,TaggingRulesMigrationTest,ConfigRepositoryTaggingRulesTest,ErasureLedgerTest,MessageRouterTest,TopicRecorderRoutingSnapshotTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS.

- [ ] **Step 6: Commit**

```bash
git add joxette-service/src/main/java/com/joxette/management/LabelFrom.java \
  joxette-service/src/main/java/com/joxette/management/TopicMatcherConfig.java \
  joxette-service/src/main/java/com/joxette/management/RuleListVersion.java \
  joxette-service/src/main/java/com/joxette/management/ConfigRepository.java \
  joxette-service/src/main/java/com/joxette/db/SchemaManager.java \
  joxette-service/src/main/java/com/joxette/erasure/NodeCapabilities.java \
  joxette-service/src/test/java/com/joxette/support/DuckDBTestSupport.java \
  joxette-service/src/main/resources/db/init.sql joxette-service/src/main/resources/db/jooq-codegen-schema.sql \
  joxette-service/src/test/java/com/joxette/management/RuleListVersionTest.java \
  joxette-service/src/test/java/com/joxette/db/TaggingRulesMigrationTest.java \
  joxette-service/src/test/java/com/joxette/management/ConfigRepositoryTaggingRulesTest.java
git commit -m "Tagging rules: ordered table with ids and labelFrom, migration, repository with versions

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task P2-2: Router labels from `literal`, `value` and `firstKey` rules

**Files:**
- Create: `joxette-service/src/main/java/com/joxette/replay/TaggingLabels.java`
- Modify: `joxette-service/src/main/java/com/joxette/replay/MessageRouter.java`
- Test: `joxette-service/src/test/java/com/joxette/replay/TaggingLabelsTest.java`

**Interfaces:**
- Consumes: `TopicMatcherConfig`, `LabelFrom` (P2-1); `ParsedValue` (index); `EntityIdExtractor#extractDetailed(KafkaMessage, ParsedValue, IdSource, String, boolean)`.
- Produces: `TaggingLabels.LABEL` (`[A-Za-z0-9._:/-]{1,128}`), `record TaggingLabels.Result(String label, int ordinal)`, `static String firstKey(ParsedValue)`, `static Result label(EntityIdExtractor, KafkaMessage, ParsedValue, List<TopicMatcherConfig>, boolean logFailures)` (null: no rule labels the message). `MessageRouter`'s general-row label uses it.

- [ ] **Step 1: Write the failing test**

```java
package com.joxette.replay;

import com.joxette.config.JoxetteProperties;
import com.joxette.index.ParsedValue;
import com.joxette.management.ConfigRepository;
import com.joxette.management.IdSource;
import com.joxette.management.LabelFrom;
import com.joxette.management.TopicMatcherConfig;
import com.joxette.metrics.JoxetteMetrics;
import com.joxette.support.DuckDBTestSupport;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class TaggingLabelsTest {

    static final EntityIdExtractor EXTRACTOR = new EntityIdExtractor();

    static KafkaMessage msg(String value, KafkaMessage.Header... headers) {
        return new KafkaMessage("feed", 0, 0, 0, "k", value == null ? null : value.getBytes(StandardCharsets.UTF_8), List.of(headers));
    }

    static TaggingLabels.Result label(KafkaMessage m, TopicMatcherConfig... rules) {
        return TaggingLabels.label(EXTRACTOR, m, new ParsedValue(m.value()), List.of(rules), false);
    }

    static final TopicMatcherConfig FIRST_KEY = new TopicMatcherConfig("feed", 1, 0, null, LabelFrom.FIRST_KEY, IdSource.VALUE, null);
    static final TopicMatcherConfig FALLBACK = new TopicMatcherConfig("feed", 2, 1, "fallback", LabelFrom.LITERAL, IdSource.KEY, null);

    @ParameterizedTest(name = "{0} -> {1}")
    @CsvSource(delimiter = '|', nullValues = "NULL", value = {
            "{\"marketSet\":{\"a\":1},\"x\":2}|marketSet",
            "{\"b\":1,\"a\":2}|b",
            "{}|fallback",
            "[1,2]|fallback",
            "42|fallback",
            "not json|fallback",
            "{\"a\":{\"x\":1,\"x\":2}}|fallback",
            "{\"bad key\":1}|fallback",
            "NULL|fallback"})
    void firstKeyLabelsByTheFirstObjectKeyInDocumentOrder(String value, String expected) {
        assertThat(label(msg(value), FIRST_KEY, FALLBACK).label()).isEqualTo(expected);
    }

    @ParameterizedTest(name = "{0} -> {1}")
    @CsvSource(delimiter = '|', nullValues = "NULL", value = {
            "MarketSet|MarketSet",
            "com.example:Fixture/v2|com.example:Fixture/v2",
            "has space|fallback",
            "''|fallback"})
    void valueLabelsMustBeShortAndPlain(String header, String expected) {
        TopicMatcherConfig fromHeader = new TopicMatcherConfig("feed", 3, 0, null, LabelFrom.VALUE, IdSource.HEADER, "__TypeId__");
        KafkaMessage m = msg("{}", new KafkaMessage.Header("__TypeId__", header.getBytes(StandardCharsets.UTF_8)));
        assertThat(label(m, fromHeader, FALLBACK).label()).isEqualTo(expected);
    }

    @Test
    void aValueLabelLongerThan128CharactersFallsThrough() {
        TopicMatcherConfig fromValue = new TopicMatcherConfig("feed", 3, 0, null, LabelFrom.VALUE, IdSource.VALUE, "$.t");
        assertThat(label(msg("{\"t\":\"" + "a".repeat(129) + "\"}"), fromValue, FALLBACK).ordinal()).isEqualTo(1);
    }

    @Test
    void literalRulesKeepTheirMeaning_andNoMatchIsNull() {
        TopicMatcherConfig literal = new TopicMatcherConfig("feed", 4, 0, "order", LabelFrom.LITERAL, IdSource.VALUE, "$.orderId");
        assertThat(label(msg("{\"orderId\":\"1\"}"), literal).label()).isEqualTo("order");
        assertThat(label(msg("{}"), literal)).isNull();
    }

    @Test
    void theRouterLabelsGeneralRowsWithTheNewRules() throws Exception {
        try (Connection conn = DuckDBTestSupport.newConnection()) {
            ConfigRepository config = new ConfigRepository(conn, new JoxetteProperties());
            config.upsertTopic("feed", "general", false);
            config.replaceTaggingRules("feed", List.of(FIRST_KEY.withId(null)), null);
            MessageRouter router = new MessageRouter(config, EXTRACTOR, new JoxetteMetrics(new SimpleMeterRegistry()));
            router.reload();
            assertThat(router.route(msg("{\"resultSet\":{}}")).generalRoute().messageType()).isEqualTo("resultSet");
        }
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest=TaggingLabelsTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: compilation FAILS (`TaggingLabels` missing).

- [ ] **Step 3: Implement**

`TaggingLabels.java`:

```java
package com.joxette.replay;

import com.joxette.index.ParsedValue;
import com.joxette.management.LabelFrom;
import com.joxette.management.TopicMatcherConfig;
import tools.jackson.databind.JsonNode;

import java.util.List;
import java.util.regex.Pattern;

/**
 * Spec 9.1: the general row's label. Rules run in order; the first that yields a label wins. {@code literal}: its label
 * when its expression extracts a value; {@code value}: the extracted text when it is 1–128 characters of
 * {@code [A-Za-z0-9._:/-]}, else no label; {@code firstKey}: the first key, in document order, of the value's top-level
 * object (strict parse: a duplicate key anywhere, invalid JSON, a non-object or {@code {}} yields none), same check.
 */
public final class TaggingLabels {

    public static final Pattern LABEL = Pattern.compile("[A-Za-z0-9._:/-]{1,128}");

    /** The label and the deciding rule's position. */
    public record Result(String label, int ordinal) {}

    private TaggingLabels() {}

    public static String firstKey(ParsedValue parsed) {
        JsonNode tree = parsed.tree();
        if (tree == null || !tree.isObject() || tree.isEmpty()) return null;
        String key = tree.properties().iterator().next().getKey();
        return LABEL.matcher(key).matches() ? key : null;
    }

    public static Result label(EntityIdExtractor extractor, KafkaMessage message, ParsedValue parsed,
                               List<TopicMatcherConfig> rules, boolean logFailures) {
        for (int i = 0; i < rules.size(); i++) {
            TopicMatcherConfig r = rules.get(i);
            LabelFrom from = r.labelFrom() == null ? LabelFrom.LITERAL : r.labelFrom();
            String label = switch (from) {
                case LITERAL -> extractor.extractDetailed(message, parsed, r.idSource(), r.idExpression(), logFailures)
                        .value().isPresent() ? r.messageType() : null;
                case VALUE -> extractor.extractDetailed(message, parsed, r.idSource(), r.idExpression(), logFailures)
                        .value().filter(v -> LABEL.matcher(v).matches()).orElse(null);
                case FIRST_KEY -> firstKey(parsed);
            };
            if (label != null) return new Result(label, i);
        }
        return null;
    }
}
```

`MessageRouter.java`:
1. In `reload()`, replace the `topicMatchers` block with:

```java
        Map<String, List<TopicMatcherConfig>> topicMatchers = new HashMap<>();
        for (TopicMatcherConfig m : configRepo.listAllTopicMatchers()) {
            topicMatchers.computeIfAbsent(m.topic(), k -> new ArrayList<>()).add(m);
        }
```

2. In `RoutingTables`, change `Map<String, List<TopicMatcherEntry>> topicMatchers` to `Map<String, List<TopicMatcherConfig>> topicMatchers`, and delete the `TopicMatcherEntry` record.
3. Replace `Label.get()` with:

```java
        String get() {
            if (!computed) {
                computed = true;
                TaggingLabels.Result r = TaggingLabels.label(extractor, message, parsed,
                        t.topicMatchers().getOrDefault(message.topic(), List.of()), logFailures);
                value = r == null ? null : r.label();
            }
            return value;
        }
```

and update the Label Javadoc to "The general row's label from the topic's tagging rules ({@link TaggingLabels}), computed at most once."

- [ ] **Step 4: Run tests to verify they pass**

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest='TaggingLabelsTest,MessageRouterTest,MessageRouterParityTest,MessageRouterIndexTest,TopicRecorderRoutingSnapshotTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add joxette-service/src/main/java/com/joxette/replay/TaggingLabels.java \
  joxette-service/src/main/java/com/joxette/replay/MessageRouter.java \
  joxette-service/src/test/java/com/joxette/replay/TaggingLabelsTest.java
git commit -m "Router: tagging labels from literal, value and firstKey rules

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task P2-3: Tagging rules REST API — ids, ordinals, `labelFrom`, versions

**Files:**
- Modify: `joxette-service/src/main/java/com/joxette/management/TopicController.java`
- Modify: `docs/metadata-index.md`, `CLAUDE.md`, `docs/openapi.json` (regenerated)
- Test: `joxette-service/src/test/java/com/joxette/management/TopicControllerTaggingTest.java`

**Interfaces:**
- Consumes: the P2-1 repository methods; `IfMatch.parse` (P1-2).
- Produces (TopicController): `AddMatcherRequest(String messageType, String labelFrom, String idSource, String idExpression, Integer position)`, `ReplaceTaggingRuleEntry(Integer id, String messageType, String labelFrom, String idSource, String idExpression)`, `PatchTaggingRuleRequest(String messageType, String labelFrom, String idSource, String idExpression)`, `TaggingRuleResponse(String topic, Integer id, Integer ordinal, String messageType, LabelFrom labelFrom, IdSource idSource, String idExpression, String listVersion)`. REST: `GET /v1/topics/{topic}/matchers` (+ `ETag`), `PUT` (`If-Match`), `POST` (`position`; deprecated literal upsert), `PATCH …/{id}`, `DELETE …/{id}` (non-numeric: deprecated label delete).

- [ ] **Step 1: Write the failing test**

```java
package com.joxette.management;

import com.joxette.api.error.GlobalExceptionHandler;
import com.joxette.config.JoxetteProperties;
import com.joxette.config.events.ConfigEventBus;
import com.joxette.db.SchemaManager;
import com.joxette.recording.RecordingCoordinator;
import com.joxette.support.DuckDBTestSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.sql.Connection;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

class TopicControllerTaggingTest {

    Connection conn;
    ConfigRepository repo;
    MockMvc mvc;

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newConnection();
        repo = new ConfigRepository(conn, new JoxetteProperties());
        repo.upsertTopic("feed", "both", false);
        repo.replaceTaggingRules("feed", List.of(new TopicMatcherConfig("feed", "marketSet", IdSource.VALUE, "$.marketSet")), null);
        TopicController controller = new TopicController(repo, mock(RecordingCoordinator.class), mock(KafkaTopicAdmin.class),
                mock(ConfigEventBus.class), mock(SchemaManager.class));
        mvc = MockMvcBuilders.standaloneSetup(controller).setControllerAdvice(new GlobalExceptionHandler()).build();
    }

    @AfterEach
    void tearDown() throws Exception {
        conn.close();
    }

    String version() throws Exception {
        return repo.versionedTaggingRules("feed").version();
    }

    @Test
    void getListsRulesWithIdsOrdinalsLabelFromAndTheETag() throws Exception {
        mvc.perform(get("/topics/feed/matchers"))
                .andExpect(status().isOk())
                .andExpect(header().string("ETag", "\"" + version() + "\""))
                .andExpect(jsonPath("$[0].id").isNumber())
                .andExpect(jsonPath("$[0].ordinal").value(0))
                .andExpect(jsonPath("$[0].labelFrom").value("literal"));
    }

    @ParameterizedTest(name = "If-Match {0}")
    @CsvSource({"current,200", "stale,412", "absent,200"})
    void putReplacesTheOrderedList(String which, int expected) throws Exception {
        String v = version();
        var request = put("/topics/feed/matchers").contentType(MediaType.APPLICATION_JSON)
                .content("[{\"labelFrom\":\"firstKey\",\"idSource\":\"value\"},"
                        + "{\"labelFrom\":\"value\",\"idSource\":\"header\",\"idExpression\":\"__TypeId__\"}]");
        if (which.equals("current")) request.header("If-Match", "\"" + v + "\"");
        if (which.equals("stale")) request.header("If-Match", "\"ffffffffffffffff\"");
        var result = mvc.perform(request).andExpect(status().is(expected));
        if (expected == 200) {
            result.andExpect(header().string("ETag", "\"" + version() + "\""))
                    .andExpect(jsonPath("$[0].labelFrom").value("firstKey"))
                    .andExpect(jsonPath("$[1].ordinal").value(1));
        } else {
            result.andExpect(jsonPath("$.currentVersion").value(v));
        }
    }

    @Test
    void postInsertsAtAPosition_orUpdatesTheSingleLiteralRuleOfThatLabel() throws Exception {
        mvc.perform(post("/topics/feed/matchers").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"labelFrom\":\"value\",\"idSource\":\"header\",\"idExpression\":\"__TypeId__\",\"position\":0}"))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.ordinal").value(0))
                .andExpect(jsonPath("$.listVersion").value(version()));
        int id = repo.listTopicMatchers("feed").get(1).id();
        mvc.perform(post("/topics/feed/matchers").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"messageType\":\"marketSet\",\"idSource\":\"value\",\"idExpression\":\"$.ms\"}"))
                .andExpect(status().isCreated())
                .andExpect(header().string("Deprecation", "true"))
                .andExpect(jsonPath("$.id").value(id))
                .andExpect(jsonPath("$.idExpression").value("$.ms"));
    }

    @Test
    void patchAndDeleteById_andTheDeprecatedLabelDelete() throws Exception {
        int id = repo.listTopicMatchers("feed").getFirst().id();
        mvc.perform(patch("/topics/feed/matchers/" + id).contentType(MediaType.APPLICATION_JSON).content("{\"messageType\":\"ms\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.messageType").value("ms"));
        mvc.perform(delete("/topics/feed/matchers/ms"))
                .andExpect(status().isNoContent())
                .andExpect(header().string("Deprecation", "true"));
        repo.replaceTaggingRules("feed", List.of(new TopicMatcherConfig("feed", "x", IdSource.KEY, null)), null);
        int other = repo.listTopicMatchers("feed").getFirst().id();
        mvc.perform(delete("/topics/feed/matchers/" + other))
                .andExpect(status().isNoContent())
                .andExpect(header().string("ETag", "\"" + version() + "\""));
        assertThat(repo.listTopicMatchers("feed")).isEmpty();
    }

    @Test
    void anUnknownLabelSourceIs400() throws Exception {
        mvc.perform(post("/topics/feed/matchers").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"labelFrom\":\"guess\",\"idSource\":\"value\",\"idExpression\":\"$.a\"}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errors[0].field").value("labelFrom"));
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest=TopicControllerTaggingTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: FAIL (no PUT/PATCH, no ETag, the old POST requires `messageType`).

- [ ] **Step 3: Implement**

In `TopicController.java`, add imports `com.fasterxml.jackson.annotation.JsonInclude`, `com.joxette.api.error.ValidationException`, `com.joxette.api.error.ConflictException` (already), `io.swagger.v3.oas.annotations.Operation`, and replace `AddMatcherRequest` and the whole "Message-type matchers" section with:

```java
    /** {@code labelFrom}: literal (default) | value | firstKey; {@code position}: 0-based insert position (default append). */
    public record AddMatcherRequest(String messageType, String labelFrom, String idSource, String idExpression, Integer position) {}
    /** One entry of {@code PUT …/matchers}: an entry with an {@code id} keeps that rule; list order is evaluation order. */
    public record ReplaceTaggingRuleEntry(Integer id, String messageType, String labelFrom, String idSource, String idExpression) {}
    /** Absent fields keep their value. */
    public record PatchTaggingRuleRequest(String messageType, String labelFrom, String idSource, String idExpression) {}
    /** A rule as POST/PATCH answer it: the stored rule plus its list's new version. */
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record TaggingRuleResponse(String topic, Integer id, Integer ordinal, String messageType, LabelFrom labelFrom,
                                      IdSource idSource, String idExpression, String listVersion) {
        static TaggingRuleResponse of(TopicMatcherConfig r, String listVersion) {
            return new TaggingRuleResponse(r.topic(), r.id(), r.ordinal(), r.messageType(), r.labelFrom(), r.idSource(),
                    r.idExpression(), listVersion);
        }
    }

    // -------------------------------------------------------------------------
    // Message tagging rules (spec 9.1): ordered, addressed by id
    // -------------------------------------------------------------------------

    private static IdSource taggingSource(String raw) {
        if (raw == null) throw ValidationException.field("idSource", "is required (key, value or header)");
        try {
            return IdSource.fromValue(raw);
        } catch (IllegalArgumentException e) {
            throw ValidationException.field("idSource", "must be key, value or header (got '" + raw + "')");
        }
    }

    private static String blankToNull(String s) {
        return s == null || s.isBlank() ? null : s;
    }

    private void requireTopic(String topic) throws SQLException {
        config.findTopic(topic).orElseThrow(() -> ResourceNotFoundException.topic(topic));
    }

    @GetMapping(value = "/{topic}/matchers", produces = MediaType.APPLICATION_JSON_VALUE)
    @Operation(summary = "The topic's tagging rules in evaluation order",
            description = "Each rule has an id, an ordinal and labelFrom (literal | value | firstKey). The list version is the ETag.")
    public ResponseEntity<List<TopicMatcherConfig>> listMatchers(@PathVariable String topic) throws SQLException {
        requireTopic(topic);
        ConfigRepository.VersionedTagging v = config.versionedTaggingRules(topic);
        return ResponseEntity.ok().eTag(v.version()).body(v.rules());
    }

    @PutMapping(value = "/{topic}/matchers", consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    @Operation(summary = "Replace the ordered tagging rules (also reorders)",
            description = "With If-Match the replace is conditional (412 ERR_PRECONDITION_FAILED with currentVersion). At most "
                    + "32 rules; exact duplicates (same source, expression and labelFrom) are a 400. The new version is the ETag.")
    public ResponseEntity<List<TopicMatcherConfig>> replaceMatchers(@PathVariable String topic,
            @RequestHeader(value = "If-Match", required = false) String ifMatch,
            @RequestBody List<ReplaceTaggingRuleEntry> body) throws SQLException {
        requireTopic(topic);
        if (body.contains(null)) throw ValidationException.field("rules", "entries must not be null");
        List<TopicMatcherConfig> rules = body.stream()
                .map(e -> new TopicMatcherConfig(topic, e.id(), null, blankToNull(e.messageType()), LabelFrom.fromWire(e.labelFrom()),
                        taggingSource(e.idSource()), e.idExpression()))
                .toList();
        ConfigRepository.VersionedTagging stored = config.replaceTaggingRules(topic, rules, IfMatch.parse(ifMatch));
        publish(topic, "updated");
        return ResponseEntity.ok().eTag(stored.version()).body(stored.rules());
    }

    @PostMapping(value = "/{topic}/matchers", consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    @Operation(summary = "Insert a tagging rule (position: 0-based, default append)",
            description = "Deprecated for one release: a literal messageType that exactly one literal rule already has updates "
                    + "that rule in place (Deprecation: true, Link to PATCH …/matchers/{id}); several are a 409.")
    @SuppressWarnings("deprecation")
    public ResponseEntity<TaggingRuleResponse> addMatcher(@PathVariable String topic, @RequestBody AddMatcherRequest body)
            throws SQLException {
        requireTopic(topic);
        LabelFrom from = LabelFrom.fromWire(body.labelFrom());
        IdSource source = taggingSource(body.idSource());
        String label = blankToNull(body.messageType());
        record Added(TopicMatcherConfig rule, boolean inPlace, String listVersion) {}
        // decide (label count) and write in ONE critical section, and name that write's version
        Added added = config.underConfigLock(() -> {
            long sameLabel = label == null || from != LabelFrom.LITERAL ? 0 : config.listTopicMatchers(topic).stream()
                    .filter(r -> r.labelFrom() == LabelFrom.LITERAL && label.equals(r.messageType())).count();
            if (sameLabel > 1) {
                throw new ConflictException("Several tagging rules of topic " + topic + " are labelled '" + label
                        + "'; address them by id");
            }
            TopicMatcherConfig stored = sameLabel == 1
                    ? config.upsertTopicMatcher(topic, label, source.getValue(), body.idExpression())
                    : config.insertTaggingRule(topic, new TopicMatcherConfig(topic, null, null, label, from, source,
                            body.idExpression()), body.position());
            return new Added(stored, sameLabel == 1, config.versionedTaggingRules(topic).version());
        });
        publish(topic, "updated");
        ResponseEntity.BodyBuilder created = ResponseEntity.status(201).eTag(added.listVersion());
        if (added.inPlace()) {
            log.warn("Deprecated: POST /topics/{}/matchers with existing label '{}' updated rule {} in place; use PATCH …/matchers/{}",
                    topic, label, added.rule().id(), added.rule().id());
            created.header("Deprecation", "true").header("Link", "</v1/topics/" + topic + "/matchers/" + added.rule().id()
                    + ">; rel=\"successor-version\"");
        }
        return created.body(TaggingRuleResponse.of(added.rule(), added.listVersion()));
    }

    @PatchMapping(value = "/{topic}/matchers/{id}", consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    @Operation(summary = "Change one tagging rule in place (position and id kept; absent fields keep their value)")
    public ResponseEntity<TaggingRuleResponse> patchMatcher(@PathVariable String topic, @PathVariable int id,
                                                            @RequestBody PatchTaggingRuleRequest body) throws SQLException {
        requireTopic(topic);
        LabelFrom from = body.labelFrom() == null ? null : LabelFrom.fromWire(body.labelFrom());
        IdSource source = body.idSource() == null ? null : taggingSource(body.idSource());
        TaggingRuleResponse response = config.underConfigLock(() -> {
            TopicMatcherConfig updated = config.updateTaggingRule(topic, id, body.messageType(), from, source, body.idExpression());
            return TaggingRuleResponse.of(updated, config.versionedTaggingRules(topic).version());
        });
        publish(topic, "updated");
        return ResponseEntity.ok().eTag(response.listVersion()).body(response);
    }

    @DeleteMapping("/{topic}/matchers/{id}")
    @Operation(summary = "Delete a tagging rule by id",
            description = "A non-numeric segment is the deprecated label form (one release): deletes the single literal rule "
                    + "with that label (409 if several, 404 if none) and answers with Deprecation: true. A label made only "
                    + "of digits is read as an id.")
    @SuppressWarnings("deprecation")
    public ResponseEntity<Void> deleteMatcher(@PathVariable String topic, @PathVariable("id") String segment) throws SQLException {
        requireTopic(topic);
        boolean byId = segment.matches("[0-9]{1,9}");
        String version = config.underConfigLock(() -> {
            boolean deleted = byId ? config.deleteTaggingRuleById(topic, Integer.parseInt(segment))
                    : config.deleteTopicMatcher(topic, segment);
            if (!deleted) throw ResourceNotFoundException.topicMatcher(topic, segment);
            return config.versionedTaggingRules(topic).version();
        });
        publish(topic, "updated");
        ResponseEntity.HeadersBuilder<?> noContent = ResponseEntity.noContent().eTag(version);
        if (!byId) {
            log.warn("Deprecated: DELETE /topics/{}/matchers/{} (by label); delete by id", topic, segment);
            noContent.header("Deprecation", "true");
        }
        return noContent.build();
    }
```

`docs/metadata-index.md` — append:

```markdown
## Matcher editor (P2)

### Tagging rules are ordered and may take their label from the message

`topic_message_type_matchers` is rebuilt with `id`, `ordinal` and `label_from` (`literal` | `value` | `firstKey`); the
existing order (`rowid`) becomes the ordinal and every existing rule stays literal. Rules run in order; the first that
yields a label wins: `literal` its label, `value` the extracted text when it is 1–128 characters of `[A-Za-z0-9._:/-]`,
`firstKey` the first key (document order) of the value's top-level object (source value, no expression; a duplicate key
anywhere, a non-object, `{}` or invalid JSON yields none). Otherwise the next rule runs.

API: `GET /v1/topics/{topic}/matchers` (ids, ordinals, `labelFrom`, `ETag`), `PUT` (ordered list, `If-Match`), `POST` with
`position`, `PATCH …/{id}`, `DELETE …/{id}`. `DELETE …/{label}` and the label upsert of `POST` stay one release,
deprecated. At most 32 rules; exact duplicates (same source, expression and `labelFrom`) are a `400`.

**Release note (P2), behaviour changes:** the deprecated label upsert (`POST` with an existing literal label) now validates
like every write, so a `value`/`header` rule without an expression, accepted before, is a `400`; `PATCH …/{id}` can't
clear `idExpression` by sending `null` (absent and `null` both keep it; replace the list with `PUT` instead); a label made
only of digits can no longer be deleted by label (`DELETE …/{segment}` reads it as an id): delete by id. Versions named
by `PUT`/`POST`/`PATCH`/`DELETE` describe exactly that write's list; a conditional `PUT` that loses to a concurrent writer
is `412` with `reason: "concurrent-write"`.

**Release note (P2), upgrade:** finish the rolling upgrade before editing tagging rules: an older node's label upsert fails once
the table is rebuilt, and an older router reads `NULL` labels for `value`/`firstKey` rules. Use `value`/`firstKey` rules
only after every node runs P2. A downgrade past P2 requires deleting `value`/`firstKey` rules and making literal labels
unique per topic first. Each P2 node advertises `tagging-rules-v2` in `node_capabilities`; an enforced cluster-wide gate
waits for the shared coordination state (spec 19).
```

`CLAUDE.md` — in "Topic Recording Management" add rows:
`| PUT | \`/topics/{topic}/matchers\` | Replace the ordered tagging rules (\`If-Match\`; \`labelFrom\` literal/value/firstKey) |`
`| PATCH/DELETE | \`/topics/{topic}/matchers/{id}\` | Change or delete one tagging rule by id |`

- [ ] **Step 4: Run tests to verify they pass**

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest='TopicControllerTaggingTest,TopicControllerTest,TopicControllerProblemDetailTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS.

- [ ] **Step 5: Regenerate the OpenAPI document**

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service verify -Dit.test=SpringDocIT -Dtest=NoSuchTest -Dsurefire.failIfNoSpecifiedTests=false -Dfailsafe.failIfNoSpecifiedTests=false && git diff --stat docs/openapi.json`
Expected: BUILD SUCCESS; the tagging operations and schemas change.

- [ ] **Step 6: Commit**

```bash
git add joxette-service/src/main/java/com/joxette/management/TopicController.java \
  joxette-service/src/test/java/com/joxette/management/TopicControllerTaggingTest.java \
  docs/metadata-index.md CLAUDE.md docs/openapi.json
git commit -m "Tagging rules API: ordered list with versions, insert at a position, patch and delete by id

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task P2-4: Preview `messageTypes`, `typeHits` and `fieldIssues`

**Files:**
- Modify: `joxette-service/src/main/java/com/joxette/index/IndexPreviewService.java`
- Modify: `docs/metadata-index.md`, `docs/openapi.json` (regenerated)
- Test: `joxette-service/src/test/java/com/joxette/index/IndexPreviewTaggingTest.java`

**Interfaces:**
- Consumes: `TaggingLabels` (P2-2); `ConfigRepository.normalizeTaggingRule`, `validateTaggingRule`, `validateTaggingRules`, `taggingDuplicateOf`, `MAX_TAGGING_RULES` (P2-1); `ValidationException.at` (P1-1).
- Produces:
  - `IndexPreviewService.PreviewTaggingRule(Integer id, String messageType, String labelFrom, String idSource, String idExpression)`, `TypeHits(int ordinal, long hits)`.
  - `PreviewRequest` gains `List<PreviewTaggingRule> messageTypes` as its last component (the 6- and 10-argument constructors stay).
  - `MessageResult` gains `String messageType`, `Integer messageTypeOrdinal` (the deciding rule's position, so the editor can list the labels each rule produced) and `Map<String, String> fieldIssues` as its last components; `PreviewResponse` gains `List<TypeHits> typeHits` as its last component; `Evaluated` gains `List<TypeHits> typeHits` as its last component.
  - `Evaluated evaluate(TopicIndexPlan, List<PreviewSampler.SampledMessage>, List<TopicMatcherConfig> tagging, CancelToken)`.

- [ ] **Step 1: Write the failing test**

```java
package com.joxette.index;

import com.joxette.api.error.ValidationException;
import com.joxette.config.JoxetteProperties;
import com.joxette.management.ConfigRepository;
import com.joxette.management.IdSource;
import com.joxette.management.TopicMatcherConfig;
import com.joxette.metrics.JoxetteMetrics;
import com.joxette.replay.EntityIdExtractor;
import com.joxette.replay.MessageRouter;
import com.joxette.support.DuckDBTestSupport;
import com.joxette.timeline.StreamQueryExecutor;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.duckdb.DuckDBConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IndexPreviewTaggingTest {

    Connection conn;
    Connection executorBase;
    StreamQueryExecutor executor;
    IndexPreviewService service;
    ConfigRepository config;

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newConnection();
        JoxetteProperties props = new JoxetteProperties();
        config = new ConfigRepository(conn, props);
        IndexConfigRepository index = new IndexConfigRepository(conn, props);
        config.upsertTopic("feed", "general", false);
        config.replaceTaggingRules("feed", List.of(new TopicMatcherConfig("feed", "stored", IdSource.KEY, null)), null);
        index.replaceFields("feed", List.of(new IndexedFieldConfig("status", IdSource.VALUE, "$.status", IndexedFieldType.STRING)));
        MessageRouter router = new MessageRouter(config, new EntityIdExtractor(), new JoxetteMetrics(new SimpleMeterRegistry()), index, props);
        executorBase = ((DuckDBConnection) conn).duplicate();
        executor = new StreamQueryExecutor(executorBase, Duration.ofSeconds(5), 2);
        service = new IndexPreviewService(config, index, router, new EntityIdExtractor(), executor, props);
    }

    @AfterEach
    void tearDown() throws Exception {
        executor.close();
        executorBase.close();
        conn.close();
    }

    static IndexPreviewService.PreviewRequest request(List<IndexPreviewService.PreviewTaggingRule> rules, String... values) {
        List<IndexPreviewService.PreviewMessage> messages = java.util.Arrays.stream(values)
                .map(v -> new IndexPreviewService.PreviewMessage("k", v, null)).toList();
        return new IndexPreviewService.PreviewRequest(null, null, messages, null, null, null, null, null, null, null, rules);
    }

    @Test
    void draftTaggingRulesLabelEachMessage_andCountWinsPerPosition() throws Exception {
        IndexPreviewService.PreviewResponse r = service.preview("feed", request(List.of(
                new IndexPreviewService.PreviewTaggingRule(null, null, "firstKey", "value", null),
                new IndexPreviewService.PreviewTaggingRule(null, "fallback", "literal", "key", null)),
                "{\"marketSet\":{}}", "{\"resultSet\":{}}", "[1]"));
        assertThat(r.messages()).extracting(IndexPreviewService.MessageResult::messageType)
                .containsExactly("marketSet", "resultSet", "fallback");
        assertThat(r.typeHits()).containsExactly(new IndexPreviewService.TypeHits(0, 2), new IndexPreviewService.TypeHits(1, 1));
        assertThat(r.messages()).extracting(IndexPreviewService.MessageResult::messageTypeOrdinal).containsExactly(0, 0, 1);
    }

    @Test
    void omittedRulesAreTheStoredOnes() throws Exception {
        IndexPreviewService.PreviewResponse r = service.preview("feed", request(null, "{}"));
        assertThat(r.messages().getFirst().messageType()).isEqualTo("stored");
    }

    @Test
    void skippedFieldsSayWhy() throws Exception {
        IndexPreviewService.PreviewResponse r = service.preview("feed", request(null, "{\"status\":{\"o\":1}}"));
        assertThat(r.messages().getFirst().fieldIssues()).containsEntry("status", "non_scalar");
    }

    @Test
    void invalidRulesNameTheirPosition() {
        assertThatThrownBy(() -> service.preview("feed", request(List.of(
                new IndexPreviewService.PreviewTaggingRule(null, "a", "literal", "value", "$.a"),
                new IndexPreviewService.PreviewTaggingRule(null, "b", "literal", "value", null)), "{}")))
                .isInstanceOfSatisfying(ValidationException.class,
                        e -> assertThat(e.errors().getFirst().get("field")).isEqualTo("messageTypes[1].idExpression"));
        assertThatThrownBy(() -> service.preview("feed", request(List.of(
                new IndexPreviewService.PreviewTaggingRule(null, null, "sometimes", "value", "$.a")), "{}")))
                .isInstanceOfSatisfying(ValidationException.class,
                        e -> assertThat(e.errors().getFirst().get("field")).isEqualTo("messageTypes[0].labelFrom"));
        assertThatThrownBy(() -> service.preview("feed", request(List.of(
                new IndexPreviewService.PreviewTaggingRule(null, "a", "literal", null, "$.a")), "{}")))
                .isInstanceOfSatisfying(ValidationException.class,
                        e -> assertThat(e.errors().getFirst().get("field")).isEqualTo("messageTypes[0].idSource"));
        assertThatThrownBy(() -> service.preview("feed", request(List.of(
                new IndexPreviewService.PreviewTaggingRule(null, null, "firstKey", "value", null),
                new IndexPreviewService.PreviewTaggingRule(null, null, "firstKey", "value", null)), "{}")))
                .isInstanceOfSatisfying(ValidationException.class,
                        e -> assertThat(e.errors().getFirst().get("field")).isEqualTo("messageTypes[1]"));
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest=IndexPreviewTaggingTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: compilation FAILS (`PreviewTaggingRule`, the 11-argument `PreviewRequest`, `messageType()` missing).

- [ ] **Step 3: Implement**

In `IndexPreviewService.java`:

1. Add imports `com.joxette.management.LabelFrom`, `com.joxette.management.TopicMatcherConfig`, `com.joxette.replay.TaggingLabels`, `com.joxette.index.FieldIssue` (same package: none needed).
2. Add the records and replace `PreviewRequest`, `MessageResult`, `PreviewResponse` and `Evaluated`:

```java
    /** A candidate tagging rule (spec 9.1); {@code id} (optional) is an existing rule's id. */
    @Schema(name = "IndexPreviewTaggingRule")
    public record PreviewTaggingRule(Integer id, String messageType, String labelFrom, String idSource, String idExpression) {}
    @Schema(name = "IndexPreviewTypeHits")
    public record TypeHits(int ordinal, long hits) {}

    @Schema(name = "IndexPreviewRequest")
    public record PreviewRequest(List<TopicIndexController.FieldRequest> fields, Map<String, List<PreviewMatcher>> entities,
                                 List<PreviewMessage> messages, Instant from, Instant to, Integer sample, String spread,
                                 String sampleId, Boolean compare, SuggestRequest suggest, List<PreviewTaggingRule> messageTypes) {
        public PreviewRequest(List<TopicIndexController.FieldRequest> fields, Map<String, List<PreviewMatcher>> entities,
                              List<PreviewMessage> messages, Instant from, Instant to, Integer sample) {
            this(fields, entities, messages, from, to, sample, null, null, null, null, null);
        }

        public PreviewRequest(List<TopicIndexController.FieldRequest> fields, Map<String, List<PreviewMatcher>> entities,
                              List<PreviewMessage> messages, Instant from, Instant to, Integer sample, String spread,
                              String sampleId, Boolean compare, SuggestRequest suggest) {
            this(fields, entities, messages, from, to, sample, spread, sampleId, compare, suggest, null);
        }
    }

    @Schema(name = "IndexPreviewMessageResult")
    public record MessageResult(int partition, long offset, Instant timestamp, Map<String, String> entities,
                                Map<String, Long> matched, Map<String, Object> fields, List<String> skipped,
                                List<ConflictView> conflicts, boolean indexFailed, Map<String, Integer> winners,
                                StoredView stored, String storedIn, String messageType, Integer messageTypeOrdinal,
                                Map<String, String> fieldIssues) {}

    @Schema(name = "IndexPreviewResponse")
    public record PreviewResponse(String stamp, List<MessageResult> messages, List<MatcherHits> matcherHits,
                                  Map<String, Long> fieldSkips, boolean truncated, String truncatedReason,
                                  boolean indexEnabled, boolean currentPlanUsable, String conflictCheck,
                                  List<Warning> warnings, Long windowTotal, String sampleId, String sampledFrom,
                                  Instant sampledAt, CompareView compare, List<Suggestion> suggestions,
                                  boolean suggestionsTruncated, List<TypeHits> typeHits) {}

    record Evaluated(List<MessageResult> messages, List<MatcherHits> matcherHits, Map<String, Long> fieldSkips,
                     boolean timedOut, List<ParsedValue> parsed, long remainingMillis, List<TypeHits> typeHits) {}
```

3. Keep the extractor: add `private final EntityIdExtractor extractor;` and `this.extractor = extractor;` in the 9-arg constructor.
4. In `response(...)`, append `ev.typeHits()` as the last `PreviewResponse` argument.
5. Replace both `evaluate` methods:

```java
    /** Supplied messages (no stored view), no tagging rules. */
    Evaluated evaluate(TopicIndexPlan candidate, List<KafkaMessage> messages) {
        return evaluate(candidate, messages.stream().map(m -> new PreviewSampler.SampledMessage(m, null, null, false)).toList(),
                List.of(), new CancelToken());
    }

    /** Evaluates in order until done, the budget runs out (checked before each message) or {@code token} is cancelled. */
    Evaluated evaluate(TopicIndexPlan candidate, List<PreviewSampler.SampledMessage> messages, List<TopicMatcherConfig> tagging,
                       CancelToken token) {
        long start = clock.millis();
        long budgetMs = budget.toMillis();
        boolean timedOut = false;
        List<MessageResult> results = new ArrayList<>(messages.size());
        List<ParsedValue> parsedValues = new ArrayList<>(messages.size());
        Map<String, TreeMap<Integer, Long>> hits = new TreeMap<>();
        TreeMap<Integer, Long> typeHits = new TreeMap<>();
        Map<String, Long> skips = new TreeMap<>();
        for (PreviewSampler.SampledMessage s : messages) {
            if (token.isCancelled()) throw superseded();
            if (clock.millis() - start >= budgetMs) {
                timedOut = true;
                break;
            }
            KafkaMessage m = s.message();
            ParsedValue parsed = new ParsedValue(m.value());
            // ALL with a cadence of 1: every later matcher runs, so every conflict in the sample is reported
            MessageIndexer.Evaluation ev = indexer.evaluate(m, parsed, candidate,
                    JoxetteProperties.Index.ConflictCheck.ALL, 1, true, null);
            Map<String, String> entities = new TreeMap<>();
            Map<String, Long> matched = new TreeMap<>();
            Map<String, Integer> winners = new TreeMap<>();
            ev.winners().forEach((type, w) -> {
                hits.computeIfAbsent(type, t -> new TreeMap<>()).merge(w.ordinal(), 1L, Long::sum);
                entities.put(type, w.id());
                winners.put(type, w.ordinal());
                if (w.matcher().id() != null) matched.put(type, w.matcher().id().longValue());
            });
            TaggingLabels.Result label = TaggingLabels.label(extractor, m, parsed, tagging, false);
            if (label != null) typeHits.merge(label.ordinal(), 1L, Long::sum);
            IndexedMetadata md = ev.metadata();
            Map<String, Object> fields = md == null ? Map.of() : md.jsonFields();
            List<String> skipped = md == null ? List.of() : md.skipped();
            Map<String, String> issues = new TreeMap<>();
            if (md != null) md.issues().forEach((f, issue) -> issues.put(f, issue.tag()));
            skipped.forEach(f -> skips.merge(f, 1L, Long::sum));
            StoredView stored = s.recorded() ? new StoredView(s.storedMessageType(), null) : null;
            results.add(new MessageResult(m.partition(), m.offset(), Instant.ofEpochMilli(m.timestampMs()), entities,
                    matched, fields, skipped, ev.conflicts().stream()
                    .map(c -> new ConflictView(c.entityType(), c.winnerOrdinal(), c.winnerId(), c.ordinal(), c.id()))
                    .toList(), ev.indexFailed(), winners, stored, s.storedIn(), label == null ? null : label.label(),
                    label == null ? null : label.ordinal(), issues));
            parsedValues.add(parsed);
        }
        List<MatcherHits> matcherHits = new ArrayList<>();
        hits.forEach((type, byOrdinal) -> byOrdinal.forEach((ordinal, n) -> matcherHits.add(new MatcherHits(type, ordinal, n))));
        List<TypeHits> typeHitList = new ArrayList<>();
        typeHits.forEach((ordinal, n) -> typeHitList.add(new TypeHits(ordinal, n)));
        return new Evaluated(results, matcherHits, skips, timedOut, parsedValues, budgetMs - (clock.millis() - start), typeHitList);
    }
```

6. In `compare(...)`, the rebuilt result and the returned `Evaluated` carry the new members:

```java
            withStored.add(new MessageResult(mr.partition(), mr.offset(), mr.timestamp(), mr.entities(), mr.matched(),
                    mr.fields(), mr.skipped(), mr.conflicts(), mr.indexFailed(), mr.winners(),
                    new StoredView(messageType, stored), mr.storedIn(), mr.messageType(), mr.messageTypeOrdinal(), mr.fieldIssues()));
```
and
```java
        return new Compared(new CompareView(status, perType), new Evaluated(withStored, ev.matcherHits(), ev.fieldSkips(),
                ev.timedOut(), ev.parsed(), ev.remainingMillis(), ev.typeHits()));
```

7. In `preview(topic, req, session)`, directly after `List<Warning> warnings = warnings(topic, tc, candidate);` add `List<TopicMatcherConfig> tagging = taggingCandidate(topic, req);` and change the evaluation call to `evaluate(candidate, sample.messages(), tagging, evaluation)`.
8. Add:

```java
    /** The draft tagging rules (spec 9.2), validated like the write with indexed error fields; omitted: the stored ones. */
    private List<TopicMatcherConfig> taggingCandidate(String topic, PreviewRequest req) throws SQLException {
        if (req.messageTypes() == null) return config.listTopicMatchers(topic);
        if (req.messageTypes().contains(null)) throw ValidationException.field("messageTypes", "must not contain null entries");
        if (req.messageTypes().size() > ConfigRepository.MAX_TAGGING_RULES) {
            throw ValidationException.field("messageTypes", "at most " + ConfigRepository.MAX_TAGGING_RULES + " tagging rules per topic");
        }
        Set<Integer> own = new HashSet<>();
        for (TopicMatcherConfig r : config.listTopicMatchers(topic)) own.add(r.id());
        List<TopicMatcherConfig> rules = new ArrayList<>();
        for (int i = 0; i < req.messageTypes().size(); i++) {
            PreviewTaggingRule p = req.messageTypes().get(i);
            String at = "messageTypes[" + i + "].";
            TopicMatcherConfig r;
            try {
                r = ConfigRepository.normalizeTaggingRule(new TopicMatcherConfig(topic, p.id(), i, p.messageType(),
                        LabelFrom.fromWire(p.labelFrom()), strictSource(p.idSource()), p.idExpression()));
                ConfigRepository.validateTaggingRule(r);
            } catch (ValidationException e) {
                throw ValidationException.at(at + e.errors().getFirst().get("field"), e);
            }
            if (p.id() != null && !own.contains(p.id())) {
                throw ValidationException.field(at + "id", "rule id " + p.id() + " does not belong to topic " + topic);
            }
            rules.add(r);
        }
        int duplicate = ConfigRepository.taggingDuplicateOf(rules);
        if (duplicate >= 0) {
            try {
                ConfigRepository.validateTaggingRules(rules);
            } catch (ValidationException e) {
                // key and firstKey rules have no expression: the duplicate is the whole entry
                boolean expression = rules.get(duplicate).idExpression() != null && rules.get(duplicate).idSource() != IdSource.KEY
                        && rules.get(duplicate).labelFrom() != LabelFrom.FIRST_KEY;
                throw ValidationException.at("messageTypes[" + duplicate + "]" + (expression ? ".idExpression" : ""), e);
            }
        }
        return rules;
    }

    /** As the save does: a missing source is a 400, never a default (the entity-matcher preview keeps its value default). */
    private static IdSource strictSource(String raw) {
        if (raw == null) throw ValidationException.field("idSource", "is required (key, value or header)");
        return source(raw);
    }
```

Append to `docs/metadata-index.md` under "## Matcher editor (P2)":

```markdown
### Preview of tagging rules and field issues

`messageTypes: [{id?, messageType?, labelFrom, idSource, idExpression?}]` in the preview request is the draft tagging
list (omitted: the stored rules). Per message the response adds `messageType` (the draft's label), `messageTypeOrdinal` (the deciding rule) and `fieldIssues`
(`{<field>: coerced | invalid | non_scalar | too_long | duplicate_key}` for every skipped field); totals add `typeHits`
(`[{ordinal, hits}]`). Errors name `messageTypes[<i>].<field>`.
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest='IndexPreviewTaggingTest,IndexPreviewServiceTest,IndexPreviewCompareTest,IndexPreviewSampleIdTest,IndexedErrorFieldsTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS.

- [ ] **Step 5: Regenerate the OpenAPI document and commit**

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service verify -Dit.test=SpringDocIT -Dtest=NoSuchTest -Dsurefire.failIfNoSpecifiedTests=false -Dfailsafe.failIfNoSpecifiedTests=false && git diff --stat docs/openapi.json`
Expected: BUILD SUCCESS.

```bash
git add joxette-service/src/main/java/com/joxette/index/IndexPreviewService.java \
  joxette-service/src/test/java/com/joxette/index/IndexPreviewTaggingTest.java docs/metadata-index.md docs/openapi.json
git commit -m "Index preview: draft tagging rules, typeHits and per-field skip reasons

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task P2-5: Discriminator suggestions (`suggest: {kind: "messageType"}`)

**Files:**
- Modify: `joxette-service/src/main/java/com/joxette/index/PreviewSuggester.java`
- Modify: `joxette-service/src/main/java/com/joxette/index/IndexPreviewService.java`
- Modify: `docs/metadata-index.md`
- Test: `joxette-service/src/test/java/com/joxette/index/PreviewDiscriminatorTest.java`

**Interfaces:**
- Consumes: `PreviewSuggester.candidates`, `Item`, `Key`, `Value` (P1-11); `TaggingLabels.LABEL` (P2-2).
- Produces:
  - `IndexPreviewService.Suggestion` gains `String labelFrom, Double purity, Double entropy` as its last components (id suggestions pass nulls).
  - `record PreviewSuggester.DKey(String source, String expression, String labelFrom)`; `static List<IndexPreviewService.Suggestion> discriminators(List<Item> items, Set<DKey> exclude)`; `MAX_DISCRIMINATORS = 5`.
  - Request `suggest: {kind: "messageType"}` → `suggestions[]` with `labelFrom` (`value` | `firstKey`), `purity` or `entropy`, group `(all)`.

- [ ] **Step 1: Write the failing test**

```java
package com.joxette.index;

import com.joxette.replay.KafkaMessage;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class PreviewDiscriminatorTest {

    static PreviewSuggester.Item item(String value, String storedType) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        return new PreviewSuggester.Item(new KafkaMessage("feed", 0, 0, 0, null, bytes, List.of()), new ParsedValue(bytes),
                storedType, null, null);
    }

    static List<String> exprs(List<IndexPreviewService.Suggestion> s) {
        return s.stream().map(x -> x.labelFrom().equals("firstKey") ? "firstKey" : x.expression()).toList();
    }

    @Test
    void withStoredTypesPurityDecides() {
        List<PreviewSuggester.Item> items = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            boolean a = i % 2 == 0;
            items.add(item("{\"kind\":\"" + (a ? "A" : "B") + "\",\"noise\":\"" + (i % 4 < 2 ? "x" : "y") + "\"}", a ? "TypeA" : "TypeB"));
        }
        List<IndexPreviewService.Suggestion> s = PreviewSuggester.discriminators(items, Set.of());
        assertThat(exprs(s)).contains("$.kind").doesNotContain("$.noise");
        IndexPreviewService.Suggestion kind = s.stream().filter(x -> "$.kind".equals(x.expression())).findFirst().orElseThrow();
        assertThat(kind.purity()).isEqualTo(1.0);
        assertThat(kind.labelFrom()).isEqualTo("value");
        assertThat(kind.distinct()).isEqualTo(2);
    }

    @Test
    void withoutStoredTypesEntropyKeepsBalancedFieldsOnly() {
        List<PreviewSuggester.Item> items = new ArrayList<>();
        for (int i = 0; i < 30; i++) {
            items.add(item("{\"kind\":\"k" + (i % 3) + "\",\"mostly\":\"" + (i == 0 ? "y" : "x") + "\"}", PreviewSuggester.NO_TYPE));
        }
        List<IndexPreviewService.Suggestion> s = PreviewSuggester.discriminators(items, Set.of());
        assertThat(exprs(s)).contains("$.kind").doesNotContain("$.mostly");
        assertThat(s.stream().filter(x -> "$.kind".equals(x.expression())).findFirst().orElseThrow().entropy()).isEqualTo(1.0);
    }

    @Test
    void moreThan50ValuesOrLabelsThatAreNotPlainAreDropped() {
        List<PreviewSuggester.Item> items = new ArrayList<>();
        for (int i = 0; i < 60; i++) items.add(item("{\"uid\":\"u" + i + "\",\"spaced\":\"a " + (i % 2) + "\"}", PreviewSuggester.NO_TYPE));
        assertThat(exprs(PreviewSuggester.discriminators(items, Set.of()))).doesNotContain("$.uid", "$.spaced");
    }

    @Test
    void singleKeyObjectsWithDifferentKeysSuggestFirstKeyFirst() {
        List<PreviewSuggester.Item> items = new ArrayList<>();
        String[] keys = {"marketSet", "resultSet", "fixture"};
        for (int i = 0; i < 30; i++) items.add(item("{\"" + keys[i % 3] + "\":{\"id\":" + i + "}}", PreviewSuggester.NO_TYPE));
        List<IndexPreviewService.Suggestion> s = PreviewSuggester.discriminators(items, Set.of());
        assertThat(s.getFirst().labelFrom()).isEqualTo("firstKey");
        assertThat(s.getFirst().expression()).isNull();
    }

    @Test
    void existingRulesAreNotSuggestedAgain_andAtMostFive() {
        List<PreviewSuggester.Item> items = new ArrayList<>();
        for (int i = 0; i < 30; i++) {
            items.add(item("{\"a\":\"a" + (i % 3) + "\",\"b\":\"b" + (i % 3) + "\",\"c\":\"c" + (i % 3) + "\",\"d\":\"d" + (i % 3)
                    + "\",\"e\":\"e" + (i % 3) + "\",\"f\":\"f" + (i % 3) + "\"}", PreviewSuggester.NO_TYPE));
        }
        List<IndexPreviewService.Suggestion> s = PreviewSuggester.discriminators(items,
                Set.of(new PreviewSuggester.DKey("value", "$.a", "value")));
        assertThat(s).hasSize(5);
        assertThat(exprs(s)).doesNotContain("$.a");
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest=PreviewDiscriminatorTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: compilation FAILS (`discriminators`, `DKey` missing).

- [ ] **Step 3: Implement**

In `IndexPreviewService.java`, replace `Suggestion` with:

```java
    @Schema(name = "IndexPreviewSuggestion")
    public record Suggestion(String source, String expression, String group, int groupSize, int present, int distinct,
                             Agreement agreesWith, boolean nameHint, String labelFrom, Double purity, Double entropy) {}
```

and in `preview(topic, req, session)`, after the `suggest.type()` block, add:

```java
        if (req.suggest() != null && "messageType".equals(req.suggest().kind())) {
            if (ev.remainingMillis() < 1000) {
                suggestionsTruncated = true;
            } else {
                List<PreviewSuggester.Item> items = new ArrayList<>(ev.messages().size());
                for (int i = 0; i < ev.messages().size(); i++) {
                    PreviewSampler.SampledMessage s = sample.messages().get(i);
                    items.add(new PreviewSuggester.Item(s.message(), ev.parsed().get(i),
                            s.storedMessageType() == null ? PreviewSuggester.NO_TYPE : s.storedMessageType(), null, null));
                }
                suggestions = PreviewSuggester.discriminators(items, discriminatorKeys(tagging));
            }
        }
```

plus

```java
    private static Set<PreviewSuggester.DKey> discriminatorKeys(List<TopicMatcherConfig> tagging) {
        Set<PreviewSuggester.DKey> keys = new HashSet<>();
        for (TopicMatcherConfig r : tagging) {
            if (r.labelFrom() == LabelFrom.FIRST_KEY) keys.add(new PreviewSuggester.DKey("value", null, "firstKey"));
            if (r.labelFrom() == LabelFrom.VALUE) {
                keys.add(new PreviewSuggester.DKey(r.idSource().getValue(),
                        r.idSource() == IdSource.KEY || r.idExpression() == null ? null : r.idExpression().trim(), "value"));
            }
        }
        return keys;
    }
```

In `PreviewSuggester.java`:
1. Change the suggestion constructor call in `ids(...)` to pass three trailing nulls:

```java
                ranked.add(new Ranked(new IndexPreviewService.Suggestion(key.source(), key.expression(), group.getKey(), size,
                        s.present, s.distinct.size(), agreement, nameHint(key, type), null, null, null), share));
```

2. Add (with imports `com.joxette.replay.TaggingLabels` and `java.util.Collections`):

```java
    static final int MAX_DISCRIMINATORS = 5;
    static final double PURITY = 0.95;
    static final double ENTROPY = 0.5;

    /** A discriminator candidate: a value path (labelFrom value) or the first object key (labelFrom firstKey). */
    record DKey(String source, String expression, String labelFrom) {}

    private static final class DStats {
        int present;
        boolean labelLike = true;
        final Map<String, Integer> counts = new HashMap<>();
        final Map<String, Map<String, Integer>> types = new HashMap<>();
    }

    private record DRanked(IndexPreviewService.Suggestion suggestion, double score) {}

    /**
     * Spec 6.2 discriminators for tagging rules: candidates present in ≥ 90 % of all messages with 2–50 distinct label-like
     * values. With ≥ 2 stored types: purity (messages whose value maps, by majority, to their own stored type) ≥ 0.95,
     * ranked by purity then presence; otherwise normalised entropy ≥ 0.5, ranked by fewest distinct values then entropy.
     * A firstKey candidate goes first when most messages are single-key objects. At most 5.
     */
    static List<IndexPreviewService.Suggestion> discriminators(List<Item> items, Set<DKey> exclude) {
        int n = items.size();
        if (n == 0) return List.of();
        Map<DKey, DStats> stats = new LinkedHashMap<>();
        Set<String> storedTypes = new HashSet<>();
        int singleKeyObjects = 0;
        for (Item it : items) {
            String type = it.group() == null ? NO_TYPE : it.group();
            if (!type.equals(NO_TYPE)) storedTypes.add(type);
            Map<DKey, String> found = new LinkedHashMap<>();
            for (Map.Entry<Key, Value> e : candidates(it.message(), it.parsed()).entrySet()) {
                found.put(new DKey(e.getKey().source(), e.getKey().expression(), "value"), e.getValue().text());
            }
            JsonNode tree = it.parsed().tree();
            if (tree != null && tree.isObject() && !tree.isEmpty()) {
                found.put(new DKey("value", null, "firstKey"), tree.properties().iterator().next().getKey());
                if (tree.size() == 1) singleKeyObjects++;
            }
            for (Map.Entry<DKey, String> e : found.entrySet()) {
                DStats s = stats.computeIfAbsent(e.getKey(), k -> new DStats());
                String v = e.getValue();
                s.present++;
                s.labelLike &= TaggingLabels.LABEL.matcher(v).matches();
                s.counts.merge(v, 1, Integer::sum);
                s.types.computeIfAbsent(v, k -> new HashMap<>()).merge(type, 1, Integer::sum);
            }
        }
        boolean typed = storedTypes.size() >= 2;
        List<DRanked> kept = new ArrayList<>();
        for (Map.Entry<DKey, DStats> e : stats.entrySet()) {
            DKey key = e.getKey();
            DStats s = e.getValue();
            int distinct = s.counts.size();
            if (exclude.contains(key) || s.present * 10L < n * 9L || !s.labelLike || distinct < 2 || distinct > 50) continue;
            Double purity = null;
            Double entropy = null;
            double score;
            if (typed) {
                int majority = 0;
                for (Map<String, Integer> byType : s.types.values()) majority += Collections.max(byType.values());
                purity = (double) majority / s.present;
                if (purity < PURITY) continue;
                score = purity * 1_000_000 + s.present * 100 - distinct;
            } else {
                double h = 0;
                for (int c : s.counts.values()) {
                    double p = (double) c / s.present;
                    h -= p * Math.log(p) / Math.log(2);
                }
                entropy = Math.round(h / (Math.log(distinct) / Math.log(2)) * 1e9) / 1e9;
                if (entropy < ENTROPY) continue;
                score = -distinct * 1_000_000.0 + entropy;
            }
            boolean firstKey = key.labelFrom().equals("firstKey");
            kept.add(new DRanked(new IndexPreviewService.Suggestion(key.source(), firstKey ? null : key.expression(), "(all)", n,
                    s.present, distinct, null, false, key.labelFrom(), purity, entropy), score));
        }
        kept.sort(Comparator.comparingDouble((DRanked r) -> -r.score()));
        if (singleKeyObjects * 2 >= n) {
            for (int i = 0; i < kept.size(); i++) {
                if ("firstKey".equals(kept.get(i).suggestion().labelFrom())) {
                    kept.addFirst(kept.remove(i));
                    break;
                }
            }
        }
        return kept.stream().limit(MAX_DISCRIMINATORS).map(DRanked::suggestion).toList();
    }
```

Append to `docs/metadata-index.md` under "## Matcher editor (P2)":

```markdown
### Discriminator suggestions

`suggest: {kind: "messageType"}` suggests tagging rules: candidates (value paths, header keys, the key, and the first
object key) present in ≥ 90 % of the sample with 2–50 distinct values that are valid labels. With at least two stored
message types a candidate needs a purity ≥ 0.95 (messages whose value maps, by majority, to their own stored type) and is
ranked by purity; otherwise a normalised entropy ≥ 0.5, ranked by fewest distinct values. When most messages are
single-key objects, the `firstKey` rule comes first. At most 5; each has `labelFrom`, and `purity` or `entropy`.
Messages without a stored type count as one more type, "(no type)", in the purity (and toward the "at least two stored
types" test only when real types exist besides it).
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest='PreviewDiscriminatorTest,PreviewSuggesterTest,IndexPreviewTaggingTest,IndexPreviewServiceTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS.

- [ ] **Step 5: Run the backend unit suite, regenerate OpenAPI and commit**

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -DskipITs`
Expected: BUILD SUCCESS.

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service verify -Dit.test=SpringDocIT -Dtest=NoSuchTest -Dsurefire.failIfNoSpecifiedTests=false -Dfailsafe.failIfNoSpecifiedTests=false && git diff --stat docs/openapi.json`
Expected: BUILD SUCCESS.

```bash
git add joxette-service/src/main/java/com/joxette/index/PreviewSuggester.java \
  joxette-service/src/main/java/com/joxette/index/IndexPreviewService.java \
  joxette-service/src/test/java/com/joxette/index/PreviewDiscriminatorTest.java docs/metadata-index.md docs/openapi.json
git commit -m "Index preview: discriminator suggestions for tagging rules (purity, entropy, firstKey)

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task P2-6: UI rule kinds for tagging rules and indexed fields

**Files:**
- Modify: `ui/src/api/ruleEditor.ts`
- Modify: `ui/src/lib/ruleKinds.ts`
- Modify: `ui/src/lib/ruleDraft.ts`
- Test: `ui/src/lib/ruleKindsP2.test.ts`

**Interfaces:**
- Consumes: `send`, `VersionedList`, `IndexedFieldConfig`, `PreviewFieldEntry` (P1-15); `validateOrdered`, `HEADER_NAME`, `RuleKind` (P1-16); `JSON_PATH`, `pathSteps`, `FIELD_PATH_MAX_STEPS` (P1-17); backend P2-3.
- Produces:
  - `ruleEditor.ts`: `TaggingRule`, `TaggingRuleEntry`; `ruleEditorApi.getTaggingRules(topic): Promise<VersionedList<TaggingRule>>`, `.putTaggingRules(topic, entries, ifMatch)`.
  - `ruleKinds.ts`: `TAGGING_LABEL`, `FIELD_NAME`, `taggingKind(): RuleKind`, `indexedFieldKind(maxFields: number): RuleKind`.
  - `ruleDraft.ts`: `lockedFieldTypes(d: Draft): Set<string>` (keys of stored fields still under their stored name), `renamedFields(d: Draft): DraftRule[]`.

- [ ] **Step 1: Write the failing test**

```ts
import { describe, expect, it } from 'vitest'
import { indexedFieldKind, issuesFor, taggingKind } from './ruleKinds'
import { draftReducer, lockedFieldTypes, newDraft, renamedFields, type DraftRule } from './ruleDraft'

const tagging = taggingKind()
const fields = indexedFieldKind(16)
const t = (key: string, labelFrom: DraftRule['labelFrom'], name: string | null, source: DraftRule['source'], expression: string | null): DraftRule =>
  ({ key, name, labelFrom, source, expression, origin: 'added' })
const f = (key: string, name: string, source: DraftRule['source'], expression: string | null, type: DraftRule['type'] = 'string'): DraftRule =>
  ({ key, name, source, expression, type, origin: 'stored' })

describe('taggingKind', () => {
  it('maps stored rules and sends entries', () => {
    const rules = tagging.fromStored([{ topic: 'feed', id: 3, ordinal: 0, messageType: null, labelFrom: 'firstKey', idSource: 'value', idExpression: null }])
    expect(rules).toEqual([{ key: 'id:3', id: 3, name: null, labelFrom: 'firstKey', source: 'value', expression: null, origin: 'stored' }])
    expect(tagging.toEntries([...rules, t('n', 'literal', ' order ', 'value', '$.orderId')])).toEqual([
      { id: 3, labelFrom: 'firstKey', idSource: 'value', idExpression: null },
      { messageType: 'order', labelFrom: 'literal', idSource: 'value', idExpression: '$.orderId' },
    ])
  })

  it('labels rules by their label source', () => {
    expect(tagging.label(t('a', 'literal', 'order', 'value', '$.a'), 0)).toBe('order')
    expect(tagging.label(t('a', 'value', null, 'header', '__TypeId__'), 1)).toBe('label from value')
    expect(tagging.label(t('a', 'firstKey', null, 'value', null), 2)).toBe('first object key')
  })

  it('builds the preview candidate', () => {
    expect(tagging.candidate([t('a', 'value', null, 'header', '__TypeId__')])).toEqual({
      messageTypes: [{ messageType: null, labelFrom: 'value', idSource: 'header', idExpression: '__TypeId__' }],
    })
  })

  it.each([
    ['a literal rule needs a label', [t('a', 'literal', ' ', 'value', '$.a')], 'a', 'name'],
    ['firstKey reads the value', [t('a', 'firstKey', null, 'header', null)], 'a', 'source'],
    ['same source, expression and label source is a duplicate', [t('a', 'literal', 'x', 'value', '$.a'), t('b', 'literal', 'y', 'value', '$.a')], 'b', 'expression'],
  ] as const)('%s', (_n, rules, key, field) => {
    expect(issuesFor(tagging.validate([...rules]), key).some(i => i.field === field && i.severity === 'error')).toBe(true)
  })

  it('the same expression with another label source is fine', () => {
    expect(tagging.validate([t('a', 'literal', 'x', 'value', '$.a'), t('b', 'value', null, 'value', '$.a')])).toEqual([])
  })
})

describe('indexedFieldKind', () => {
  it('maps stored fields keyed by name and sends entries', () => {
    const rules = fields.fromStored([{ name: 'status', source: 'value', expression: '$.status', type: 'string' }])
    expect(rules[0]).toMatchObject({ key: 'name:status', name: 'status', type: 'string', origin: 'stored' })
    expect(fields.toEntries(rules)).toEqual([{ name: 'status', source: 'value', expression: '$.status', type: 'string' }])
  })

  it.each([
    ['a name is required', [f('a', '', 'value', '$.a')], 'a', 'name'],
    ['the name pattern', [f('a', 'Status', 'value', '$.a')], 'a', 'name'],
    ['names are unique case-insensitively', [f('a', 'status', 'value', '$.a'), f('b', 'staTus', 'value', '$.b')], 'b', 'name'],
    ['a path of at most 6 steps', [f('a', 'deep', 'value', '$.a.b.c.d.e.f.g')], 'a', 'expression'],
    ['no filters or wildcards', [f('a', 'x', 'value', '$..a')], 'a', 'expression'],
    ['header keys', [f('a', 'h', 'header', 'bad key')], 'a', 'expression'],
  ] as const)('%s', (_n, rules, key, field) => {
    expect(issuesFor(fields.validate([...rules]), key).some(i => i.field === field && i.severity === 'error')).toBe(true)
  })

  it('the same value under two names is only a warning', () => {
    const issues = fields.validate([f('a', 'one', 'value', '$.a'), f('b', 'two', 'value', '$.a')])
    expect(issues).toEqual([{ key: 'b', field: 'expression', message: 'same value as #1 under another name', severity: 'warning' }])
  })

  it('stored fields keep their type locked until renamed', () => {
    const d0 = newDraft('v', [f('name:status', 'status', 'value', '$.status'), f('name:code', 'code', 'value', '$.code', 'long')])
    expect([...lockedFieldTypes(d0)]).toEqual(['name:status', 'name:code'])
    const renamed = draftReducer(d0, { type: 'edit', key: 'name:code', patch: { name: 'codeV2' } })
    expect([...lockedFieldTypes(renamed)]).toEqual(['name:status'])
    expect(renamedFields(renamed).map(r => r.name)).toEqual(['codeV2'])
  })
})
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cd ui && pnpm vitest run src/lib/ruleKindsP2.test.ts`
Expected: FAIL (`taggingKind` missing).

- [ ] **Step 3: Implement**

`ui/src/api/ruleEditor.ts` — add the types and two methods to `ruleEditorApi`:

```ts
export interface TaggingRule {
  topic: string
  id?: number
  ordinal?: number
  messageType: string | null
  labelFrom: 'literal' | 'value' | 'firstKey'
  idSource: string
  idExpression: string | null
}

/** One entry of `PUT /topics/{topic}/matchers`. */
export interface TaggingRuleEntry { id?: number; messageType?: string; labelFrom: string; idSource: string; idExpression: string | null }
```

```ts
  async getTaggingRules(topic: string): Promise<VersionedList<TaggingRule>> {
    const r = await send<TaggingRule[]>(`/topics/${enc(topic)}/matchers`)
    return { version: r.etag ?? '', items: r.data }
  },

  async putTaggingRules(topic: string, entries: TaggingRuleEntry[], ifMatch: string | null): Promise<VersionedList<TaggingRule>> {
    const r = await send<TaggingRule[]>(`/topics/${enc(topic)}/matchers`, { method: 'PUT', body: JSON.stringify(entries), ifMatch })
    return { version: r.etag ?? '', items: r.data }
  },
```

`ui/src/lib/ruleDraft.ts` — add:

```ts
/** Indexed fields: stored fields still under their stored name keep their type locked (spec 10). */
export function lockedFieldTypes(d: Draft): Set<string> {
  const out = new Set<string>()
  for (const r of d.rules) {
    const b = d.base.find(x => x.key === r.key)
    if (r.origin === 'stored' && b && norm(b.name) === norm(r.name)) out.add(r.key)
  }
  return out
}

/** Indexed fields renamed in the draft: a rename is delete + add (readers see a new field). */
export function renamedFields(d: Draft): DraftRule[] {
  return d.rules.filter(r => {
    const b = d.base.find(x => x.key === r.key)
    return r.origin === 'stored' && b != null && norm(b.name) !== norm(r.name)
  })
}
```

`ui/src/lib/ruleKinds.ts` — add (imports `IndexedFieldConfig`, `PreviewFieldEntry`, `TaggingRule`, `TaggingRuleEntry` from `../api/ruleEditor`; `FIELD_PATH_MAX_STEPS`, `JSON_PATH`, `pathSteps` from `./rulePaths`; `FieldType`, `LabelFrom` from `./ruleDraft`):

```ts
export const TAGGING_LABEL = /^[A-Za-z0-9._:/-]{1,128}$/
export const FIELD_NAME = /^[a-z][a-zA-Z0-9_]{0,62}$/

const taggingIdentity = (r: DraftRule) => {
  const from = r.labelFrom ?? 'literal'
  const expression = r.source === 'key' || from === 'firstKey' ? '' : trimmed(r.expression) ?? ''
  return `${r.source}\u0000${expression}\u0000${from}`
}

/** Message tagging rules of one topic (spec 9). */
export function taggingKind(): RuleKind {
  return {
    id: 'tagging',
    noun: 'rule',
    nounPlural: 'rules',
    cap: 32,
    candidate: rules => ({
      messageTypes: rules.map(r => {
        const from = r.labelFrom ?? 'literal'
        return {
          ...(r.id != null ? { id: r.id } : {}),
          messageType: from === 'literal' ? trimmed(r.name) : null,
          labelFrom: from,
          idSource: r.source,
          idExpression: from === 'firstKey' ? null : r.source === 'key' ? r.expression : trimmed(r.expression),
        }
      }),
    }),
    fromStored: stored => (stored as TaggingRule[]).map(r => ({
      key: `id:${r.id}`, id: r.id, name: r.messageType ?? null, labelFrom: r.labelFrom as LabelFrom,
      source: r.idSource as RuleSource, expression: r.idExpression ?? null, origin: 'stored' as const,
    })),
    toEntries: rules => rules.map((r): TaggingRuleEntry => {
      const from = r.labelFrom ?? 'literal'
      const name = from === 'literal' ? trimmed(r.name) : null
      return {
        ...(r.id != null ? { id: r.id } : {}),
        ...(name ? { messageType: name } : {}),
        labelFrom: from,
        idSource: r.source,
        idExpression: from === 'firstKey' ? null : r.source === 'key' ? r.expression : trimmed(r.expression),
      }
    }),
    label: (r, i) => {
      const from = r.labelFrom ?? 'literal'
      if (from === 'value') return 'label from value'
      if (from === 'firstKey') return 'first object key'
      return trimmed(r.name) ?? `#${i + 1}`
    },
    validate: rules => {
      const issues = validateOrdered(rules, 32, 'rule', taggingIdentity)
      for (const r of rules) {
        const from = r.labelFrom ?? 'literal'
        if (from === 'literal' && trimmed(r.name) == null) {
          issues.push({ key: r.key, field: 'name', message: 'a label is required', severity: 'error' })
        }
        if (from === 'firstKey' && r.source !== 'value') {
          issues.push({ key: r.key, field: 'source', message: 'first object key reads the value', severity: 'error' })
        }
      }
      return issues
    },
  }
}

/** Indexed fields of one topic (spec 10); identity is the name, order is display order only. */
export function indexedFieldKind(maxFields: number): RuleKind {
  return {
    id: 'fields',
    noun: 'field',
    nounPlural: 'fields',
    cap: maxFields,
    candidate: rules => ({
      fields: rules.map((r): PreviewFieldEntry => ({
        name: trimmed(r.name) ?? '', source: r.source, expression: r.source === 'key' ? null : trimmed(r.expression),
        type: r.type ?? 'string',
      })),
    }),
    fromStored: stored => (stored as IndexedFieldConfig[]).map(fld => ({
      key: `name:${fld.name}`, name: fld.name, source: fld.source as RuleSource, expression: fld.expression ?? null,
      type: fld.type as FieldType, origin: 'stored' as const,
    })),
    toEntries: rules => rules.map((r): PreviewFieldEntry => ({
      name: trimmed(r.name) ?? '', source: r.source, expression: r.source === 'key' ? null : trimmed(r.expression),
      type: r.type ?? 'string',
    })),
    label: (r, i) => trimmed(r.name) ?? `#${i + 1}`,
    validate: rules => {
      const issues: RuleIssue[] = []
      if (rules.length > maxFields) issues.push({ key: '', field: 'list', message: `at most ${maxFields} fields`, severity: 'error' })
      const names = new Map<string, number>()
      const values = new Map<string, number>()
      rules.forEach((r, i) => {
        const name = trimmed(r.name)
        if (name == null) issues.push({ key: r.key, field: 'name', message: 'a name is required', severity: 'error' })
        else if (!FIELD_NAME.test(name)) issues.push({ key: r.key, field: 'name', message: 'names match [a-z][a-zA-Z0-9_]{0,62}', severity: 'error' })
        else if (names.has(name.toLowerCase())) {
          issues.push({ key: r.key, field: 'name', message: `same name as #${names.get(name.toLowerCase())! + 1} (names compare case-insensitively)`, severity: 'error' })
        } else names.set(name.toLowerCase(), i)
        const expression = trimmed(r.expression)
        if (r.source === 'value' && (expression == null || !JSON_PATH.test(expression) || pathSteps(expression) > FIELD_PATH_MAX_STEPS)) {
          issues.push({ key: r.key, field: 'expression', message: `a $.a.b[0] path of at most ${FIELD_PATH_MAX_STEPS} steps`, severity: 'error' })
          return
        }
        if (r.source === 'header' && !HEADER_NAME.test(expression ?? '')) {
          issues.push({ key: r.key, field: 'expression', message: 'a header key matching [A-Za-z0-9._-]{1,128}', severity: 'error' })
          return
        }
        const v = `${r.source}\u0000${r.source === 'key' ? '' : expression}`
        if (values.has(v)) {
          issues.push({ key: r.key, field: 'expression', message: `same value as #${values.get(v)! + 1} under another name`, severity: 'warning' })
        } else values.set(v, i)
      })
      return issues
    },
  }
}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `cd ui && pnpm vitest run src/lib/ruleKindsP2.test.ts src/lib/ruleKinds.test.ts src/lib/ruleDraft.test.ts`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add ui/src/api/ruleEditor.ts ui/src/lib/ruleKinds.ts ui/src/lib/ruleDraft.ts ui/src/lib/ruleKindsP2.test.ts
git commit -m "UI: tagging-rule and indexed-field rule kinds

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task P2-7: Tagging rules editor and the topic's read-only tagging summary

**Files:**
- Create: `ui/src/components/rules/TaggingPreview.tsx`
- Create: `ui/src/components/rules/editorSources.tsx`
- Create: `ui/src/components/rules/TopicRuleSummaries.tsx`
- Create: `ui/src/routes/topics/$topic_.tagging.tsx`
- Modify: `ui/src/components/rules/RuleEditor.tsx` (`adaptPick`)
- Modify: `ui/src/routes/topics/$topic.tsx` (tagging table → summary; `AddMatcherModal` removed)
- Delete: `ui/src/routes/topics/-AddMatcherModal.a11y.test.tsx`
- Modify: `ui/src/routeTree.gen.ts` (regenerated)
- Test: `ui/src/components/rules/TaggingPreview.test.tsx`

**Interfaces:**
- Consumes: `RuleEditor`, `PreviewContext`, `StoredList`, `useEditorWindow` (P1-24a); `taggingKind`, `ruleEditorApi.getTaggingRules/putTaggingRules` (P2-6); `PreviewLanes`, `SelectedMessagePanel` (P1-22); backend P2-3..P2-5.
- Produces:
  - `TaggingPreview.tsx`: `TaggingView`, `taggingViews(resp)`, `taggingSummary(views, compared)`, `taggingStats(resp, draft)`, `taggingVerdict(view)`, `taggingLanes(topic, views)`, `taggingSaveSummary({ topic, resp, count })`, `TaggingPreview({ ctx, topic })`.
  - `TopicRuleSummaries.tsx`: `TaggingRulesSummary({ topic })`, `IndexedFieldsSummary({ topic })` (the latter completed in P2-8).
  - `RuleEditorProps.adaptPick?(rule: NewRule): NewRule`.
  - `editorSources.tsx`: `TopicRuleSources = { entityOnly: boolean; types: string[]; recordSource: StreamSource; fieldPaths: string[] }`, `useTopicRuleSources(topic)` (entity_only topics: record source `entityType=<first type>`, field paths merged from `getEntityFields` of every type the topic feeds — spec 6.3), `mergeFieldPaths(lists)`, `EntityOnlyNote({ sources })` (P2-8 uses both).
  - Route `/topics/$topic/tagging`.

- [ ] **Step 1: Write the failing test**

```tsx
import { describe, expect, it } from 'vitest'
import type { PreviewMessageResult, PreviewResponseBody } from '../../api/ruleEditor'
import { newDraft, type DraftRule } from '../../lib/ruleDraft'
import { taggingLanes, taggingSaveSummary, taggingStats, taggingSummary, taggingVerdict, taggingViews } from './TaggingPreview'
import { mergeFieldPaths } from './editorSources'

const msg = (offset: number, stored: string | null, draft: string | null, ordinal: number | null): PreviewMessageResult => ({
  partition: 0, offset, timestamp: '2026-12-07T10:00:00Z', entities: {}, matched: {}, fields: {}, skipped: [], conflicts: [],
  indexFailed: false, stored: { messageType: stored, entities: null }, messageType: draft, messageTypeOrdinal: ordinal,
})
const resp = (messages: PreviewMessageResult[]): PreviewResponseBody => ({
  stamp: null, messages, matcherHits: [], fieldSkips: {}, truncated: false, truncatedReason: null, indexEnabled: false,
  currentPlanUsable: true, conflictCheck: 'all', warnings: [], typeHits: [{ ordinal: 0, hits: 2 }],
})
const r = resp([msg(1, 'marketSet', 'marketSet', 0), msg(2, 'x', 'resultSet', 0), msg(3, null, null, null)])
const rule = (key: string, labelFrom: DraftRule['labelFrom']): DraftRule => ({ key, name: null, labelFrom, source: 'value', expression: null, origin: 'added' })

describe('TaggingPreview model', () => {
  it('summarises the draft types and what would change', () => {
    const views = taggingViews(r)
    expect(views.map(v => v.changed)).toEqual([false, true, false])
    expect(taggingSummary(views, true)).toBe('2 types found · 1 messages without a type · 1 would change type')
  })

  it('lists the labels each rule produced, or that it was never reached', () => {
    const { stats } = taggingStats(r, newDraft('v', [rule('a', 'firstKey'), rule('b', 'value')]))
    expect(stats.get('a')).toBe('marketSet · resultSet · 2 of 3')
    expect(stats.get('b')).toBe('never reached in the preview')
  })

  it('lanes per draft type, misses in their own lane', () => {
    const lanes = taggingLanes('feed', taggingViews(r))
    expect(lanes.map(l => [l.key, l.total])).toEqual([['(no type)', 1], ['marketSet', 1], ['resultSet', 1]])
  })

  it('verdict and save summary', () => {
    expect(taggingVerdict(taggingViews(r)[1])).toEqual(['type resultSet · stored x (would change)'])
    expect(mergeFieldPaths([['$.value.a', '$.value.b'], undefined, ['$.value.b', '$.value.c']])).toEqual(['$.value.a', '$.value.b', '$.value.c'])
    expect(taggingSaveSummary({ topic: 'feed', resp: r, count: 2 }).lines).toEqual([
      'They apply to messages recorded from now on: new general rows (and new entity rows whose matcher is unnamed) get the new labels. Stored rows keep theirs.',
      '1 of the 3 previewed messages would get another message type than the stored one',
      '1 messages stay without a type',
    ])
  })
})
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cd ui && pnpm vitest run src/components/rules/TaggingPreview.test.tsx`
Expected: FAIL (module not found).

- [ ] **Step 3: Implement the preview, the summaries and the route**

`ui/src/components/rules/editorSources.tsx`:

```tsx
import { useQueries, useQuery } from '@tanstack/react-query'
import { cassettesApi, entitiesApi, topicsApi } from '../../api/client'
import type { StreamSource } from '../../api/streamTimeline'

export interface TopicRuleSources { entityOnly: boolean; types: string[]; recordSource: StreamSource; fieldPaths: string[] }

/** Unique paths in first-seen order. */
export function mergeFieldPaths(lists: (string[] | undefined)[]): string[] {
  const out: string[] = []
  for (const list of lists) for (const p of list ?? []) if (!out.includes(p)) out.push(p)
  return out
}

/**
 * Where a topic-level editor reads samples, records and autocomplete from. An entity_only topic has no general table:
 * records come from an entity type it feeds and field paths from every such type's table (spec 6.3: they include
 * paths of other topics feeding the type).
 */
export function useTopicRuleSources(topic: string): TopicRuleSources {
  const topicQ = useQuery({ queryKey: ['topics', topic], queryFn: () => topicsApi.get(topic) })
  const entityOnly = topicQ.data?.mode === 'entity_only'
  const typesQ = useQuery({ queryKey: ['entities'], queryFn: () => entitiesApi.list(), enabled: entityOnly })
  const sources = useQueries({
    queries: (entityOnly ? typesQ.data ?? [] : []).map(t => ({
      queryKey: ['entities', t.entityType, 'sources'], queryFn: () => entitiesApi.getSources(t.entityType),
    })),
  })
  const types = entityOnly ? (typesQ.data ?? []).filter((_, i) => sources[i]?.data?.some(s => s.topic === topic)).map(t => t.entityType) : []
  const fields = useQueries({
    queries: entityOnly
      ? types.map(t => ({ queryKey: ['rule-editor', 'fields', 'entity', t], queryFn: () => cassettesApi.getEntityFields(t) }))
      : [{ queryKey: ['rule-editor', 'fields', topic, ''], queryFn: () => cassettesApi.getTopicFields(topic) }],
  })
  return {
    entityOnly,
    types,
    recordSource: entityOnly && types.length > 0 ? { kind: 'entityType', type: types[0] } : { kind: 'topics', topics: [topic] },
    fieldPaths: mergeFieldPaths(fields.map(f => f.data)),
  }
}

export function EntityOnlyNote({ sources }: { sources: TopicRuleSources }) {
  if (!sources.entityOnly) return null
  return (
    <div className="re-banner">
      This topic records entity_only: samples and field suggestions come from the {sources.types.join(', ') || 'entity'} table(s),
      so suggested paths include other topics feeding those types, and only messages that matched an entity were stored.
    </div>
  )
}
```

`ui/src/components/rules/TaggingPreview.tsx`:

```tsx
import type { PreviewMessageResult, PreviewResponseBody } from '../../api/ruleEditor'
import type { StreamEvent } from '../../api/streamTimeline'
import { fmtCount, MISS, sampleLine, type PreviewLane } from '../../lib/previewModel'
import type { Draft } from '../../lib/ruleDraft'
import { PreviewLanes } from './PreviewLanes'
import type { PreviewContext } from './RuleEditor'

const NO_TYPE = '(no type)'

export interface TaggingView {
  key: string
  result: PreviewMessageResult
  draftType: string | null
  storedType: string | null
  ordinal: number | null
  changed: boolean
}

export function taggingViews(resp: PreviewResponseBody): TaggingView[] {
  return resp.messages.map(m => ({
    key: `${m.partition}:${m.offset}`,
    result: m,
    draftType: m.messageType ?? null,
    storedType: m.stored?.messageType ?? null,
    ordinal: m.messageTypeOrdinal ?? null,
    changed: m.stored != null && (m.stored.messageType ?? null) !== (m.messageType ?? null),
  }))
}

export function taggingSummary(views: TaggingView[], compared: boolean): string {
  const types = new Set(views.map(v => v.draftType).filter(Boolean)).size
  const untyped = views.filter(v => v.draftType == null).length
  const parts = [`${fmtCount(types)} types found`, `${fmtCount(untyped)} messages without a type`]
  if (compared) parts.push(`${fmtCount(views.filter(v => v.changed).length)} would change type`)
  return parts.join(' · ')
}

/** Per rule: the labels it produced in the preview and its wins, or "never reached in the preview". */
export function taggingStats(resp: PreviewResponseBody | null, draft: Draft) {
  const stats = new Map<string, string>()
  const conflicts = new Map<string, number>()
  if (!resp) return { stats, conflicts }
  const labels = new Map<number, Set<string>>()
  for (const v of taggingViews(resp)) {
    if (v.ordinal == null || v.draftType == null) continue
    const set = labels.get(v.ordinal) ?? new Set<string>()
    set.add(v.draftType)
    labels.set(v.ordinal, set)
  }
  const hits = new Map((resp.typeHits ?? []).map(h => [h.ordinal, h.hits]))
  draft.rules.forEach((r, i) => {
    const n = hits.get(i) ?? 0
    stats.set(r.key, n === 0 ? 'never reached in the preview'
      : `${[...(labels.get(i) ?? [])].sort().join(' · ')} · ${fmtCount(n)} of ${fmtCount(resp.messages.length)}`)
  })
  return { stats, conflicts }
}

export function taggingVerdict(v: TaggingView | null): string[] {
  if (!v) return []
  const stored = v.result.stored ? ` · stored ${v.storedType ?? '(none)'}${v.changed ? ' (would change)' : ''}` : ''
  return [`type ${v.draftType ?? '(none)'}${stored}`]
}

export function taggingLanes(topic: string, views: TaggingView[]): PreviewLane[] {
  const groups = new Map<string, TaggingView[]>()
  for (const v of views) {
    const k = v.draftType ?? NO_TYPE
    groups.set(k, [...(groups.get(k) ?? []), v])
  }
  return [...groups.entries()].sort((a, b) => b[1].length - a[1].length || a[0].localeCompare(b[0])).map(([k, vs]) => ({
    key: k, label: k, total: vs.length, matched: vs.filter(v => v.draftType != null).length,
    uncovered: vs.filter(v => v.draftType == null).length, conflicts: 0, entityId: null, isOther: false, otherValues: 0,
    events: vs.map((v): StreamEvent => ({
      topic, partition: v.result.partition, offset: v.result.offset, timestamp: v.result.timestamp, recordedAt: v.result.timestamp,
      key: null, messageType: v.storedType, lane: k, colour: v.draftType ?? MISS, entity: null, preview: null,
    })),
  }))
}

export function taggingSaveSummary({ topic, resp, count }: { topic: string; resp: PreviewResponseBody | null; count: number }) {
  const lines = ['They apply to messages recorded from now on: new general rows (and new entity rows whose matcher is unnamed) '
    + 'get the new labels. Stored rows keep theirs.']
  if (resp) {
    const views = taggingViews(resp)
    const what = resp.truncated ? 'evaluated' : 'previewed'
    if (views.some(v => v.result.stored)) {
      lines.push(`${fmtCount(views.filter(v => v.changed).length)} of the ${fmtCount(views.length)} ${what} messages would get another `
        + 'message type than the stored one')
    }
    lines.push(`${fmtCount(views.filter(v => v.draftType == null).length)} messages stay without a type`)
  }
  return { title: `Save ${count} tagging ${count === 1 ? 'rule' : 'rules'} for ${topic}?`, lines, compareDetail: null }
}

/** Spec 9.2: lanes per draft type (misses = no type), the summary and a messages table. */
export function TaggingPreview({ ctx, topic }: { ctx: PreviewContext; topic: string }) {
  if (!ctx.preview) return <div className="re-panel">Loading the preview…</div>
  const views = taggingViews(ctx.preview)
  const lanes = taggingLanes(topic, views)
  const byKey = new Map(views.map(v => [v.key, v]))
  return (
    <>
      <div>{sampleLine(ctx.preview, ctx.mode.data, ctx.requested)}</div>
      <div><strong>{taggingSummary(views, views.some(v => v.result.stored))}</strong></div>
      <PreviewLanes topic={topic} lanes={lanes} caption={l => `${l.label} · ${fmtCount(l.total)}`} selectedKey={ctx.selectedKey}
        onSelect={ctx.onSelect} legendLabel="draft type" ariaLabel="Message types"
        markOf={e => (byKey.get(`${e.partition}:${e.offset}`)?.draftType == null ? 'hollow' : null)} />
      <table className="re-table" aria-label="Previewed messages">
        <thead><tr><th>Time</th><th>Partition:offset</th><th>Stored type</th><th>Draft type</th><th>Marker</th></tr></thead>
        <tbody>
          {views.filter(v => ctx.search.show !== 'changed' || v.changed).filter(v => ctx.search.show !== 'misses' || v.draftType == null)
            .map(v => (
              <tr key={v.key} aria-selected={ctx.selectedKey === v.key} tabIndex={0} onClick={() => ctx.onSelect(v.key)}
                onKeyDown={e => { if (e.key === 'Enter') ctx.onSelect(v.key) }}>
                <td>{v.result.timestamp.slice(11, 23)}</td><td>{v.key}</td><td>{v.storedType ?? '(none)'}</td>
                <td>{v.draftType ?? '(none)'}</td><td>{[v.draftType == null ? 'no type' : null, v.changed ? 'changed' : null].filter(Boolean).join(' · ')}</td>
              </tr>
            ))}
        </tbody>
      </table>
    </>
  )
}
```

`ui/src/components/rules/TopicRuleSummaries.tsx`:

```tsx
import { Link } from '@tanstack/react-router'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { ruleEditorApi, type PreviewResponseBody } from '../../api/ruleEditor'
import { taggingSummary, taggingViews } from './TaggingPreview'

/** Spec 3.1: the topic's tagging rules, read-only, with "Edit tagging rules" and the editor's last cached preview. */
export function TaggingRulesSummary({ topic }: { topic: string }) {
  const qc = useQueryClient()
  const rules = useQuery({ queryKey: ['rule-list', 'tagging', topic], queryFn: () => ruleEditorApi.getTaggingRules(topic) })
  const cached = qc.getQueriesData<PreviewResponseBody>({ queryKey: ['index-preview', topic, 'tagging'] })
    .map(([, d]) => d).filter((d): d is PreviewResponseBody => d != null).at(-1)
  return (
    <section aria-label="Message tagging rules">
      <h3>Message tagging rules</h3>
      <p>Rules run in order; the first one that yields a label sets the message type.</p>
      {(rules.data?.items ?? []).length === 0 ? <p>No tagging rules yet.</p> : (
        <table className="re-table" aria-label="Tagging rules">
          <thead><tr><th>#</th><th>Label</th><th>Source</th><th>Expression</th></tr></thead>
          <tbody>
            {rules.data!.items.map((r, i) => (
              <tr key={r.id ?? i}>
                <td>{i + 1}</td>
                <td>{r.labelFrom === 'literal' ? r.messageType : r.labelFrom === 'value' ? 'label from value' : 'first object key'}</td>
                <td>{r.idSource}</td>
                <td><code>{r.idExpression ?? ''}</code></td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
      {cached && (
        <p>Preview (latest 500): {taggingSummary(taggingViews(cached), false)} ·{' '}
          <Link to="/topics/$topic/tagging" params={{ topic }}>open preview</Link></p>
      )}
      <Link to="/topics/$topic/tagging" params={{ topic }}>Edit tagging rules</Link>
    </section>
  )
}

/** Spec 3.1: the topic's indexed fields, read-only, with "Edit indexed fields". */
export function IndexedFieldsSummary({ topic }: { topic: string }) {
  const plan = useQuery({ queryKey: ['topics', topic, 'index'], queryFn: () => ruleEditorApi.getIndexPlan(topic) })
  const fields = plan.data?.storedFields ?? plan.data?.fields ?? []
  return (
    <section aria-label="Indexed fields">
      <h3>Indexed fields</h3>
      {fields.length === 0 ? <p>No indexed fields.</p> : (
        <ul>{fields.map(f => <li key={f.name}><code>{f.name}</code> · {f.type} · {f.source} {f.expression ?? ''}</li>)}</ul>
      )}
      <Link to="/topics/$topic/index-fields" params={{ topic }}>Edit indexed fields</Link>
    </section>
  )
}
```

`ui/src/routes/topics/$topic_.tagging.tsx`:

```tsx
import { createFileRoute, Link, useBlocker } from '@tanstack/react-router'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { useMemo, useState } from 'react'
import { ruleEditorApi, type TaggingRuleEntry } from '../../api/ruleEditor'
import { streamTimelineApi } from '../../api/streamTimeline'
import { Layout } from '../../components/Layout'
import { TimeWindowBar } from '../../components/TimeWindowBar'
import { useEditorSearch } from '../../components/rules/editorSearch'
import { EntityOnlyNote, useTopicRuleSources } from '../../components/rules/editorSources'
import { useEditorWindow } from '../../components/rules/editorWindow'
import { RuleEditor, type StoredList } from '../../components/rules/RuleEditor'
import { TaggingPreview, taggingSaveSummary, taggingStats, taggingVerdict, taggingViews } from '../../components/rules/TaggingPreview'
import { draftStorageKey } from '../../lib/ruleDraft'
import { taggingKind } from '../../lib/ruleKinds'
import { normaliseFieldSuggestions } from '../../lib/rulePaths'

export const Route = createFileRoute('/topics/$topic_/tagging')({
  component: TaggingEditorPage,
})

const DAY_MS = 24 * 60 * 60 * 1000

function TaggingEditorPage() {
  const { topic } = Route.useParams()
  const qc = useQueryClient()
  const kind = useMemo(() => taggingKind(), [])
  const storedQ = useQuery({
    queryKey: ['rule-list', 'tagging', topic],
    queryFn: async (): Promise<StoredList> => {
      const r = await ruleEditorApi.getTaggingRules(topic)
      return { version: r.version, rules: kind.fromStored(r.items) }
    },
  })
  const sources = useTopicRuleSources(topic)
  const source = sources.recordSource
  const [search, setSearch] = useEditorSearch()
  const win = useEditorWindow(source)
  const [dirty, setDirty] = useState(false)
  useBlocker({
    shouldBlockFn: () => !window.confirm('Leave the tagging editor? Your unsaved draft stays in this tab until you discard it.'),
    enableBeforeUnload: () => dirty,
    disabled: !dirty,
  })
  return (
    <Layout>
      <RuleEditor
        kind={kind} topic={topic} scope="" storageKey={draftStorageKey('tagging', topic)}
        title={(
          <>
            <nav aria-label="Breadcrumb"><Link to="/topics">Topics</Link> / <Link to="/topics/$topic" params={{ topic }}>{topic}</Link> / Tagging rules</nav>
            <h1>Message tagging rules for {topic}</h1>
            <p>Rules run in order; the first one that yields a label sets the message's <b>message type</b>.</p>
          </>
        )}
        stored={storedQ.data} storedError={storedQ.error as Error | null}
        save={async (rules, ifMatch) => {
          const r = await ruleEditorApi.putTaggingRules(topic, kind.toEntries(rules) as TaggingRuleEntry[], ifMatch)
          return { version: r.version, rules: kind.fromStored(r.items) }
        }}
        reload={async () => (await storedQ.refetch()).data as StoredList}
        suggest={{ kind: 'messageType' }}
        pick={{ mode: 'jayway', noun: 'rule' }}
        adaptPick={rule => (rule.source === 'key' ? { ...rule, labelFrom: 'value' } : { ...rule, labelFrom: 'value', name: null })}
        recordSource={source}
        valuePaths={normaliseFieldSuggestions(sources.fieldPaths, 'jayway')}
        headerKeys={async (q, signal) => (await streamTimelineApi.headerKeys(source, Date.now() - DAY_MS, Date.now(),
          { q: q || undefined, limit: 20 }, signal)).keys.map(k => k.key)}
        views={['hits']}
        search={search} onSearch={setSearch} supplied={null} window={win} windowBar={<TimeWindowBar compact />}
        banners={() => <EntityOnlyNote sources={sources} />}
        emptyText="No tagging rules: messages get no message type. Pick a field in a message or accept a suggestion."
        summary={({ draft, preview }) => taggingSaveSummary({ topic, resp: preview, count: draft.rules.length })}
        stats={(resp, draft) => taggingStats(resp, draft)}
        verdict={(view, resp) => (view && resp ? taggingVerdict(taggingViews(resp).find(v => v.key === view.key) ?? null) : [])}
        ruleFromSuggestion={s => (s.labelFrom === 'firstKey'
          ? { name: null, labelFrom: 'firstKey', source: 'value', expression: null }
          : { name: null, labelFrom: 'value', source: s.source, expression: s.expression })}
        renderPreview={ctx => <TaggingPreview ctx={ctx} topic={topic} />}
        onSaved={() => {
          void qc.invalidateQueries({ queryKey: ['rule-list', 'tagging', topic] })
          void qc.invalidateQueries({ queryKey: ['topics', topic, 'matchers'] })
        }}
        onDirtyChange={setDirty}
      />
    </Layout>
  )
}
```

`RuleEditor.tsx`: add `adaptPick?(rule: NewRule): NewRule` to `RuleEditorProps` (doc: "Turns a picked field into this kind's rule, e.g. a tagging rule labelled from the value") and pass `onPick={rule => add(p.adaptPick ? p.adaptPick(rule) : rule)}` to `SelectedMessagePanel`.

`ui/src/routes/topics/$topic.tsx`:
1. Import `import { IndexedFieldsSummary, TaggingRulesSummary } from '../../components/rules/TopicRuleSummaries'`.
2. Replace the whole `{/* ── Matchers ── */}` `<section style={sectionStyle}>…</section>` (the one titled "Message tagging rules", ending after `<RuledTable table={matcherTable} …/>`) with:

```tsx
            <section style={sectionStyle}>
              <TaggingRulesSummary topic={topic} />
            </section>
            <section style={sectionStyle}>
              <IndexedFieldsSummary topic={topic} />
            </section>
```

3. Delete: the exported `AddMatcherModal` function; the `matcherColHelper` constant; the `showAddMatcher` and `confirmDeleteMatcher` state; `matchersQuery`; `deleteMatcherMutation`; `matcherColumns`; `matcherTable`; the `{showAddMatcher && <AddMatcherModal … />}` line; the `{confirmDeleteMatcher && (<ConfirmDialog … />)}` block. Then delete the imports the type check reports unused (`TopicMatcherConfig`, `AddMatcherRequest`, possibly `ConfirmDialog`).
4. `git rm ui/src/routes/topics/-AddMatcherModal.a11y.test.tsx` (the modal no longer exists; the editor covers adding rules).

- [ ] **Step 4: Run the tests, regenerate the route tree, type check**

Run: `cd ui && pnpm vitest run src/components/rules src/lib && pnpm build && pnpm exec tsc -b; rm -f tsconfig.tsbuildinfo`
Expected: PASS; build succeeds; `routeTree.gen.ts` gains `/topics/$topic_/tagging`.

- [ ] **Step 5: Commit**

```bash
git rm ui/src/routes/topics/-AddMatcherModal.a11y.test.tsx
git add ui/src/components/rules/TaggingPreview.tsx ui/src/components/rules/TaggingPreview.test.tsx \
  ui/src/components/rules/editorSources.tsx ui/src/components/rules/TopicRuleSummaries.tsx 'ui/src/routes/topics/$topic_.tagging.tsx' \
  ui/src/components/rules/RuleEditor.tsx 'ui/src/routes/topics/$topic.tsx' ui/src/routeTree.gen.ts
git commit -m "UI: tagging rules editor with discriminator suggestions; read-only tagging summary on the topic page

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task P2-8: Indexed fields editor

**Files:**
- Create: `ui/src/components/rules/FieldsPreview.tsx`
- Create: `ui/src/routes/topics/$topic_.index-fields.tsx`
- Modify: `ui/src/components/rules/RuleEditor.tsx` (type lock computed from the draft)
- Modify: `ui/src/routeTree.gen.ts` (regenerated)
- Test: `ui/src/components/rules/FieldsPreview.test.tsx`

**Interfaces:**
- Consumes: `indexedFieldKind`, `lockedFieldTypes`, `renamedFields` (P2-6); `useEditorWindow` (P1-24a); `useTopicRuleSources`, `EntityOnlyNote` (P2-7); `ruleEditorApi.getIndexPlan/putIndexFields` (P1-15); `configApi.getRuntime` (client.ts); backend P1-4, P2-4.
- Produces: `FieldsPreview.tsx`: `FieldRow`, `fieldRows(resp, rules)`, `timelineHint(rule)`, `fieldBlocking(resp, draft)`, `fieldVerdict(result)`, `FieldsPreview({ ctx })`; route `/topics/$topic/index-fields`. `RuleEditorProps.lockedTypes` is removed (the editor computes it for the fields kind).

- [ ] **Step 1: Write the failing test**

```tsx
import { describe, expect, it } from 'vitest'
import type { PreviewMessageResult, PreviewResponseBody } from '../../api/ruleEditor'
import { draftReducer, newDraft, type DraftRule } from '../../lib/ruleDraft'
import { fieldBlocking, fieldRows, fieldVerdict, timelineHint } from './FieldsPreview'

const f = (name: string, source: DraftRule['source'], expression: string | null, type: DraftRule['type']): DraftRule =>
  ({ key: `name:${name}`, name, source, expression, type, origin: 'stored' })
const msg = (fields: Record<string, unknown>, issues: Record<string, string> = {}): PreviewMessageResult => ({
  partition: 0, offset: 1, timestamp: '2026-12-07T10:00:00Z', entities: {}, matched: {}, fields, skipped: Object.keys(issues),
  conflicts: [], indexFailed: false, fieldIssues: issues as PreviewMessageResult['fieldIssues'],
})
const resp = (messages: PreviewMessageResult[], warnings: { field: string; reason: string }[] = []): PreviewResponseBody => ({
  stamp: 's', messages, matcherHits: [], fieldSkips: {}, truncated: false, truncatedReason: null, indexEnabled: true,
  currentPlanUsable: true, conflictCheck: 'all', warnings,
})

describe('FieldsPreview model', () => {
  it.each([
    [f('a', 'value', '$.a', 'string'), true],
    [f('a', 'value', '$.a', 'long'), true],
    [f('a', 'value', '$.a', 'boolean'), true],
    [f('a', 'value', '$.a', 'double'), false],
    [f('a', 'value', '$.a', 'timestamp'), false],
    [f('a', 'header', 'x', 'string'), true],
    [f('a', 'header', 'x', 'long'), false],
    [f('a', 'key', null, 'string'), true],
  ] as const)('timeline hint %#', (rule, substitutes) => {
    expect(timelineHint(rule).startsWith('can stand in')).toBe(substitutes)
  })

  it('per field: presence, skips by reason and sample values', () => {
    const rows = fieldRows(resp([msg({ status: 'LIVE' }), msg({ status: 'OPEN' }), msg({}, { status: 'non_scalar' }), msg({ status: 'LIVE' })]),
      [f('status', 'value', '$.status', 'string')])
    expect(rows[0]).toMatchObject({ name: 'status', present: 3, n: 4, skipped: { non_scalar: 1 }, samples: ['"LIVE"', '"OPEN"'] })
  })

  it('write refusals block their row; renames warn', () => {
    const d = draftReducer(newDraft('v', [f('code', 'value', '$.code', 'long')]), { type: 'edit', key: 'name:code', patch: { name: 'codeV2' } })
    const issues = fieldBlocking(resp([], [{ field: 'fields.codeV2', reason: 'type long conflicts with string on sibling topic x' }]), d)
    expect(issues).toEqual([
      { key: 'name:code', field: 'type', message: 'type long conflicts with string on sibling topic x', severity: 'error' },
      { key: 'name:code', field: 'name', message: "Renaming creates a new field: readers treat 'codeV2' as a new field", severity: 'warning' },
    ])
  })

  it('the verdict lists values and skips', () => {
    expect(fieldVerdict(msg({ status: 'LIVE' }, { code: 'invalid' }))).toEqual(['status = "LIVE"', 'code skipped: invalid'])
  })
})
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cd ui && pnpm vitest run src/components/rules/FieldsPreview.test.tsx`
Expected: FAIL (module not found).

- [ ] **Step 3: Implement**

`ui/src/components/rules/FieldsPreview.tsx`:

```tsx
import type { PreviewMessageResult, PreviewResponseBody } from '../../api/ruleEditor'
import { fmtCount, sampleLine } from '../../lib/previewModel'
import { renamedFields, type Draft, type DraftRule } from '../../lib/ruleDraft'
import type { RuleIssue } from '../../lib/ruleKinds'
import type { PreviewContext } from './RuleEditor'

export interface FieldRow {
  name: string
  type: string
  present: number
  n: number
  skipped: Record<string, number>
  samples: string[]
  hint: string
}

/** Spec 10, from the read rule of index spec 8.1: which fields can stand in for a timeline dimension. */
export function timelineHint(rule: DraftRule): string {
  const type = rule.type ?? 'string'
  const substitutes = rule.source === 'value' ? ['string', 'long', 'boolean'].includes(type) : type === 'string'
  return substitutes ? 'can stand in for a timeline dimension'
    : 'stored for queries, but the timeline will keep decoding this path'
}

export function fieldRows(resp: PreviewResponseBody, rules: DraftRule[]): FieldRow[] {
  return rules.map(r => {
    const name = r.name ?? ''
    const skipped: Record<string, number> = {}
    const samples: string[] = []
    let present = 0
    for (const m of resp.messages) {
      const v = m.fields[name]
      if (v != null) {
        present += 1
        const text = JSON.stringify(v)
        if (samples.length < 3 && !samples.includes(text)) samples.push(text)
      }
      const issue = m.fieldIssues?.[name]
      if (issue) skipped[issue] = (skipped[issue] ?? 0) + 1
    }
    return { name, type: r.type ?? 'string', present, n: resp.messages.length, skipped, samples, hint: timelineHint(r) }
  })
}

/** Preview warnings the write would refuse with 409 block their row; a renamed stored field warns. */
export function fieldBlocking(resp: PreviewResponseBody | null, draft: Draft): RuleIssue[] {
  const issues: RuleIssue[] = []
  for (const w of resp?.warnings ?? []) {
    if (!w.field.startsWith('fields.')) continue
    const rule = draft.rules.find(r => r.name === w.field.slice('fields.'.length))
    if (rule) issues.push({ key: rule.key, field: 'type', message: w.reason, severity: 'error' })
  }
  for (const r of renamedFields(draft)) {
    issues.push({ key: r.key, field: 'name', message: `Renaming creates a new field: readers treat '${r.name}' as a new field`, severity: 'warning' })
  }
  return issues
}

export function fieldVerdict(m: PreviewMessageResult): string[] {
  const lines = Object.entries(m.fields).map(([k, v]) => `${k} = ${JSON.stringify(v)}`)
  for (const [k, reason] of Object.entries(m.fieldIssues ?? {})) lines.push(`${k} skipped: ${reason}`)
  if (m.indexFailed) lines.push('building the metadata failed; ingest would record this message without metadata')
  return lines
}

/** Spec 7.7/10: a per-field table instead of lanes. */
export function FieldsPreview({ ctx }: { ctx: PreviewContext }) {
  if (!ctx.preview) return <div className="re-panel">Loading the preview…</div>
  const rows = fieldRows(ctx.preview, ctx.draft.rules)
  return (
    <>
      <div>{sampleLine(ctx.preview, ctx.mode.data, ctx.requested)}</div>
      <table className="re-table" aria-label="Indexed fields in the preview">
        <thead><tr><th>Name</th><th>Type</th><th>Present</th><th>Skipped</th><th>Sample values</th><th>Timeline</th></tr></thead>
        <tbody>
          {rows.map(r => (
            <tr key={r.name}>
              <td><code>{r.name}</code></td>
              <td>{r.type}</td>
              <td>{r.n === 0 ? '—' : `${((r.present / r.n) * 100).toFixed(0)} % (${fmtCount(r.present)} of ${fmtCount(r.n)})`}</td>
              <td>{Object.entries(r.skipped).map(([k, v]) => `${k} ${fmtCount(v)}`).join(', ') || '0'}</td>
              <td>{r.samples.join(', ')}</td>
              <td>{r.hint}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </>
  )
}
```

`RuleEditor.tsx`: remove `lockedTypes?: Set<string>` from `RuleEditorProps`, import `lockedFieldTypes` from `../../lib/ruleDraft`, and pass `lockedTypes={p.kind.id === 'fields' ? lockedFieldTypes(draft) : undefined}` to `RuleList`.

`ui/src/routes/topics/$topic_.index-fields.tsx`:

```tsx
import { createFileRoute, Link, useBlocker } from '@tanstack/react-router'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { useMemo, useState } from 'react'
import { configApi } from '../../api/client'
import { ruleEditorApi, type PreviewFieldEntry } from '../../api/ruleEditor'
import { streamTimelineApi } from '../../api/streamTimeline'
import { Layout } from '../../components/Layout'
import { TimeWindowBar } from '../../components/TimeWindowBar'
import { useEditorSearch } from '../../components/rules/editorSearch'
import { EntityOnlyNote, useTopicRuleSources } from '../../components/rules/editorSources'
import { useEditorWindow } from '../../components/rules/editorWindow'
import { FieldsPreview, fieldBlocking, fieldVerdict } from '../../components/rules/FieldsPreview'
import { RuleEditor, type StoredList } from '../../components/rules/RuleEditor'
import { draftStorageKey } from '../../lib/ruleDraft'
import { indexedFieldKind } from '../../lib/ruleKinds'
import { normaliseFieldSuggestions } from '../../lib/rulePaths'

export const Route = createFileRoute('/topics/$topic_/index-fields')({
  component: IndexedFieldsEditorPage,
})

const DAY_MS = 24 * 60 * 60 * 1000

function IndexedFieldsEditorPage() {
  const { topic } = Route.useParams()
  const qc = useQueryClient()
  const runtime = useQuery({ queryKey: ['config', 'runtime'], queryFn: () => configApi.getRuntime() })
  const indexCfg = runtime.data?.deployment.index
  const maxFields = indexCfg?.maxFieldsPerTopic ?? 16
  const kind = useMemo(() => indexedFieldKind(maxFields), [maxFields])
  const planQ = useQuery({ queryKey: ['topics', topic, 'index'], queryFn: () => ruleEditorApi.getIndexPlan(topic) })
  const stored: StoredList | undefined = planQ.data
    ? { version: planQ.data.fieldsVersion ?? '', rules: kind.fromStored(planQ.data.storedFields ?? planQ.data.fields) }
    : undefined
  const sources = useTopicRuleSources(topic)
  const source = sources.recordSource
  const [search, setSearch] = useEditorSearch()
  const win = useEditorWindow(source)
  const [dirty, setDirty] = useState(false)
  useBlocker({
    shouldBlockFn: () => !window.confirm('Leave the indexed-fields editor? Your unsaved draft stays in this tab until you discard it.'),
    enableBeforeUnload: () => dirty,
    disabled: !dirty,
  })
  const entityTypes = planQ.data?.entities.length ?? 0
  return (
    <Layout>
      <RuleEditor
        kind={kind} topic={topic} scope="" storageKey={draftStorageKey('fields', topic)}
        title={(
          <>
            <nav aria-label="Breadcrumb"><Link to="/topics">Topics</Link> / <Link to="/topics/$topic" params={{ topic }}>{topic}</Link> / Indexed fields</nav>
            <h1>Indexed fields of {topic}</h1>
            <p>Typed values copied into each row's metadata. A stored field's type can't change; add a new name instead.</p>
          </>
        )}
        stored={stored} storedError={planQ.error as Error | null}
        save={async (rules, ifMatch) => {
          const r = await ruleEditorApi.putIndexFields(topic, kind.toEntries(rules) as PreviewFieldEntry[], ifMatch)
          return { version: r.version, rules: kind.fromStored(r.items) }
        }}
        reload={async () => {
          const p = (await planQ.refetch()).data!
          return { version: p.fieldsVersion ?? '', rules: kind.fromStored(p.storedFields ?? p.fields) }
        }}
        pick={{ mode: 'field', noun: 'field' }}
        recordSource={source}
        valuePaths={normaliseFieldSuggestions(sources.fieldPaths, 'field')}
        headerKeys={async (q, signal) => (await streamTimelineApi.headerKeys(source, Date.now() - DAY_MS, Date.now(),
          { q: q || undefined, limit: 20 }, signal)).keys.map(k => k.key)}
        views={['hits']}
        search={search} onSearch={setSearch} supplied={null} window={win} windowBar={<TimeWindowBar compact />}
        banners={() => (
          <>
            <EntityOnlyNote sources={sources} />
            {indexCfg && !indexCfg.enabled && (
              <div className="re-banner">Indexed fields are stored in the config but nothing is written until the metadata index is enabled.</div>
            )}
            <div className="re-banner">
              {(stored?.rules.length ?? 0)} of {maxFields} fields · {(stored?.rules.length ?? 0) + entityTypes} of {indexCfg?.maxMembers ?? 32} members
              {entityTypes > 0 ? ` (${entityTypes} entity types count ${entityTypes})` : ''}
            </div>
          </>
        )}
        emptyText="No indexed fields. Pick a value in a message to add one."
        summary={() => null}
        stats={(resp, draft) => {
          const stats = new Map<string, string>()
          if (resp) {
            for (const r of draft.rules) {
              const present = resp.messages.filter(m => m.fields[r.name ?? ''] != null).length
              stats.set(r.key, `${r.name} · ${present} of ${resp.messages.length} messages`)
            }
          }
          return { stats, conflicts: new Map() }
        }}
        blocking={fieldBlocking}
        verdict={view => (view ? fieldVerdict(view.result) : [])}
        ruleFromSuggestion={s => ({ name: null, source: s.source, expression: s.expression, type: 'string' })}
        renderPreview={ctx => <FieldsPreview ctx={ctx} />}
        onSaved={() => { void qc.invalidateQueries({ queryKey: ['topics', topic, 'index'] }) }}
        onDirtyChange={setDirty}
      />
    </Layout>
  )
}
```

- [ ] **Step 4: Run the tests, regenerate the route tree, type check**

Run: `cd ui && pnpm vitest run src/components/rules src/lib && pnpm build && pnpm exec tsc -b; rm -f tsconfig.tsbuildinfo`
Expected: PASS; `routeTree.gen.ts` gains `/topics/$topic_/index-fields`.

- [ ] **Step 5: Commit**

```bash
git add ui/src/components/rules/FieldsPreview.tsx ui/src/components/rules/FieldsPreview.test.tsx \
  'ui/src/routes/topics/$topic_.index-fields.tsx' ui/src/components/rules/RuleEditor.tsx ui/src/routeTree.gen.ts
git commit -m "UI: indexed fields editor with type lock, rename warning, 409 blocks and timeline hints

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task P2-9: Retire the playground — "Build a rule from this message…"

**Files:**
- Create: `ui/src/components/rules/useSuppliedMessage.ts`
- Create: `ui/src/components/rules/BuildRuleMenu.tsx`
- Modify: `ui/src/routes/brokers/$brokerId_.topics.$topic.tsx`
- Modify: `ui/src/routes/brokers/$brokerId_.topics.$topic_.playground.tsx` (replaced by a redirect)
- Modify: `ui/src/routes/topics/$topic_.matchers.$entityType.tsx`, `ui/src/routes/topics/$topic_.tagging.tsx` (handed-over message)
- Modify: `ui/src/routeTree.gen.ts` (regenerated)
- Test: `ui/src/components/rules/useSuppliedMessage.test.ts`
- Test: `ui/src/components/rules/BuildRuleMenu.test.tsx`

**Interfaces:**
- Consumes: `decodePeekedValue` (P1-17); `SuppliedMessage` (P1-15); `PeekMessage`, `topicsApi`, `entitiesApi` (client.ts); `AddTopicModal`.
- Produces: `HANDOVER_STATE_KEY = 'joxetteMessage'`, `suppliedFromState(state): { message: SuppliedMessage | null; binary: boolean }`, `useSuppliedMessage()`, `handoverState(msg: PeekMessage)`; `BuildRuleMenu({ topic, message })`.

- [ ] **Step 1: Write the failing tests**

`ui/src/components/rules/useSuppliedMessage.test.ts`:

```ts
import { describe, expect, it } from 'vitest'
import { handoverState, suppliedFromState } from './useSuppliedMessage'

describe('suppliedFromState', () => {
  it.each([
    ['nothing handed over', { __TSR_index: 1 }, { message: null, binary: false }],
    ['a utf8 value', { joxetteMessage: { key: 'k', value: '{"a":1}', valueEncoding: 'utf8', headers: [{ key: 'h', value: 'v' }] } },
      { message: { key: 'k', value: '{"a":1}', headers: [{ key: 'h', value: 'v' }] }, binary: false }],
    ['base64 that is UTF-8', { joxetteMessage: { key: null, value: btoa('{"a":1}'), valueEncoding: 'base64', headers: [] } },
      { message: { key: null, value: '{"a":1}', headers: [] }, binary: false }],
    ['binary', { joxetteMessage: { key: null, value: btoa(String.fromCharCode(0xff, 0xfe)), valueEncoding: 'base64', headers: [] } },
      { message: { key: null, value: null, headers: [] }, binary: true }],
  ])('%s', (_n, state, expected) => {
    expect(suppliedFromState(state)).toEqual(expected)
  })

  it('wraps a peeked message for router state', () => {
    expect(handoverState({ partition: 0, offset: 1, timestamp: 't', key: 'k', value: 'v', valueEncoding: 'utf8', headers: [] }))
      .toEqual({ joxetteMessage: { key: 'k', value: 'v', valueEncoding: 'utf8', headers: [] } })
  })
})
```

`ui/src/components/rules/BuildRuleMenu.test.tsx`:

```tsx
// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from 'vitest'
import { cleanup, fireEvent, render, screen } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'

const navigate = vi.hoisted(() => vi.fn())
vi.mock('@tanstack/react-router', () => ({ useNavigate: () => navigate }))
vi.mock('../AddTopicModal', () => ({ AddTopicModal: ({ defaultTopic }: { defaultTopic: string }) => <div>add {defaultTopic}</div> }))
const api = vi.hoisted(() => ({
  topicsApi: { get: vi.fn() },
  entitiesApi: { list: vi.fn(), getSources: vi.fn() },
}))
vi.mock('../../api/client', () => api)

import { BuildRuleMenu } from './BuildRuleMenu'

const message = { partition: 0, offset: 5, timestamp: 't', key: 'k', value: '{"a":1}', valueEncoding: 'utf8' as const, headers: [] }
const wrap = () => render(<QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}>
  <BuildRuleMenu topic="feed" message={message} /></QueryClientProvider>)

afterEach(() => { cleanup(); vi.clearAllMocks() })

describe('BuildRuleMenu', () => {
  it('offers the tagging editor and each entity type the topic feeds', async () => {
    api.topicsApi.get.mockResolvedValue({ topic: 'feed', mode: 'both' })
    api.entitiesApi.list.mockResolvedValue([{ entityType: 'fixture', buckets: 16 }, { entityType: 'other', buckets: 16 }])
    api.entitiesApi.getSources.mockImplementation(async (t: string) => (t === 'fixture' ? [{ topic: 'feed' }] : [{ topic: 'x' }]))
    wrap()
    fireEvent.click(await screen.findByRole('button', { name: 'Build a rule from this message…' }))
    expect(await screen.findByRole('menuitem', { name: 'Entity matchers · fixture' })).toBeTruthy()
    expect(screen.queryByRole('menuitem', { name: 'Entity matchers · other' })).toBeNull()
    fireEvent.click(screen.getByRole('menuitem', { name: 'Message tagging rules' }))
    expect(navigate).toHaveBeenCalledWith({
      href: '/topics/feed/tagging?data=message',
      state: { joxetteMessage: { key: 'k', value: '{"a":1}', valueEncoding: 'utf8', headers: [] } },
    })
  })

  it('a topic Joxette does not record offers to record it', async () => {
    api.topicsApi.get.mockRejectedValue(new Error('HTTP 404'))
    api.entitiesApi.list.mockResolvedValue([])
    wrap()
    fireEvent.click(await screen.findByRole('button', { name: 'Record this topic to build rules' }))
    expect(screen.getByText('add feed')).toBeTruthy()
  })
})
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd ui && pnpm vitest run src/components/rules/useSuppliedMessage.test.ts src/components/rules/BuildRuleMenu.test.tsx`
Expected: FAIL (modules not found).

- [ ] **Step 3: Implement**

`ui/src/components/rules/useSuppliedMessage.ts`:

```ts
import { useMemo } from 'react'
import { useRouterState } from '@tanstack/react-router'
import type { PeekMessage } from '../../api/client'
import type { SuppliedMessage } from '../../api/ruleEditor'
import { decodePeekedValue } from '../../lib/rulePaths'

/** Router state key of a message handed over from the broker page (namespaced: the router keeps its own keys there). */
export const HANDOVER_STATE_KEY = 'joxetteMessage'

interface HandedOver { key?: string | null; value?: string; valueEncoding?: 'utf8' | 'base64'; headers?: { key: string; value: string }[] }

export function handoverState(m: PeekMessage): Record<string, HandedOver> {
  return { [HANDOVER_STATE_KEY]: { key: m.key, value: m.value, valueEncoding: m.valueEncoding, headers: m.headers } }
}

/** Spec 3.3: a peeked message as the preview's supplied message (base64 decoded when UTF-8; binary values omitted). */
export function suppliedFromState(state: unknown): { message: SuppliedMessage | null; binary: boolean } {
  const s = state && typeof state === 'object' ? (state as Record<string, unknown>)[HANDOVER_STATE_KEY] as HandedOver | undefined : undefined
  if (!s) return { message: null, binary: false }
  const decoded = s.value == null ? { value: null, binary: false } : decodePeekedValue(s.value, s.valueEncoding ?? 'utf8')
  return {
    message: { key: s.key ?? null, value: decoded.value, headers: (s.headers ?? []).map(h => ({ key: h.key, value: h.value })) },
    binary: decoded.binary,
  }
}

export function useSuppliedMessage(): { message: SuppliedMessage | null; binary: boolean } {
  const state = useRouterState({ select: s => s.location.state })
  return useMemo(() => suppliedFromState(state), [state])
}
```

`ui/src/components/rules/BuildRuleMenu.tsx`:

```tsx
import { useState } from 'react'
import { useNavigate } from '@tanstack/react-router'
import { useQueries, useQuery } from '@tanstack/react-query'
import { entitiesApi, topicsApi, type PeekMessage } from '../../api/client'
import { AddTopicModal } from '../AddTopicModal'
import { handoverState } from './useSuppliedMessage'

/** Spec 3.3: from a peeked message to an editor (tagging rules, or entity matchers of a type the topic feeds). */
export function BuildRuleMenu({ topic, message }: { topic: string; message: PeekMessage }) {
  const navigate = useNavigate()
  const [open, setOpen] = useState(false)
  const [adding, setAdding] = useState(false)
  const recorded = useQuery({ queryKey: ['topics', topic], queryFn: () => topicsApi.get(topic), retry: false })
  const types = useQuery({ queryKey: ['entities'], queryFn: () => entitiesApi.list() })
  const sources = useQueries({
    queries: (types.data ?? []).map(t => ({ queryKey: ['entities', t.entityType, 'sources'], queryFn: () => entitiesApi.getSources(t.entityType) })),
  })
  const fed = (types.data ?? []).filter((_, i) => sources[i]?.data?.some(s => s.topic === topic)).map(t => t.entityType)
  const go = (href: string) => {
    setOpen(false)
    void navigate({ href, state: handoverState(message) as never })
  }
  if (recorded.isError) {
    return (
      <>
        <button type="button" onClick={() => setAdding(true)}>Record this topic to build rules</button>
        {adding && <AddTopicModal defaultTopic={topic} onClose={() => setAdding(false)} />}
      </>
    )
  }
  const enc = encodeURIComponent
  return (
    <div style={{ position: 'relative', display: 'inline-block' }}>
      <button type="button" aria-haspopup="menu" aria-expanded={open} onClick={() => setOpen(o => !o)}>
        Build a rule from this message…
      </button>
      {open && (
        <div role="menu" className="rl-menu" style={{ left: 0, right: 'auto' }}>
          <button type="button" role="menuitem" onClick={() => go(`/topics/${enc(topic)}/tagging?data=message`)}>Message tagging rules</button>
          {fed.map(t => (
            <button key={t} type="button" role="menuitem"
              onClick={() => go(`/topics/${enc(topic)}/matchers/${enc(t)}?data=message`)}>Entity matchers · {t}</button>
          ))}
        </div>
      )}
    </div>
  )
}
```

`ui/src/routes/brokers/$brokerId_.topics.$topic.tsx`:
1. Import `import { BuildRuleMenu } from '../../components/rules/BuildRuleMenu'`.
2. Replace the "Test Matcher" header button with:

```tsx
            <Link to="/topics/$topic/tagging" params={{ topic }} style={primaryBtnStyle}>Edit tagging rules</Link>
```

3. In `ExpandedRow`, replace the "Test this message in playground" button (the whole `<button style={primaryBtnSmall} onClick={() => void navigate({ to: '/brokers/$brokerId/topics/$topic/playground', … })}>…</button>`) with `<BuildRuleMenu topic={topic} message={msg} />`, and remove `const navigate = useNavigate()` from `ExpandedRow` when the type check reports it unused.

`ui/src/routes/brokers/$brokerId_.topics.$topic_.playground.tsx` — replace the file with:

```tsx
import { createFileRoute, redirect } from '@tanstack/react-router'

/**
 * Retired in the matcher editor's P2 (spec 3.3): kept one release as a redirect to the topic's tagging editor; a message
 * handed over in router state is passed on (the editor previews it with data=message).
 */
export const Route = createFileRoute('/brokers/$brokerId_/topics/$topic_/playground')({
  beforeLoad: ({ params, location }) => {
    const state = (location.state ?? {}) as Record<string, unknown>
    const handedOver = state.joxetteMessage ?? ('value' in state
      ? { key: state.key ?? null, value: state.value, valueEncoding: state.valueEncoding, headers: state.headers ?? [] }
      : undefined)
    throw redirect({
      href: `/topics/${encodeURIComponent(params.topic)}/tagging${handedOver ? '?data=message' : ''}`,
      state: (handedOver ? { joxetteMessage: handedOver } : {}) as never,
    })
  },
})
```

`ui/src/routes/topics/$topic_.matchers.$entityType.tsx` and `ui/src/routes/topics/$topic_.tagging.tsx`: add `import { useSuppliedMessage } from '../../components/rules/useSuppliedMessage'`, `const handed = useSuppliedMessage()` in the page component, pass `supplied={handed.message}` instead of `supplied={null}`, and add to each page's `banners` (next to the existing ones):

```tsx
      {handed.binary && <div className="re-banner warn">binary value: value rules can't be tested on it (key and header rules can)</div>}
```

- [ ] **Step 4: Run the tests, regenerate the route tree, type check**

Run: `cd ui && pnpm vitest run src/components/rules && pnpm build && pnpm exec tsc -b; rm -f tsconfig.tsbuildinfo`
Expected: PASS; the playground route has no component.

- [ ] **Step 5: Commit**

```bash
git add ui/src/components/rules/useSuppliedMessage.ts ui/src/components/rules/useSuppliedMessage.test.ts \
  ui/src/components/rules/BuildRuleMenu.tsx ui/src/components/rules/BuildRuleMenu.test.tsx \
  'ui/src/routes/brokers/$brokerId_.topics.$topic.tsx' 'ui/src/routes/brokers/$brokerId_.topics.$topic_.playground.tsx' \
  'ui/src/routes/topics/$topic_.matchers.$entityType.tsx' 'ui/src/routes/topics/$topic_.tagging.tsx' ui/src/routeTree.gen.ts
git commit -m "UI: retire the matcher playground; build rules from a peeked message in the editors

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task P2-10: End-to-end flows for tagging rules, indexed fields and the playground redirect; P2 docs

**Files:**
- Modify: `ui/e2e/matcher-editor.e2e.ts`
- Modify: `docs/metadata-index.md`, `CLAUDE.md`

**Interfaces:**
- Consumes: the P2 UI and the `setup`/`Mock` helpers of P1-25.
- Produces: nothing new.

- [ ] **Step 1: Append the P2 tests to `ui/e2e/matcher-editor.e2e.ts`**

```ts
async function setupTopicLevel(page: Page) {
  const mock = { previews: [] as any[], puts: [] as { url: string; body: any; ifMatch: string | null }[] }
  await page.route(`${API}/**`, route => route.fulfill({ json: [] }))
  await page.route(`${API}/v1/topics/feed`, route => route.fulfill({ json: { topic: 'feed', mode: 'general', paused: false, active: true } }))
  await page.route(`${API}/v1/topics/feed/matchers`, async route => {
    if (route.request().method() === 'PUT') {
      const body = route.request().postDataJSON()
      mock.puts.push({ url: route.request().url(), body, ifMatch: route.request().headers()['if-match'] ?? null })
      return route.fulfill({ json: body.map((r: any, i: number) => ({ topic: 'feed', ...r, id: r.id ?? 20 + i, ordinal: i, messageType: r.messageType ?? null })),
        headers: { ETag: '"t2"' } })
    }
    return route.fulfill({ json: [], headers: { ETag: '"t1"' } })
  })
  await page.route(`${API}/v1/topics/feed/index`, route => route.fulfill({ json: {
    enabled: true, stamp: 's', fields: [{ name: 'status', source: 'value', expression: '$.status', type: 'string' }],
    storedFields: [{ name: 'status', source: 'value', expression: '$.status', type: 'string' }], fieldsVersion: 'f1',
    entities: [], variantShredding: true,
  } }))
  await page.route(`${API}/v1/topics/feed/index/fields`, route => {
    const body = route.request().postDataJSON()
    mock.puts.push({ url: route.request().url(), body, ifMatch: route.request().headers()['if-match'] ?? null })
    return route.fulfill({ json: body, headers: { ETag: '"f2"' } })
  })
  await page.route(`${API}/v1/config/runtime`, route => route.fulfill({ json: {
    deployment: { index: { enabled: true, readEnabled: false, conflictCheck: 'all', conflictSampleEvery: 64, conflictWarnIntervalSeconds: 60,
      maxFieldsPerTopic: 16, maxMembers: 32 } }, domain: {},
  } }))
  await page.route(`${API}/v1/cassettes/topics/feed/fields**`, route => route.fulfill({ json: { fields: ['$.value.status', '$.value.code'] } }))
  await page.route(`${API}/v1/timeline/range**`, route => route.fulfill({ json: { from: iso(T), to: iso(T + 3_600_000) } }))
  await page.route(`${API}/v1/timeline/header-keys**`, route => route.fulfill({ json: { keys: [], sampled: 0 } }))
  await page.route(`${API}/v1/topics/feed/index/preview`, route => {
    const body = route.request().postDataJSON()
    mock.previews.push(body)
    const rules: any[] = body.messageTypes ?? []
    const firstKey = rules.findIndex(r => r.labelFrom === 'firstKey')
    const fields: any[] = body.fields ?? []
    const codeLong = fields.some(f => f.name === 'code' && f.type === 'long')
    return route.fulfill({ json: {
      stamp: 's', fieldSkips: {}, truncated: false, truncatedReason: null, indexEnabled: true, currentPlanUsable: true,
      conflictCheck: 'all', sampleId: 's-1', sampledFrom: 'general', sampledAt: iso(T), matcherHits: [],
      warnings: codeLong ? [{ field: 'fields.code', reason: "field 'code' is string on sibling topic other" }] : [],
      messages: ['marketSet', 'resultSet'].map((k, i) => ({
        partition: 0, offset: i + 1, timestamp: iso(T + i * 1000), entities: {}, matched: {}, fields: { status: 'LIVE' }, skipped: [],
        conflicts: [], indexFailed: false, stored: { messageType: null, entities: null }, storedIn: null,
        messageType: firstKey >= 0 ? k : null, messageTypeOrdinal: firstKey >= 0 ? firstKey : null, fieldIssues: {},
      })),
      typeHits: firstKey >= 0 ? [{ ordinal: firstKey, hits: 2 }] : [],
      suggestions: firstKey >= 0 ? [] : [{ source: 'value', expression: null, group: '(all)', groupSize: 2, present: 2, distinct: 2,
        agreesWith: null, nameHint: false, labelFrom: 'firstKey', purity: null, entropy: 1 }],
      suggestionsTruncated: false,
    } })
  })
  return mock
}

test.describe('tagging rules and indexed fields editors', () => {
  test('a firstKey suggestion becomes a rule; Save sends labelFrom with If-Match', async ({ page }) => {
    const mock = await setupTopicLevel(page)
    await page.goto('/topics/feed/tagging')
    await expect.poll(() => mock.previews[0]?.suggest).toEqual({ kind: 'messageType' })
    await page.getByRole('button', { name: 'Accept first object key' }).click()
    await expect.poll(() => mock.previews.at(-1)?.messageTypes).toEqual([{ messageType: null, labelFrom: 'firstKey', idSource: 'value', idExpression: null }])
    await expect(page.getByText('2 types found')).toBeVisible()
    await expect(page.getByText('marketSet · resultSet · 2 of 2')).toBeVisible()
    await page.getByLabel('New rule label from').selectOption('value')
    await page.getByLabel('New rule source').selectOption('header')
    await page.getByLabel('New rule expression').fill('__TypeId__')
    await page.getByLabel('New rule expression').press('Enter')
    await page.getByRole('button', { name: 'Save 2 rules' }).click()
    await page.getByRole('dialog', { name: 'Save 2 tagging rules for feed?' }).getByRole('button', { name: 'Save' }).click()
    await expect.poll(() => mock.puts.length).toBe(1)
    expect(mock.puts[0].ifMatch).toBe('"t1"')
    expect(mock.puts[0].body).toEqual([
      { labelFrom: 'firstKey', idSource: 'value', idExpression: null },
      { labelFrom: 'value', idSource: 'header', idExpression: '__TypeId__' },
    ])
  })

  test('a stored field keeps its type; a refused type blocks Save', async ({ page }) => {
    const mock = await setupTopicLevel(page)
    await page.goto('/topics/feed/index-fields')
    await page.getByRole('button', { name: 'Edit field status' }).click()
    await expect(page.getByLabel('Type')).toBeDisabled()
    await page.getByRole('button', { name: 'Cancel' }).click()
    await page.getByLabel('New field name').fill('code')
    await page.getByLabel('New field expression').fill('$.code')
    await page.getByLabel('New field type').selectOption('long')
    await page.getByRole('button', { name: 'Add' }).click()
    await expect(page.getByText("field 'code' is string on sibling topic other")).toBeVisible()
    await expect(page.getByRole('button', { name: 'Save 2 fields' })).toBeDisabled()
    await page.getByRole('button', { name: 'Delete field code' }).click()
    await page.getByLabel('New field name').fill('codeText')
    await page.getByLabel('New field expression').fill('$.code')
    await page.getByRole('button', { name: 'Add' }).click()
    await page.getByRole('button', { name: 'Save 2 fields' }).click()
    await expect.poll(() => mock.puts.length).toBe(1)
    expect(mock.puts[0].ifMatch).toBe('"f1"')
  })

  test('the old playground redirects to the tagging editor with the message', async ({ page }) => {
    const mock = await setupTopicLevel(page)
    await page.goto('/topics/feed/tagging')
    await page.evaluate(() => {
      window.history.pushState({ key: 'k', value: '{"marketSet":{}}', valueEncoding: 'utf8', headers: [] }, '', '/brokers/b1/topics/feed/playground')
      window.dispatchEvent(new PopStateEvent('popstate', { state: window.history.state }))
    })
    await expect(page).toHaveURL(/\/topics\/feed\/tagging\?data=message/)
    await expect.poll(() => mock.previews.at(-1)?.messages).toEqual([{ key: 'k', value: '{"marketSet":{}}', headers: [] }])
  })
})
```

- [ ] **Step 2: Run the e2e tests**

Run: `cd ui && pnpm exec playwright test e2e/matcher-editor.e2e.ts`
Expected: 8 passed.

- [ ] **Step 3: Docs**

Append to `docs/metadata-index.md` under "## Matcher editor (P2)":

```markdown
### Editors

- `/topics/{topic}/matchers/{type}` (P1): entity matchers of one pair. `/topics/{topic}/tagging`: tagging rules, with
  discriminator suggestions; picking a field adds a "label from value" rule. `/topics/{topic}/index-fields`: indexed
  fields; a stored field's type is locked (rename = delete + add, readers see a new field); preview warnings the write
  would refuse with `409` block Save on their row.
- The broker topic page's "Build a rule from this message…" opens an editor with the peeked message (`data=message`);
  a base64 value is sent when it is UTF-8, else only key and header rules can be tested on it. The old playground route
  redirects to the tagging editor for one release; `POST /v1/matchers/preview` stays, unused by the UI.
```

`CLAUDE.md` — replace the sentence added in P1-24a under "### Metadata Index" with: `The rule editors (\`/topics/{topic}/matchers/{type}\`, \`/topics/{topic}/tagging\`, \`/topics/{topic}/index-fields\`) preview a draft on POST …/index/preview (sampleId, compare, suggestions, messageTypes) and save with If-Match; docs/metadata-index.md "Matcher editor".`

- [ ] **Step 4: Final checks**

Run: `cd ui && pnpm vitest run && pnpm exec tsc -b; rm -f tsconfig.tsbuildinfo`
Expected: all UI tests pass, no type errors.

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -DskipITs`
Expected: BUILD SUCCESS.

Run: `git status --short`
Expected: only the files of this task modified (no `tsconfig.tsbuildinfo`, `test-results`, `playwright-report`, `package-lock.json`).

- [ ] **Step 5: Commit**

```bash
git add ui/e2e/matcher-editor.e2e.ts docs/metadata-index.md CLAUDE.md
git commit -m "UI e2e and docs: tagging and indexed-field editors, playground redirect

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

## Spec coverage

| Spec section (P1/P2 parts) | Tasks |
|---|---|
| Background, §17, §18.12 (P1/P2 rely only on what works today; ledger single-process) | P1-13, P1-14 (docs and release note), Global Constraints |
| §3.1 Where the editors live (routes, read-only `SourceCard` + "Edit matchers", `AddSourceModal` toast, topic "Entity sources", tagging and fields sections) | P1-24a (route), P1-24b (entry points), P2-7, P2-8 |
| §3.2 URL state (`view`, `data`, `from`/`to`, `sel`, `show`) and the `sessionStorage` draft | P1-16, P1-24a |
| §3.3 The old playground (menu, unrecorded topics, redirect, binary values) | P2-9, P2-10 |
| §4 Page layout (two columns, container query at 1100 px, header actions) | P1-21 (CSS), P1-24a |
| §5.1 Rule kinds | P1-16 (entity), P2-6 (tagging, fields) |
| §5.2 Draft state (reducer, dirty, Discard, leave guard, identity preservation) | P1-16, P1-21, P1-24a |
| §5.3 The list (drag with pragmatic-drag-and-drop, Alt+↑/↓, overflow menu, inline edit, add row) | P1-21 |
| §5.4 Validation (client layer, indexed server fields, preview warnings) | P1-16, P2-6, P1-12, P2-4, P1-24a (`serverIssues`), P2-8 (409 warnings block) |
| §5.5 What Save sends (full list; fields 503 `stamp-not-registered` vs other 503) | P1-4, P1-24a, P2-7, P2-8 |
| §5.6 Versions and `If-Match` (canonical JSON, GET/PUT/POST/PATCH/DELETE with in-lock versions, atomicity, `concurrent-write` 412, CORS, 412 dialog, stale session draft; amended) | P1-2, P1-3, P1-4, P2-1, P2-3, P1-23, P1-24a |
| §5.7 Permissions (401 read-only mode) | P1-18, P1-24a |
| §6.1 Pick a field (record fetch, value lines, headers, key, non-JSON, field type/name proposal) | P1-17, P1-22, P2-7 (`adaptPick`) |
| §6.2 Suggestions (id suggestions; discriminators) | P1-11, P1-22, P2-5, P2-7 |
| §6.3 Typing an expression (autocomplete incl. `entity_only` topics, header keys, Jayway beyond simple paths) | P1-17, P1-21, P1-16, P1-24a, P2-7 (`useTopicRuleSources`), P2-8 |
| §7.1 Data modes (Latest 500, Timeline window — shared `editorWindow` default, This message) | P1-18, P1-24a, P2-7, P2-8, P2-9 |
| §7.2 Endpoint extensions: `newest` without window, one row per position, `spread`, `windowTotal`, `sampleId`/410, `winners`, `compare`, `suggest`, entity-table sampling, supersede, executor API, `reason` | P1-1, P1-5, P1-6a, P1-6b, P1-7, P1-8, P1-9, P1-10, P1-11 |
| §7.2 (P2) `messageTypes`, `typeHits`, `fieldIssues`, `suggest {kind}` | P2-4, P2-5 |
| §7.3 Request lifecycle (debounce, latest wins, session header, stable sample, cache) | P1-18 |
| §7.4 Limits shown | P1-19, P1-24a |
| §7.5 Hits & misses view (lanes, renderer, optional props, coverage, messages table, per-rule stats) | P1-19, P1-20, P1-22, P1-24a |
| §7.6 By entity view | P1-19, P1-22, P1-24a |
| §7.7 Coverage summary (entity, tagging, fields table) | P1-19, P2-7, P2-8 |
| §7.8 Stored vs draft (compare; `erased` is P3) | P1-10, P1-19 |
| §7.9 Encodings (stored text notes) | P1-22, P2-9 |
| §7.10 Selected message verdict | P1-24a, P2-7, P2-8 |
| §8 Entity matcher editor (save summary, rename-only, general-mode banner, empty list) | P1-19, P1-24a |
| §9.1 Tagging model (table rebuild, evaluation, `firstKey`, API, deprecations, release note) | P2-1, P2-2, P2-3 |
| §9.2 Tagging editor | P2-7 |
| §10 Indexed fields editor (type lock, rename, warnings, timeline hint, index-off banner, caps counter) | P2-8 |
| §11.7 Erasure ledger (P1 writes: tables, keys, derived key, malformed key fails startup, ledger before locks, `erasure-not-recorded`, `node_capabilities` with reaping, cached `/health`) | P1-13, P1-14 |
| §11.8 Truncation watermark (time taken before the delete, written after it, `truncation-not-recorded`, per incarnation; type delete writes none) | P1-13, P1-14 |
| §11.9 `known_entities_rebuilds` (P1 write) | P1-13, P1-14 |
| §13 Accessibility (list roles, handle names, live region, aria-hidden canvas, tables, dialogs) | P1-21, P1-22, P1-23 |
| §14 Empty and error states (P1/P2 rows) | P1-24a, P2-8 |
| §15 API changes (P1, P2 rows); docs (`openapi.json`, `metadata-index.md`, `error-handling.md`, CLAUDE.md) | P1-1, P1-3, P1-4, P1-6b, P1-9, P1-14, P2-3, P2-4, P2-5, P2-10 |
| §16 Testing (P1/P2 items) | every task's Step 1; e2e P1-25, P2-10 |
| Out of scope | §11 except the P1 ledger writes (P3), `complete_from`, compare `erased`, "Re-route a window…", §12 (P4) |

## Self-review notes

- Placeholder scan: no "TBD"/"similar to"; where a task edits a large existing file it names the exact blocks to replace or
  delete and shows the replacement code; unused imports left by deletions are removed as the type check reports them.
- Type consistency: `IndexPreviewService` records grow in P1-6b (final P1 shapes), P2-4 (`messageTypes`, `messageType`,
  `messageTypeOrdinal`, `fieldIssues`, `typeHits`) and P2-5 (`Suggestion.labelFrom/purity/entropy`); every construction
  site of those records is updated in the task that grows them (`evaluate`, `compare`, `response`, `PreviewSuggester.ids`).
  `RuleEditorProps.lockedTypes` (P1-24a) is removed in P2-8; `adaptPick` is added in P2-7.
- Pre-flight review (`.superpowers/sdd/me-plan-preflight.md`) applied: user decisions 1–4 (spec §5.6, §7.1, §11.7, §16, §17
  amended in the same commit); P1-6 and P1-24 split into a/b; P1-12 updates the existing expectations; P1-9 test is
  deterministic (`waiters`), one sampling dispatch (`sampleWith`), capped session map; in-lock versions in P1-3/P1-4/P2-3;
  bound `stored_in`, validated type names, batched `even` fetch, strict byte cap, `DuckLakeManager.CATALOG_NAME`;
  `node_capabilities` reaping and `VARCHAR[]`; watermark time before the delete; cached `/health`; `erasure-not-recorded`;
  P2 release notes; strict tagging preview source and entry-level duplicate field; one `FieldType`; deterministic hook
  tests with an abort/stale-drop test; one `editorWindow` helper; `entity_only` autocomplete in the topic-level editors;
  dead `lib/matchers.ts` helpers removed.
- Known limit kept explicit: the indexed-field timeline hint is the local read rule only (the `/timeline/fields`
  confirmation with index reads on is not wired).

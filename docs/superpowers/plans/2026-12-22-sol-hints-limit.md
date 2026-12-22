# Field hints read a bounded number of files — design and plan

**Goal:** `GET …/sol-hints` stays fast on any lake, with or without a window, instead of timing out as files accumulate.

## Design

**Why.** The first hints statement opens every data file of the entity table that the window touches. Kafka-time ranges of
files overlap a lot, so even a window prunes little: in the measured lake 2,672 of 2,737 files fell in a 7-day window. The
time follows the number of files (local rustfs, no added latency, new process per run, 3 runs each):

| Newest files by `recorded_at` | First statement | Events found |
|---|---|---|
| 250 | 0.20 s | 4 of 7 |
| 500 | 0.37 s | 7 of 7 |
| 1,000 | 0.78 s | 7 of 7 |
| 2,000 | 1.66 s | 7 of 7 |
| all 2,737 | 2.4–2.7 s | 7 of 7 |

**Approaches.** A fixed time limit: rejected, it bounds time and not files. Counting files by Kafka time: rejected, ranges
overlap. **Picked: a cutoff on `recorded_at`**, the newest `recorded_at` of the N-th most recently recorded file that
overlaps the window. It comes from the catalog's file statistics, so finding it opens no file, and DuckLake prunes on it.

**Behaviour.**
- `joxette.sol.hints-max-files`, default 1000, `0` = no limit. Files at the cutoff's exact time are read too.
- At most N files in the window: nothing changes and no cutoff is reported.
- More: only messages with `recorded_at >= cutoff` are sampled; the answer has `recordedFrom` (absent otherwise).
- Added after the review: a file's time range can touch the window without a message in it (backfills, merged files), so the
  cutoff could hide the whole window. Fewer than 200 messages found with it = all files of the window are read after all,
  without `recordedFrom`; if that fails and some were found, those are the answer.
- The editor then says "Suggestions come from messages recorded since …" and flags no event as unknown.
- Embedded catalog only (its metadata tables are read by name). On Quack or PostgreSQL, or when the statistics can't be
  read, hints work without a limit, as before.

**Accepted.** Events not recorded recently aren't suggested. After old data is recorded again, "newest" means that data.
The limit counts files, not rows: 1,000 very large files are still a lot to read, and the 10 s timeout stays the backstop.

## Plan (test first, one commit per task)

1. **Server.** `HintsCutoff.find(executor, table, from, to, maxFiles, deadline)` → `Instant` or null; `SolHintsService` binds
   it in both halves of the pick statement; `SolHints.recordedFrom`; setting; OpenAPI. Tests in `SolHintsServiceTest`:
   more files than the limit, exactly the limit, `0`, files outside the window don't count, files with equal times never give
   an empty answer, inlined rows are still read, another entity type's files don't count, unreadable statistics.
2. **Editor.** `SolHints.recordedFrom?`, the line under the query, no unknown-event warnings while it is set. Tests in
   `sol-language.test.ts` and `StreamEditor.test.tsx`.
3. **Docs and measurement.** `docs/stream-timeline.md`, `CLAUDE.md`, `application.yml`, `docs/openapi.json`, the benchmark
   document; measure a generated lake with many event types, some rare. Full suites, then one review of the branch.

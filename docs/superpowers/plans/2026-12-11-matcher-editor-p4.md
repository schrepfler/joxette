# Matcher editor P4: `matcher:<type>` in the stream timeline

Spec: `docs/superpowers/specs/2026-12-09-matcher-editor-design.md` section 12. Server side exists (the dimension,
`GET /v1/timeline/matchers`, `/config/runtime` `deployment.index.{enabled,readEnabled}`); this is UI wiring only.

## Tasks (each test first)

1. Parsing (`streamUrlState.ts`, `api/streamTimeline.ts`): `LaneDimension` gains `matcher:${string}`; `parseDimension`
   accepts `matcher:<type>` (ENTITY_DIMENSION_TYPE); `parseFilter` splits `matcher:` keys like `entity:` and validates the
   value (`[0-9]{1,19}` or `(none)`, the server's MATCHER_ID rule). `matcherTypeOf`. Tests: streamUrlState.test.ts.
2. Picker (`streamSuggest.ts`, `StreamDimensionPicker.tsx`, `StreamToolbar.tsx`): `DimensionChoices.matcherTypes`,
   group "Matcher", label `Matcher · <type>`, free text `matcher:<type>` / `Matcher · <type>` accepted when offered or
   current. Add-filter text split knows `matcher:`. Tests: streamSuggest.test.ts, StreamDimensionPicker.test.tsx.
3. Labels (`api/streamTimeline.ts` `matchers()`, new `matcherLabels.tsx`): context `(dimension, value) => display`,
   `#?<id>` for unknown ids, `(none)` untouched. Query per (source topics, type), key `['stream','matchers',...]`,
   staleTime 60 s like `/fields`. Used by lane captions (StreamTimeline), legend entries, chips, side-panel trace,
   value suggestions. Tests: matcherLabels.test.ts(x), StreamLegend/Toolbar tests.
4. Offering (`StreamTimeline.tsx`): matcher types offered only for topics sources and when `/config/runtime` reports
   both `index.enabled` and `index.readEnabled` (hook `useIndexReads`). A saved URL with the dimension still loads.
5. Editor link (`EntityPreview.tsx` / `PreviewLanes.tsx`): "Open in timeline by matcher" to
   `/timeline?source=topics:<t>&lanesBy=matcher:<type>`, shown only when reads are on.
6. Playwright (`ui/e2e/stream-timeline.e2e.ts`, `matcher-editor.e2e.ts`) with mocked API: picker offers the dimension
   only with reads on; lanes show labels; saved URL with reads off still loads.
7. Docs: `docs/stream-timeline.md` (UI), spec section 12 status.

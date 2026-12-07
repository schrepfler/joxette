# Stream timeline: header key autocomplete and searchable pickers

Date: 2026-12-07. Builds on sub-project 1b (grouping), `docs/superpowers/specs/2026-12-06-stream-timeline-grouping-design.md`.

## Goal

Choosing a header as a lane or colour dimension should offer the header keys actually present, and the timeline's plain dropdowns should become search-as-you-type pickers where a list can be long.

## 1. `GET /v1/timeline/header-keys`

Parameters: exactly one of `topics=`, `entity=<type>:<id>`, `entityType=<type>` (same parsing, validation, 400/404 and `entity_only` handling as the other timeline endpoints), `from`, `to` (required, as for `/fields`), `q` (optional), `limit` (default 20, 1..50).

- **No `q`:** the newest 2000 rows of the window (same sample rule and ordering as `/timeline/fields`) are read. Every header key found is counted once per row it appears in. Returns the top `limit` keys by count, then key.
- **With `q`:** every row of the window is scanned. Keys are matched with `key ILIKE '%' || ? || '%' ESCAPE '\'`, where `q` has `\`, `%` and `_` escaped so it is matched literally. `q` is bound as a parameter, at most 128 characters (400 beyond). Returns the top `limit` matching keys by count, then key.
- Response: `{ "keys": [{ "key": "status-code", "present": 0.98, "distinct": 3, "sampleValues": ["200", "404"] }], "sampled": 2000 }`.
  - `present` is the share of the rows read that carry the key.
  - `distinct` is the number of distinct values among them, capped at 1000.
  - `sampleValues` holds up to 5 distinct values of at most 128 characters each; longer values are counted but not listed.
  - `sampled` is the number of rows read: the sample size without `q`, the rows scanned with `q`.
  - A key repeated within one row counts once for `present`; all of its values count toward `distinct`.
- Runs on the main `StreamQueryExecutor` (10 s budget, 503 `ERR_UPSTREAM_UNAVAILABLE` on timeout). Every request value is a bound parameter; SQL identifiers only come from validated names.
- Documented in `docs/stream-timeline.md`, the CLAUDE.md timeline table, and `docs/openapi.json` (regenerated; additions only).

## 2. One search box for Lanes and Colour

`DimensionPicker`'s `<select>` plus its header/JSON inputs become one `StreamCombobox`.

- **Shown value:** the current dimension's label: `Topic`, `Partition`, `Message type`, `Entity · <type>`, `Header · <key>`, `JSON · <path>`, or `None` for an unset colour.
- **Options while typing,** grouped and filtered by a case-insensitive "contains" match on the typed text:
  - **Basic:** Topic, Partition, Message type, plus None for Colour. `key` is a filter key only (`key:<value>` chips and Find by key): the server rejects it as a lane or colour, so it is neither offered nor shown here.
  - **Entity:** `entity:<type>` for the routed entity types, with the existing restriction that while lanes are `entity:X`, Colour offers only `entity:X`.
  - **JSON paths:** from the already-loaded `/fields` response, available at once, with `present` as a percentage and `distinct`.
  - **Headers:** from `/timeline/header-keys`. An empty box shows the top 20; typed text is sent as `q` after the 200 ms debounce. Each option shows `present` and `distinct`. Requests are cached per source, window and text, scoped as other suggestion queries are.
- **Committing:** picking an option, or pressing Enter on free text, commits the dimension.
  - **Free text accepted:** `header:<key>`, `json:<path>`, a bare `$…` path (read as `json:`), and the basic names.
  - **Checks:** text goes through `parseDimension`, so it's validated as today.
  - **Invalid text:** it sets `aria-invalid` and is not committed; blur restores the shown value.
- **Unchanged:**
  - Escape, arrow keys and the ARIA combobox pattern behave as `StreamCombobox` does today.
  - The picker follows the URL when the dimension changes elsewhere (M7).
  - Remembered grouping and the lanes/colour rules from 1b are kept.

## 3. Other pickers

- **Entity type selects become comboboxes** with a case-insensitive "contains" filter over the entity type list. There are three:
  - the source picker's Entity type;
  - the "every entity of a type" row;
  - Find's "Entity type for find".

  Existing behaviour is kept: changing the type clears the entity id, and a type already in use is listed even when the list does not contain it.
- **Source picker topic list:** a filter input at the top, a case-insensitive "contains" match on the topic name. The checked/unchecked toggling, the 20-topic cap and the exclusion of `entity_only` topics are unchanged. The input takes focus when the list opens, and arrow keys move from it into the list.
- **"New filter mode" (dim/hide):** a two-button toggle, implemented as a pair of `aria-pressed` buttons.
- **"Find by":** stays a `<select>`, because it has four fixed choices.

## 4. Testing

- **Backend:**
  - service tests on real DuckDB for:
    - the top keys with no `q`;
    - the case-insensitive search;
    - literal `%` and `_` in `q`;
    - `limit` bounds;
    - `q` over 128 characters returning 400;
    - all three source kinds, including an `entity_only` topic through `entityType`;
  - a `StreamSql` test that values are bound;
  - a controller test.
- **UI unit tests** for:
  - the grouped options and filtering;
  - free-text commit and rejection;
  - the Colour restriction;
  - the header query being debounced and scoped;
  - the entity type comboboxes;
  - the topic filter;
  - the dim/hide toggle.
- **E2e:** a header key is picked from the Lanes box and density is requested with `lanesBy=header:<key>`. The e2e mock must enforce the new endpoint's parameters.

## Out of scope

Header *value* search is unchanged (already served by `/timeline/values` for a `header:<key>` dimension). No change to how dimensions are stored in the URL.

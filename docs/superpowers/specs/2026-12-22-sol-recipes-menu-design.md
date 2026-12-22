# Recipes in the stream editor's menus — design

Phase 5 item 5.4 of `2026-12-21-sol-replay-stream-editor-design.md`, with the field filter of 5.2.

## Why

A click on a step, event or entity in the preview should offer the common ways to shape a replay, without writing SOL. The
server has stored recipes since phase 2 (`/sol-recipes`), but no menu shows them, and most of its built-ins repeat what the
menus and the Timing panel already do.

**Goals:** five useful recipes where they apply, with blanks filled from the click and the field hints; the effect visible before
the query changes; people can save their own. **Non-goals:** controls inside the open menu (5.1), recipes in the Paths menu and
the sequence model panel, sharing between installations, timeline editing (5.6). **It fails if** a recipe silently writes SOL
that does nothing, breaks the tags other lines use, or repeats an item the menu already has.

Everything is worded for any entity type. Built-ins never name an entity type, event or field.

## Approaches

- **A. A "Recipes" group in the menu; blanks open a small form.** Chosen by the user. Works like the Timing panel.
- B. Fields inside the open menu: one click less, but typing and picking suggestions in a menu is awkward, above all by keyboard.
- C. A recipe list beside the query: simplest, but doesn't know what was clicked, so every blank is filled by hand.

## The built-in recipes

| Id | Label | Offered on | Template |
|---|---|---|---|
| `builtin-keep-where` | Keep only entities where… | an event or bar of a step | `filter {{target:tag}}[0].{{field:field}} {{is:operator}} {{value:value}}` |
| `builtin-start-at` | Start at A | same | `replace before({{target:tag}}) with null` |
| `builtin-stop-after` | Stop after A | same | `replace after({{target:tag}}) with null` |
| `builtin-duration` | Keep only slow or fast matches… | same | `filter duration({{from:tag}}, {{target:tag}}) {{is:operator}} {{limit:duration}}` |
| `builtin-remove-repeats` | Remove repeats of x | any event | `collapse {{event:event}}` |

Every recipe is appended to the query.

- `builtin-cap-pauses`, `builtin-fixed-wait` and `builtin-remove-events` are removed: the Timing panel and "Remove … events" do
  this. `builtin-split-on-gap` is removed too (decided by the user): it changes only the Table, not the replay, and later clicks
  on steps stop working. It stays in the SOL query panel's dropdown. No UI used these ids; an API client that did gets a 404.
- **Start at / Stop after** use the matched occurrence (the first) and keep a repeated step's whole run. They leave an entity
  that doesn't match the pattern whole; one that matched while the (optional) step took no event is cut at the position the
  step would have had. With `filter MATCHED`, entities that don't match aren't replayed anyway. They don't change the waits
  between the events that remain.
- **Slow or fast** measures from the first event of `from` to the first event of the clicked step, as `duration` does today.
  `from` offers only steps before the clicked one, so the recipe is disabled on the first step.
- **Keep only / slow or fast** also drop an entity whose optional step took no event. The effect line shows it.

## SOL additions

1. **`collapse x`** (chosen by the user over making `match split` keep its tags): of every run of consecutive `x` events, keeps
   the first and removes the rest. The name may be quoted (`collapse 'orders.events'`). Case and matching as in a pattern. Tags
   and element spans stay on their events: a tag that loses some shrinks, one that loses all is empty, like after `replace X
   with null`. The clock is kept: the next remaining event waits for the removed ones. After `match split` it works within each
   piece. `matched` doesn't change. It is Joxette's own operation, not part of Motif's SOL, and the specification says so. An event,
   tag or field named `collapse` keeps working wherever it does today.
2. **`before(Tag)`**: the events before the tag's first event. Everything `after(Tag)` allows and forbids holds for it too: in
   expressions, as a `set` target, in `replace`; empty at the start of the sequence; missing when the tag is missing; never kept
   as a tag; in completion wherever `after` is.
3. **`replace A with A[-1]`**: in a replacement, a tag reference may have an index (`A[0]`, `A[-1]`) or a slice (`A[1:]`). One
   outside the tag gives no events there. `B(@A[0])` works the same. It fails to parse today, so no saved query changes. It works
   after a plain `match`; `match split` still leaves no tags on its pieces.

**The SOL query panel's dropdown.** Three of its recipes don't work: removing repeats becomes `collapse event_name`; splitting on a
time gap becomes `match split E()` with `if SUFFIX[0].dt > 30min` (a piece ends with its match, so the match has to be the last
event before the gap, not the first after it); counting becomes `combine count = if('event_name' in SEQ.name, SEQ.split_count, 0)`
(without the `if`, an absent event leaves a list of nulls). Every recipe
there gets a test that it does what its description says. The specification's examples of the same three are corrected, and so is
its description of `duration(tag1, tag2)`: it ends at tag2's first event, not its last.

## Placeholders

`{{name:type}}` as today. Types and how the form fills them:

| Type | Filled with |
|---|---|
| `tag` | `target` is the clicked step, which is given a name when it has none (as Timing does). Any other is a choice of the steps before the clicked one in the last `match`, and starts as the first |
| `event` | the clicked event |
| `field` (new) | text with suggestions from the hints for the step's events, nested and `ix_` fields included |
| `operator` (new) | `=`, `!=`, `>`, `>=`, `<`, `<=`; starts as `=`, or `>` before a duration |
| `value` (new) | text with the field's common values. Written as number or boolean when the hints say the field is one, else quoted |
| `duration`, `number`, `string` | an input, checked as in the Timing and Parameters panels |

Validation substitutes samples for the new types. Nothing else in the API or the `sol_recipes` table changes.

## In the editor

**Menu.** A third group "Recipes" after View and SOL: built-ins in the table's order, then saved ones by name, marked *saved*. A
recipe that can't apply is shown disabled with the reason, like other items: no position in the query, stale preview, no step
before this one, or tags that a later `match split`, `match` or `combine` removed. Events in a gap, the prefix or the suffix
have no step of their own, so only recipes that need no step are offered there. While recipes load or when loading fails, the
group shows the reason and the rest of the menu works.

**Without blanks** (Start at, Stop after, Remove repeats) the item shows its SOL and adds it at once, as one undo step.

**With blanks** a form opens where the Timing panel does:

```
┌ Keep only entities where ────────────┐
│ field [ plan ▾ ]  is [ = ▾ ] [ pro ▾ ]│
│ filter B[0].plan = 'pro'             │
│ 53 of the first 100 entities stay    │
│               [Cancel]  [Add]        │
└──────────────────────────────────────┘
```

- The query changes only on Add (or Enter). Escape and Cancel leave it as it was. Add is off while a blank is empty or wrong.
- The effect line runs the candidate query with the preview's debounce, window, parameters and cancellation. It counts entities
  that still have events at the end. No answer has that number today: *matched* ignores later filters, and `sol-groups` skips a
  trailing `filter MATCHED` and counts emptied sequences. So the `sol-groups` answer gets `remaining`: scanned entities with at
  least one event after the whole query, every filter applied. A failed or slow count never blocks Add.
- The form follows its step when the query changes and closes when the step is gone, as Timing does.

**Save as recipe…** After a menu, Timing or recipe edit that added whole lines, a "Save as recipe…" button appears under the query
until the text changes again. Its dialog asks for a name and shows the resulting template. Every step in those lines becomes a
blank, because a step's name means nothing in another query; the clicked one is `target`. The clicked event is a blank by default;
durations, numbers, texts and fields can be. The recipe is offered on what the edit was made on. Not offered: edits inside the
pattern, which only make sense for that query, and edits that also declared a parameter, since that line belongs at the top. The
id is made from the name.

**Managing.** "Manage recipes…" at the end of the group opens a list of saved recipes with Rename and Delete (Delete asks first).
Built-ins aren't listed. Saved recipes belong to the installation, not to a person, and the dialog says so.

## Constraints

- Saving, renaming and deleting need `X-API-Key` when one is configured; errors show in the dialog.
- `sol` stays free of dependencies. Every template the UI can write is parsed by `EditorTemplatesTest`.
- Tests first; e2e with a mocked backend for one recipe with blanks, one without, and save, use, delete.

## Left to the builder

File layout, exact wording of errors, and the placement of the shared form pieces. Suggested order: SOL additions with the
dropdown repair, server (recipes, `remaining`), menu and form, saving and managing.

// Recipes (`GET /sol-recipes`) as menu items: which ones a click offers, why one can't apply, and the lines it
// appends to the query. Pure, like elementMenus.ts.
import type { SolRecipe } from '../../api/client'
import {
  isStale, NO_POSITION_REASON, NOOP, previewOf, STALE_REASON, type MenuContext, type MenuItem, type RecipeClick,
} from './menuShared'
import {
  appendLine, boundName, eventTextStart, isName, isRefusal, nameElement, patternEvent, patternRange, patternsOf, scanSol,
  solString, statements, stepName, suggestedGroupName, unquoted, type ElementRef, type PatternEl, type Refusal,
  type SolEdit, type Statement, type TextChange,
} from './solEdits'

/** A `{{name:type}}` blank of a template, as SolRecipe.java reads it. */
export const PLACEHOLDER = /\{\{\s*([A-Za-z_]\w*)\s*:\s*([A-Za-z]+)\s*\}\}/g

type Target = ElementRef | 'PREFIX' | 'SUFFIX'

export type { RecipeClick }
/** A tag blank holds an element; every other blank holds SOL text, except `event`, which holds the event's name. */
export type Fill = Record<string, Target | string>

type Placeholder = SolRecipe['placeholders'][number]

/** The blank the clicked step fills. */
const isTarget = (p: Placeholder) => p.type === 'tag' && p.name === 'target'

/** The blanks the click doesn't fill. */
export function blanks(recipe: SolRecipe): SolRecipe['placeholders'] {
  return recipe.placeholders.filter((p) => p.type !== 'event' && !isTarget(p))
}

const holds = (pe: PatternEl, el: ElementRef) => pe.start === el.sourceStart && pe.end === el.sourceEnd

/** The named or bare events before `el` in its pattern; before SUFFIX, all of the last pattern's. */
export function stepsBefore(query: string, el: Target): ElementRef[] {
  if (el === 'PREFIX') return []
  const patterns = patternsOf(query).filter((p) => p.length > 0)
  const pattern = el === 'SUFFIX' ? patterns.at(-1) : patterns.find((p) => p.some((pe) => holds(pe, el)))
  if (!pattern) return []
  const end = el === 'SUFFIX' ? pattern.length : pattern.findIndex((pe) => holds(pe, el))
  return pattern.slice(0, end).flatMap((pe): ElementRef[] => {
    const label = stepName(pe)
    return label === null ? [] : [{ kind: 'tag', label, sourceStart: pe.start, sourceEnd: pe.end }]
  })
}

/** The built-ins whose label says what was clicked. */
const STEP_LABELS: Record<string, string> = { 'builtin-start-at': 'Start at', 'builtin-stop-after': 'Stop after' }

/** The name the user sees for a target: the tag, or the event's name for a bare one. */
function targetLabel(query: string, target: Target): string | null {
  if (typeof target === 'string') return target
  const pe = patternsOf(query).flat().find((e) => holds(e, target))
  return pe ? stepName(pe) : target.label
}

export function recipeLabel(recipe: SolRecipe, query: string, click: RecipeClick): string {
  if (recipe.id === 'builtin-remove-repeats' && click.event !== null) return `Remove repeats of ${click.event}`
  const verb = STEP_LABELS[recipe.id]
  const step = verb && click.target !== null ? targetLabel(query, click.target) : null
  return step === null ? recipe.name : `${verb} ${step}`
}

const isSplit = (st: Statement) => st.keyword === 'match' && st.toks[1]?.text === 'split'

/** Whether another element of `el`'s pattern goes by `name`, so that the name may not mean `el`. */
function isShared(query: string, el: ElementRef, name: string, renamed: ReadonlyMap<number, string>): boolean {
  const pattern = patternsOf(query).find((p) => p.some((pe) => holds(pe, el)))
  return !!pattern?.some((pe) => !holds(pe, el) && (renamed.get(pe.start) ?? boundName(pe)) === name)
}

const sharedReason = (name: string) => `Another step is also named ${name}; rename one first`

/** Why the clicked step itself can't be referred to by its name. */
function unnameable(query: string, target: Target): string | null {
  if (typeof target === 'string') return null
  const pe = patternsOf(query).flat().find((e) => holds(e, target))
  if (!pe) return null
  if (pe.toks[0].text === '(') return `Give this group a name first: ${suggestedGroupName(query)}${pe.text}`
  // a bare event gets a name of its own, a tag may already be another step's
  const tag = pe.toks[1]?.text === '(' ? boundName(pe) : null
  return tag !== null && isShared(query, target, tag, new Map()) ? sharedReason(tag) : null
}

/** Why the step `target` can't be referred to by a line appended to the query. */
function lostStep(query: string, target: Target): string | null {
  const sts = statements(query, scanSol(query))
  // the last `match` with the step; PREFIX and SUFFIX are the last one's
  const at = sts.reduce((found, st, i) => (st.keyword === 'match' && (typeof target === 'string'
    || (st.toks[0].start <= target.sourceStart && target.sourceStart < st.toks.at(-1)!.end)) ? i : found), -1)
  if (at < 0) return NO_POSITION_REASON
  if (isSplit(sts[at])) return 'match split leaves no steps to use'
  const later = sts.slice(at + 1).find((st) => st.keyword === 'match' || st.keyword === 'combine')
  if (later) return `A later ${isSplit(later) ? 'match split' : later.keyword} removes this step`
  // the tags of a later match are one piece's, applied to every piece
  const joins = sts.slice(0, at).filter((st) => isSplit(st) || st.keyword === 'combine')
  return joins.length > 0 && isSplit(joins.at(-1)!) ? 'The pieces of match split have no steps of their own' : null
}

/**
 * Whether a `match split` cuts before every `event`: its pattern is one element that takes exactly one event, `event`
 * or one of its alternatives, and has no condition.
 */
function splitsAtEvery(st: Statement, event: string): boolean {
  const [from, to] = patternRange(st)
  if (to < st.toks.length) return false
  let toks = st.toks.slice(from, to)
  // alone and unquoted they are the anchors, not events
  if (toks.length === 1 && (toks[0].text === 'start' || toks[0].text === 'end')) return false
  if (isName(toks[0]) && toks[1]?.text === '(') toks = toks.slice(1)
  if (toks[0]?.text === '(' && toks.at(-1)!.text === ')') toks = toks.slice(1, -1)
  const alternatives = toks.length % 2 === 1 && toks.every((t, i) => (i % 2 === 0 ? isName(t) : t.text === '|'))
  return alternatives && toks.some((t, i) => i % 2 === 0 && unquoted(t) === event)
}

/**
 * Whether no two `event`s can follow each other within one piece of a `match split`, which is as far as `collapse`
 * looks: a split cut before every one, and nothing since has joined the pieces or put events in.
 */
function aloneInPieces(query: string, event: string): boolean {
  let alone = false
  for (const st of statements(query, scanSol(query))) {
    if (isSplit(st)) alone ||= splitsAtEvery(st, event)
    else if (st.keyword === 'combine') alone = false
    // `replace <tag> with null` only removes
    else if (st.keyword === 'replace' && st.toks[st.toks.findIndex((t) => t.text === 'with') + 1]?.text !== 'null') alone = false
  }
  return alone
}

/** A template that only removes the repeats of the clicked event. */
const COLLAPSE_EVENT = /^\s*collapse\s+\{\{\s*\w+\s*:\s*event\s*\}\}\s*$/

/** Whether the recipe refers to steps, whose place in the query it then needs. */
export const namesSteps = (recipe: SolRecipe): boolean => recipe.placeholders.some((p) => p.type === 'tag')

export function whyNot(recipe: SolRecipe, ctx: Pick<MenuContext, 'query' | 'resultQuery'>, click: RecipeClick): string | null {
  const tags = recipe.placeholders.filter((p) => p.type === 'tag')
  if (tags.length > 0) {
    if (isStale(ctx)) return STALE_REASON
    if (click.target === null) return NO_POSITION_REASON
    const unnamed = unnameable(ctx.query, click.target)
    if (unnamed !== null) return unnamed
    if (tags.some((p) => !isTarget(p)) && stepsBefore(ctx.query, click.target).length === 0) return 'No step before this one'
    const lost = lostStep(ctx.query, click.target)
    if (lost !== null) return lost
  }
  if (click.event !== null && COLLAPSE_EVENT.test(recipe.template) && aloneInPieces(ctx.query, click.event)) {
    return `Every ${click.event} ends its own piece of match split, so there are no repeats`
  }
  // a `param` line belongs at the top of a query, recipes are appended
  return statements(recipe.template, scanSol(recipe.template)).some((st) => st.keyword === 'param')
    ? 'This recipe declares a parameter' : null
}

/** Why an open form can't add to `query`: the menu's reason, or that of a step chosen in a tag blank. */
export function formReason(recipe: SolRecipe, query: string, click: RecipeClick, chosen: ElementRef[]): string | null {
  const reason = whyNot(recipe, { query, resultQuery: query }, click)
  return reason ?? chosen.map((el) => lostStep(query, el)).find((r) => r !== null) ?? null
}

/** The recipe's lines, appended to the query, naming the steps they refer to. */
export function fillRecipe(query: string, recipe: SolRecipe, click: RecipeClick, fill: Fill): SolEdit | Refusal {
  const given = (p: Placeholder): Target | string | null =>
    fill[p.name] ?? (isTarget(p) ? click.target : p.type === 'event' ? click.event : null)
  const empty = recipe.placeholders.find((p) => given(p) === null)
  if (empty) return { refused: `Fill in ${empty.name}` }

  // every step is named in one edit, from last to first, so that none takes another's name
  const steps = new Map<number, ElementRef>()
  for (const p of recipe.placeholders) {
    const value = given(p)!
    if (p.type === 'tag' && typeof value !== 'string') steps.set(value.sourceStart, value)
  }
  const names = new Map<number, string>()
  const changes: TextChange[] = []
  for (const el of [...steps.values()].sort((a, b) => b.sourceStart - a.sourceStart)) {
    const named = nameElement(query, el, names.values())
    if (isRefusal(named)) return named
    names.set(el.sourceStart, named.tag!)
    changes.push(...named.changes)
  }
  for (const el of steps.values()) {
    const name = names.get(el.sourceStart)!
    if (isShared(query, el, name, names)) return { refused: sharedReason(name) }
  }

  const byName = new Map(recipe.placeholders.map((p) => [p.name, p]))
  let lines = ''
  let at = 0
  for (const m of recipe.template.matchAll(PLACEHOLDER)) {
    const p = byName.get(m[1])!
    const value = given(p)!
    lines += recipe.template.slice(at, m.index)
    at = m.index + m[0].length
    if (typeof value !== 'string') lines += names.get(value.sourceStart)!
    else if (p.type !== 'event') lines += value
    // an event's name in a pattern or after `collapse`, else a text
    else lines += eventTextStart(lines, lines.length) === null ? solString(value) : patternEvent(value)
  }
  lines += recipe.template.slice(at)

  const target = typeof click.target === 'string' ? click.target : click.target && names.get(click.target.sourceStart)
  return {
    changes: [...changes.sort((a, b) => a.from - b.from), appendLine(query, lines.trim())],
    ...(target ? { tag: target } : {}),
  }
}

/** Whether a recipe is listed for what was clicked (it may still be disabled, see `whyNot`). */
function offered(recipe: SolRecipe, { place, event }: RecipeClick): boolean {
  if (event === null && recipe.placeholders.some((p) => p.type === 'event')) return false
  if (event === null) return recipe.appliesTo.includes(place)
  if (place === 'tag') return recipe.appliesTo.includes('tag') || recipe.appliesTo.includes('chip')
  // an event of a gap, the prefix or the suffix has no step of its own
  return recipe.appliesTo.includes('chip') && !recipe.placeholders.some((p) => p.type === 'tag')
}

const off = (id: string, label: string, disabledReason: string): MenuItem =>
  ({ id, label, group: 'recipe', disabledReason, action: NOOP })

function recipeItem(recipe: SolRecipe, ctx: MenuContext, click: RecipeClick): MenuItem {
  const id = `recipe-${recipe.id}`
  const label = recipeLabel(recipe, ctx.query, click)
  const saved = recipe.builtIn ? {} : { saved: true }
  const reason = whyNot(recipe, ctx, click)
  if (reason !== null) return { ...off(id, label, reason), ...saved }
  if (blanks(recipe).length > 0) return { id, label, group: 'recipe', ...saved, action: { type: 'recipe', recipe, click } }
  const edit = fillRecipe(ctx.query, recipe, click, {})
  if (isRefusal(edit)) return { ...off(id, label, edit.refused), ...saved }
  return { id, label, group: 'recipe', ...saved, preview: previewOf(ctx.query, edit), action: { type: 'edit', edit, click } }
}

/** The "Recipes" group: built-ins as the server lists them, saved ones by name, then "Manage recipes…". */
export function recipeItems(recipes: SolRecipe[] | 'loading' | 'failed', ctx: MenuContext, click: RecipeClick): MenuItem[] {
  if (recipes === 'loading') return [off('recipes-loading', 'Loading recipes…', 'Loading recipes…')]
  if (recipes === 'failed') return [off('recipes-failed', "Recipes couldn't be loaded", "Recipes couldn't be loaded")]
  const saved = recipes.filter((r) => !r.builtIn).sort((a, b) => a.name.localeCompare(b.name))
  const items = [...recipes.filter((r) => r.builtIn), ...saved]
    .filter((r) => offered(r, click))
    .map((r) => recipeItem(r, ctx, click))
  if (saved.length > 0) {
    items.push({ id: 'manage-recipes', label: 'Manage recipes…', group: 'recipe', action: { type: 'manage-recipes' } })
  }
  return items
}

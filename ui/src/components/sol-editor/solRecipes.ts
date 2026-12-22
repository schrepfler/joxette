// Recipes (`GET /sol-recipes`) as menu items: which ones a click offers, why one can't apply, and the lines it
// appends to the query. Pure, like elementMenus.ts.
import type { SolRecipe } from '../../api/client'
import { isStale, NOOP, NO_POSITION_REASON, previewOf, STALE_REASON, type MenuContext, type MenuItem } from './elementMenus'
import {
  appendLine, eventTextStart, isRefusal, nameElement, patternEvent, patternsOf, scanSol, solString, statements, stepName,
  type ElementRef, type PatternEl, type Refusal, type SolEdit, type Statement, type TextChange,
} from './solEdits'

/** A `{{name:type}}` blank of a template, as SolRecipe.java reads it. */
export const PLACEHOLDER = /\{\{\s*([A-Za-z_]\w*)\s*:\s*([A-Za-z]+)\s*\}\}/g

type Target = ElementRef | 'PREFIX' | 'SUFFIX'

/** What was clicked: the step (or PREFIX / SUFFIX), and the event of a chip. */
export interface RecipeClick { place: 'tag' | 'gap' | 'prefix' | 'suffix' | 'row'; target: Target | null; event: string | null }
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

/** Why the step `target` can't be referred to by a line appended to the query. */
function lostStep(query: string, target: Target): string | null {
  const sts = statements(query, scanSol(query))
  // the last `match` with the step; PREFIX and SUFFIX are the last one's
  const at = sts.reduce((found, st, i) => (st.keyword === 'match' && (typeof target === 'string'
    || (st.toks[0].start <= target.sourceStart && target.sourceStart < st.toks.at(-1)!.end)) ? i : found), -1)
  if (at < 0) return NO_POSITION_REASON
  if (isSplit(sts[at])) return '`match split` leaves no steps to use'
  const later = sts.slice(at + 1).find((st) => st.keyword === 'match' || st.keyword === 'combine')
  if (later) return `A later \`${isSplit(later) ? 'match split' : later.keyword}\` removes this step`
  // the tags of a later match are one piece's, applied to every piece
  const joins = sts.slice(0, at).filter((st) => isSplit(st) || st.keyword === 'combine')
  return joins.length > 0 && isSplit(joins.at(-1)!) ? 'The pieces of `match split` have no steps of their own' : null
}

export function whyNot(recipe: SolRecipe, ctx: MenuContext, click: RecipeClick): string | null {
  const tags = recipe.placeholders.filter((p) => p.type === 'tag')
  if (tags.length > 0) {
    if (isStale(ctx)) return STALE_REASON
    if (click.target === null) return NO_POSITION_REASON
    if (tags.some((p) => !isTarget(p)) && stepsBefore(ctx.query, click.target).length === 0) return 'No step before this one'
    const lost = lostStep(ctx.query, click.target)
    if (lost !== null) return lost
  }
  // a `param` line belongs at the top of a query, recipes are appended
  return statements(recipe.template, scanSol(recipe.template)).some((st) => st.keyword === 'param')
    ? 'This recipe declares a parameter' : null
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
  return { id, label, group: 'recipe', ...saved, preview: previewOf(ctx.query, edit), action: { type: 'edit', edit } }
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

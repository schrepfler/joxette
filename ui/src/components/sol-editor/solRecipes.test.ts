import { describe, expect, it } from 'vitest'
import type { SolBatchResult } from '../../api/client'
import { STALE_REASON, NO_POSITION_REASON, type MenuContext } from './elementMenus'
import { isRefusal, nameElement, patternsOf, renameTag, type ElementRef, type Refusal, type SolEdit } from './solEdits'
import { blanks, fillRecipe, recipeItems, recipeLabel, stepsBefore, whyNot, type Fill, type RecipeClick } from './solRecipes'
import { builtInRecipes, savedRecipe } from './testFixtures'

const apply = (query: string, edit: SolEdit | Refusal): string => {
  if (isRefusal(edit)) throw new Error(edit.refused)
  return [...edit.changes].sort((a, b) => b.from - a.from)
    .reduce((t, c) => t.slice(0, c.from) + c.insert + t.slice(c.to), query)
}

/** The `nth` pattern element written `text`. */
function ref(query: string, text: string, nth = 0): ElementRef {
  const pe = patternsOf(query).flat().filter((e) => e.text === text)[nth]
  if (!pe) throw new Error(`no element ${text} in ${query}`)
  return { kind: text.includes('*') ? 'gap' : 'tag', label: null, sourceStart: pe.start, sourceEnd: pe.end }
}

const click = (target: RecipeClick['target'], over: Partial<RecipeClick> = {}): RecipeClick =>
  ({ place: 'tag', target, event: null, ...over })

const ctx = (query: string, over: Partial<MenuContext> = {}): MenuContext =>
  ({ query, resultQuery: query, result: {} as SolBatchResult, entityType: 'account', ...over })

const builtIn = (id: string) => builtInRecipes().find((r) => r.id === `builtin-${id}`)!

describe('fillRecipe', () => {
  it.each([
    ['match A(a) >> * >> B(b)', 'B(b)', 'start-at', 'match A(a) >> * >> B(b)\nreplace before(B) with null'],
    ['match A(a) >> * >> b', 'b', 'start-at', 'match A(a) >> * >> B(b)\nreplace before(B) with null'],
    ['match A(a) >> * >> b', 'b', 'stop-after', 'match A(a) >> * >> B(b)\nreplace after(B) with null'],
    ['match a >> * >> b+ >> c', 'b+', 'start-at', 'match a >> * >> B(b)+ >> c\nreplace before(B) with null'],
    ["match a >> * >> 'orders.events'", "'orders.events'", 'stop-after',
      "match a >> * >> Orders_events('orders.events')\nreplace after(Orders_events) with null"],
  ])('%s, clicking %s: %s', (query, step, id, expected) => {
    expect(apply(query, fillRecipe(query, builtIn(id), click(ref(query, step)), {}))).toBe(expected)
  })

  it('names two bare steps of one event differently and uses each on its step', () => {
    const q = 'match a >> * >> a'
    const edit = fillRecipe(q, builtIn('duration'), click(ref(q, 'a', 1)), { from: ref(q, 'a'), is: '>', limit: '5s' })
    expect(apply(q, edit)).toBe('match A2(a) >> * >> A(a)\nfilter duration(A2, A) > 5s')
    expect(edit).toMatchObject({ tag: 'A' })
  })

  it.each([
    ['duration', 'match A(a) >> * >> B(b)', { is: '>', limit: '5s' } as Fill, 'filter duration(A, B) > 5s'],
    ['keep-where', 'match A(a) >> * >> B(b)', { field: 'plan', is: '=', value: "'pro'" } as Fill, "filter B[0].plan = 'pro'"],
    ['keep-where', 'match A(a) >> * >> B(b)', { field: 'note', is: '=', value: "'$& $1'" } as Fill, "filter B[0].note = '$& $1'"],
  ])('%s appends its line', (id, q, fill, line) => {
    const from: Fill = id === 'duration' ? { from: ref(q, 'A(a)') } : {}
    expect(apply(q, fillRecipe(q, builtIn(id), click(ref(q, 'B(b)')), { ...from, ...fill }))).toBe(`${q}\n${line}`)
  })

  it.each([
    ['collapse {{event:event}}', 'x', 'collapse x'],
    ['collapse {{event:event}}', 'orders.events', "collapse 'orders.events'"],
    ['collapse {{event:event}}', "it's here", "collapse 'it''s here'"],
    ['collapse {{event:event}}', 'filter', "collapse 'filter'"],
    ['match start >> {{e:event}} >> *', 'x', 'match start >> x >> *'],
    ['match A({{e:event}} | other) >> *', 'a b', "match A('a b' | other) >> *"],
    ["filter {{e:event}} in SEQ.name", 'x', "filter 'x' in SEQ.name"],
    ['match * if {{e:event}} in SEQ.name', 'x', "match * if 'x' in SEQ.name"],
    ['collapse {{e:event}}\nfilter {{e:event}} in SEQ.name', 'x', "collapse x\nfilter 'x' in SEQ.name"],
  ])('writes the event of %s for %s', (template, event, expected) => {
    const q = 'match *'
    const recipe = savedRecipe('r', 'R', template)
    expect(apply(q, fillRecipe(q, recipe, click(null, { place: 'row', event }), {}))).toBe(`${q}\n${expected}`)
  })

  it('writes a blank used twice the same way and appends several lines whole', () => {
    const q = 'match A(a)'
    const recipe = savedRecipe('r', 'R', 'set {{target:tag}}.pace = {{d:duration}}\nset after({{target:tag}}).pace = {{d:duration}}\n')
    expect(apply(q, fillRecipe(q, recipe, click(ref(q, 'A(a)')), { d: '2s' })))
      .toBe('match A(a)\nset A.pace = 2s\nset after(A).pace = 2s')
  })

  it('takes PREFIX as a target without naming anything', () => {
    const q = 'match a'
    const recipe = savedRecipe('r', 'R', 'replace {{target:tag}} with null')
    expect(apply(q, fillRecipe(q, recipe, click('PREFIX', { place: 'prefix' }), {}))).toBe('match a\nreplace PREFIX with null')
  })

  it.each([
    [
      'match a >> * >> b\nfilter duration(a, b) < 1h', 'b', 'stop-after',
      'match a >> * >> B(b)\nfilter duration(a, B) < 1h\nreplace after(B) with null',
    ],
    [
      'match a >> * >> b\nset b.pace = 0s\nset b = 1\nfilter b[0].n = 1 and \'b\' in SEQ.name', 'b', 'start-at',
      'match a >> * >> B(b)\nset B.pace = 0s\nset b = 1\nfilter B[0].n = 1 and \'b\' in SEQ.name\nreplace before(B) with null',
    ],
    [
      'match a >> * >> b\nreplace a with X(@b)', 'b', 'start-at',
      'match a >> * >> B(b)\nreplace a with X(@B)\nreplace before(B) with null',
    ],
    [
      'match a >> * >> b\nreplace a with X(@b[-1])', 'b', 'start-at',
      'match a >> * >> B(b)\nreplace a with X(@B[-1])\nreplace before(B) with null',
    ],
    [
      "match a >> * >> b\nreplace a with X(@b[0:]) >> Y('@b')", 'b', 'stop-after',
      "match a >> * >> B(b)\nreplace a with X(@B[0:]) >> Y('@b')\nreplace after(B) with null",
    ],
    // the references are the later step's: naming the first leaves them
    [
      'match b >> * >> b\nset b.pace = 0s', 'b', 'start-at',
      'match B(b) >> * >> b\nset b.pace = 0s\nreplace before(B) with null',
    ],
  ])('keeps other lines working when it names a bare step: %s', (q, step, id, expected) => {
    expect(apply(q, fillRecipe(q, builtIn(id), click(ref(q, step)), {}))).toBe(expected)
  })

  it('renames references when timing names a bare step too', () => {
    const q = 'match a >> * >> b\nfilter duration(a, b) < 1h'
    expect(apply(q, nameElement(q, ref(q, 'b')))).toBe('match a >> * >> B(b)\nfilter duration(a, B) < 1h')
  })

  it('renames @ copies with a tag too', () => {
    const q = "match A(a) >> * >> b\nreplace b with X(@A) >> Y(@A[-1]) >> Z('@A')"
    expect(apply(q, renameTag(q, 'A', 'Step')))
      .toBe("match Step(a) >> * >> b\nreplace b with X(@Step) >> Y(@Step[-1]) >> Z('@A')")
  })

  it.each([
    ['match A(b) >> * >> A(b)', 'A(b)', 0, 'start-at', {}],
    ['match A(b) >> * >> A(b)', 'A(b)', 1, 'duration', { from: 0, is: '>', limit: '5s' }],
    ['match x(a) >> * >> x', 'x(a)', 0, 'stop-after', {}],
    ['match A() >> * >> A(b)', 'A(b)', 0, 'start-at', {}],
    // the clicked step is fine, the chosen earlier one shares its tag
    ['match A(x) >> A(y) >> B(z)', 'B(z)', 0, 'duration', { from: 0, is: '>', limit: '5s' }],
  ] as const)('refuses a tag two steps share: %s, %s #%i, %s', (q, step, nth, id, fill) => {
    const given: Fill = 'from' in fill ? { ...fill, from: ref(q, q.slice(6, q.indexOf(' >>')), fill.from) } : {}
    expect(fillRecipe(q, builtIn(id), click(ref(q, step, nth)), given))
      .toEqual({ refused: expect.stringMatching(/^Another step is also named (A|x); rename one first$/) })
  })

  it('names a bare step whose event another step has as its tag', () => {
    const q = 'match x(a) >> * >> x'
    expect(apply(q, fillRecipe(q, builtIn('duration'), click(ref(q, 'x')), { from: ref(q, 'x(a)'), is: '>', limit: '5s' })))
      .toBe('match x(a) >> * >> X(x)\nfilter duration(x, X) > 5s')
  })

  it.each([
    ['null', 'replace b with null', 'Null2'],
    ['true', 'filter coalesce(b[0].x, true)', 'True2'],
    ['false', 'filter coalesce(b[0].x, false)', 'False2'],
    ['not', 'filter (not b[0].x)', 'Not'],
    ['with', 'replace b with null', 'With'],
  ])('names a bare step %s without rewriting that word in other lines', (word, line, tag) => {
    const q = `match '${word}' >> * >> b\n${line}`
    expect(apply(q, fillRecipe(q, builtIn('stop-after'), click(ref(q, `'${word}'`)), {})))
      .toBe(`match ${tag}('${word}') >> * >> b\n${line}\nreplace after(${tag}) with null`)
  })

  it('refuses a target that is no longer in the query, as the other edits do', () => {
    const q = 'match a >> * >> b'
    const gone: ElementRef = { kind: 'tag', label: 'b', sourceStart: 2, sourceEnd: 5 }
    expect(fillRecipe(q, builtIn('start-at'), click(gone), {})).toEqual(nameElement(q, gone))
  })

  it('refuses while a blank is empty', () => {
    const q = 'match A(a) >> B(b)'
    expect(fillRecipe(q, builtIn('duration'), click(ref(q, 'B(b)')), { from: ref(q, 'A(a)'), is: '>' }))
      .toEqual({ refused: 'Fill in limit' })
  })
})

describe('blanks and stepsBefore', () => {
  it.each([
    ['keep-where', ['field', 'is', 'value']],
    ['duration', ['from', 'is', 'limit']],
    ['start-at', []],
    ['stop-after', []],
    ['remove-repeats', []],
  ])('%s asks for %j', (id, names) => {
    expect(blanks(builtIn(id)).map((p) => p.name)).toEqual(names)
  })

  it('lists the named and bare events before a step, without gaps, anchors and groups', () => {
    const q = "match start >> A(a) >> * >> Gap1()* >> (x | y) >> 'o.e' >> E(^z)* >> b+ >> c >> end"
    expect(stepsBefore(q, ref(q, 'c')).map((e) => e.label)).toEqual(['A', 'o.e', 'b'])
    expect(stepsBefore(q, ref(q, 'A(a)'))).toEqual([])
  })

  it('looks only at the step\'s own match', () => {
    const q = 'match a >> b\nmatch c >> d'
    expect(stepsBefore(q, ref(q, 'd')).map((e) => e.label)).toEqual(['c'])
  })
})

describe('recipeLabel', () => {
  it.each([
    ['match A(a) >> B(b)', 'B(b)', 'start-at', 'Start at B'],
    ['match A(a) >> b', 'b', 'stop-after', 'Stop after b'],
    ['match a >> Step(b)', 'Step(b)', 'start-at', 'Start at Step'],
    ["match a >> 'orders.events'", "'orders.events'", 'stop-after', 'Stop after orders.events'],
    ['match a >> b', 'b', 'keep-where', 'Keep only entities where…'],
  ])('%s, %s: %s', (q, step, id, label) => {
    expect(recipeLabel(builtIn(id), q, click(ref(q, step)))).toBe(label)
  })

  it('names the event of Remove repeats and keeps a saved recipe\'s name', () => {
    expect(recipeLabel(builtIn('remove-repeats'), 'match *', click(null, { event: 'x' }))).toBe('Remove repeats of x')
    expect(recipeLabel(savedRecipe('r', 'Mine', 'collapse x'), 'match *', click(null))).toBe('Mine')
  })
})

describe('whyNot', () => {
  const tagRecipe = builtIn('start-at')
  const two = builtIn('duration')

  it.each([
    ['match a >> b', 'b', tagRecipe, null],
    ['match a >> b', 'b', two, null],
    ['match a >> b', 'a', two, 'No step before this one'],
    ['match * >> b', 'b', two, 'No step before this one'],
    ['match split a >> b', 'b', tagRecipe, 'match split leaves no steps to use'],
    ['match split a >> b\ncombine n = SEQ.split_count', 'b', tagRecipe, 'match split leaves no steps to use'],
    ['match a >> b\ncombine n = 1', 'b', tagRecipe, 'A later combine removes this step'],
    ['match a >> b\nmatch c', 'b', tagRecipe, 'A later match removes this step'],
    ['match a >> b\nmatch split c\ncombine n = 1', 'b', tagRecipe, 'A later match split removes this step'],
    ['match split c\nmatch a >> b', 'b', tagRecipe, 'The pieces of match split have no steps of their own'],
    ['match split c\ncombine n = 1\nmatch a >> b', 'b', tagRecipe, null],
    ['match a >> b\nfilter MATCHED', 'b', tagRecipe, null],
    ['match a >> (b | c)', '(b | c)', tagRecipe, 'Give this group a name first: A(b | c)'],
    ['match a >> (b | c)+', '(b | c)+', two, 'Give this group a name first: A(b | c)+'],
    ['match A(a) >> (b)', '(b)', two, 'Give this group a name first: A2(b)'],
    ['match A(b) >> * >> A(b)', 'A(b)', two, 'Another step is also named A; rename one first'],
    ['match a >> * >> a', 'a', tagRecipe, null],
    ['match a >> b', 'b', savedRecipe('r', 'R', 'param d = 1s\nset {{target:tag}}.pace = $d'), 'This recipe declares a parameter'],
    ['match a >> b', 'b', savedRecipe('r', 'R', "filter 'param' in SEQ.name"), null],
  ])('%s, clicking %s', (q, step, recipe, reason) => {
    expect(whyNot(recipe, ctx(q), click(ref(q, step)))).toBe(reason)
  })

  it('gives the reasons in order: stale, position, earlier step, the split, the parameter', () => {
    const q = 'match split a\ncombine n = 1'
    const all = savedRecipe('r', 'R', 'param d = 1s\nfilter duration({{from:tag}}, {{target:tag}}) < $d')
    expect(whyNot(all, ctx(q, { resultQuery: 'x' }), click(null))).toBe(STALE_REASON)
    expect(whyNot(all, ctx(q), click(null))).toBe(NO_POSITION_REASON)
    expect(whyNot(all, ctx(q), click(ref(q, 'a')))).toBe('No step before this one')
    const second = 'match split x >> a'
    expect(whyNot(all, ctx(second), click(ref(second, 'a')))).toBe('match split leaves no steps to use')
  })

  it.each([
    ['match a', 'PREFIX', null],
    ['match a\nfilter MATCHED', 'SUFFIX', null],
    ['match a\ncombine n = 1', 'PREFIX', 'A later combine removes this step'],
    ['match b\nmatch split a', 'SUFFIX', 'match split leaves no steps to use'],
    ['match split b\nmatch a', 'PREFIX', 'The pieces of match split have no steps of their own'],
  ] as const)('%s, %s as the target', (q, target, reason) => {
    const recipe = savedRecipe('r', 'R', 'replace {{target:tag}} with null')
    expect(whyNot(recipe, ctx(q), click(target, { place: target === 'PREFIX' ? 'prefix' : 'suffix' }))).toBe(reason)
  })

  it('lets a recipe without a tag blank work on a stale preview', () => {
    const q = 'match split a'
    expect(whyNot(builtIn('remove-repeats'), ctx(q, { resultQuery: 'x' }), click(null, { event: 'b' }))).toBeNull()
  })

  it.each([
    ['match split x', 'x'],
    ['match split A(x)', 'x'],
    ['match split A(x | y)', 'x'],
    ["match split 'x.y'", 'x.y'],
    ['match split x\nfilter MATCHED', 'x'],
    ['match split x\nmatch y', 'x'],
    ['match split x\nmatch split y', 'x'],
    ['match split y\nmatch split x', 'x'],
    ["match split 'end'", 'end'],
    ['match split A(start)', 'start'],
    ['match split x\nreplace PREFIX with null', 'x'],
  ])('has no repeats to remove after %j', (q, event) => {
    expect(whyNot(builtIn('remove-repeats'), ctx(q), click(null, { event })))
      .toBe(`Every ${event} ends its own piece of match split, so there are no repeats`)
  })

  // unquoted and alone, these are the anchors, not events
  it.each(['start', 'end'])('can remove repeats of %s after a split at that anchor', (event) => {
    expect(whyNot(builtIn('remove-repeats'), ctx(`match split ${event}`), click(null, { event }))).toBeNull()
  })

  it.each([
    'match x',
    'match split x\ncombine n = 1',
    'match split y',
    'match split x >> y',
    'match split x+',
    'match split A(x){2}',
    'match split A(^x)',
    'match split x if PREFIX[0].a = 1',
    'match split x\nreplace PREFIX with x',
  ])('can remove repeats of x after %j', (q) => {
    expect(whyNot(builtIn('remove-repeats'), ctx(q), click(null, { event: 'x' }))).toBeNull()
  })
})

describe('recipeItems', () => {
  const Q = 'match A(a) >> * >> B(b)'
  const recipes = builtInRecipes()
  const onB = (event: string | null = null) => click(ref(Q, 'B(b)'), { event })
  const labels = (c: RecipeClick, list = recipes) => recipeItems(list, ctx(Q), c).map((i) => i.label)
  const STEP = ['Keep only entities where…', 'Start at B', 'Stop after B', 'Keep only slow or fast matches…']

  it('offers on a bar what is for its kind, and on an event of a step also what is for events', () => {
    expect(labels(onB())).toEqual(STEP)
    expect(labels(onB('b'))).toEqual([...STEP, 'Remove repeats of b'])
  })

  it('offers on an event of a gap, prefix or suffix only event recipes that need no step', () => {
    const list = [...recipes, savedRecipe('s', 'Step event', 'replace {{target:tag}} with null', ['chip']),
      savedRecipe('g', 'Gap only', 'collapse x', ['gap'])]
    for (const place of ['gap', 'prefix', 'suffix'] as const) {
      expect(labels(click('PREFIX', { place, event: 'x' }), list)).toEqual(['Remove repeats of x', 'Manage recipes…'])
    }
  })

  it('offers on a bar and a row the saved recipes of that kind, by name, marked saved, then Manage', () => {
    const list = [...recipes, savedRecipe('z', 'Zulu', 'collapse x', ['row']), savedRecipe('a', 'Alpha', 'collapse x', ['row', 'gap'])]
    const items = recipeItems(list, ctx(Q), { place: 'row', target: null, event: null })
    expect(items.map((i) => [i.label, i.saved ?? false])).toEqual([['Alpha', true], ['Zulu', true], ['Manage recipes…', false]])
    expect(items.at(-1)!.action).toEqual({ type: 'manage-recipes' })
    expect(items.every((i) => i.group === 'recipe')).toBe(true)
    expect(labels(click(null, { place: 'gap' }), list)).toEqual(['Alpha', 'Manage recipes…'])
    expect(labels(click(null, { place: 'row' }))).toEqual([])
  })

  it('leaves out a recipe with an event blank where no event was clicked', () => {
    const list = [savedRecipe('e', 'Needs an event', 'collapse {{event:event}}', ['tag'])]
    expect(labels(onB(), list)).toEqual(['Manage recipes…'])
  })

  it('gives an item without blanks its edit and preview, and one with blanks the recipe action', () => {
    const items = recipeItems(recipes, ctx(Q), onB('b'))
    const byLabel = (l: string) => items.find((i) => i.label === l)!
    expect(byLabel('Start at B')).toMatchObject({ preview: 'replace before(B) with null', action: { type: 'edit' } })
    expect(byLabel('Remove repeats of b')).toMatchObject({ preview: 'collapse b', action: { type: 'edit' } })
    expect(byLabel('Keep only entities where…').preview).toBeUndefined()
    expect(byLabel('Keep only entities where…').action).toEqual({ type: 'recipe', recipe: recipes[0], click: onB('b') })
  })

  it('disables recipes with and without blanks on a group without a name', () => {
    const q = 'match a >> (b | c)'
    const items = recipeItems(recipes, ctx(q), click(ref(q, '(b | c)')))
    expect(items.map((i) => [i.label, i.disabledReason])).toEqual(
      ['Keep only entities where…', 'Start at this step', 'Stop after this step', 'Keep only slow or fast matches…']
        .map((label) => [label, 'Give this group a name first: A(b | c)']))
  })

  it('disables what cannot apply, with the reason', () => {
    const items = recipeItems(recipes, ctx(Q, { resultQuery: 'x' }), onB('b'))
    expect(items.map((i) => i.disabledReason)).toEqual([STALE_REASON, STALE_REASON, STALE_REASON, STALE_REASON, undefined])
  })

  it.each([
    ['loading', 'Loading recipes…'],
    ['failed', "Recipes couldn't be loaded"],
  ] as const)('says %s as one disabled item', (state, reason) => {
    expect(recipeItems(state, ctx(Q), onB())).toMatchObject([{ group: 'recipe', label: reason, disabledReason: reason }])
  })
})

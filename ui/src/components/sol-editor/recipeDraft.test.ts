import { describe, expect, it } from 'vitest'
import { applyChanges, type RecipeClick } from './menuShared'
import { draftOf, recipeId, type RecipeDraft } from './recipeDraft'
import {
  addToPattern, appendLine, excludeEntity, isRefusal, nameElement, onlySessionsWith, patternEvent, removeFromPattern, renameTag,
  removeElementEvents, timingEdit, type ElementRef, type SolEdit,
} from './solEdits'
import { fillRecipe, stepsBefore, type Fill } from './solRecipes'
import { recipe } from './testFixtures'

const QUERY = 'match a >> * >> b\nfilter MATCHED'

const ref = (query: string, text: string, kind: 'tag' | 'gap' = 'tag', from = 0): ElementRef => {
  const at = query.indexOf(text, from)
  return { kind, label: text === '*' ? null : text, sourceStart: at, sourceEnd: at + text.length }
}
const B = ref(QUERY, 'b')
const GAP = ref(QUERY, '*', 'gap')
const onStep = (target: RecipeClick['target'], place: RecipeClick['place'] = 'tag', event: string | null = null): RecipeClick =>
  ({ place, target, event })

const edit = (e: SolEdit | { refused: string }): SolEdit => {
  if (isRefusal(e)) throw new Error(e.refused)
  return e
}
const line = (query: string, text: string): SolEdit => ({ changes: [appendLine(query, text)] })
const draft = (query: string, e: SolEdit, click: RecipeClick): RecipeDraft => {
  const d = draftOf(query, e, click)
  expect(d).not.toBeNull()
  return d!
}
const defaults = (d: RecipeDraft) => new Set(d.options.filter((o) => o.on).map((o) => o.key))
const all = (d: RecipeDraft) => new Set(d.options.map((o) => o.key))
const shown = (d: RecipeDraft) => d.options.map((o) => [o.type, o.text, o.on])

describe('draftOf', () => {
  it('makes the step of a Timing edit the target, and offers its duration', () => {
    const d = draft(QUERY, edit(timingEdit(QUERY, B, 'this', { kind: 'cap', ms: 2000, text: '2s' })), onStep(B))
    expect(shown(d)).toEqual([['duration', '2s', false]])
    expect(d.build(defaults(d))).toEqual(
      { template: 'set {{target:tag}}.pace = least({{target:tag}}.dt, 2s)', appliesTo: ['tag'] })
    expect(d.build(all(d)).template).toBe('set {{target:tag}}.pace = least({{target:tag}}.dt, {{duration:duration}})')
  })

  it.each([
    ['from here on', B, 'from-here', 'tag', 'set after({{target:tag}}).pace = 0s'],
    ['on a gap', GAP, 'this', 'gap', 'set {{target:tag}}.pace = 0s'],
    ['on the prefix', 'PREFIX', 'this', 'prefix', 'set PREFIX.pace = 0s'],
    ['on the suffix', 'SUFFIX', 'this', 'suffix', 'set SUFFIX.pace = 0s'],
  ] as const)('keeps what was clicked: %s', (_, target, scope, place, template) => {
    const d = draft(QUERY, edit(timingEdit(QUERY, target, scope, { kind: 'cut' })), onStep(target, place))
    const built = d.build(all(d))
    expect(built.appliesTo).toEqual([place])
    expect(built.template.replace('{{duration:duration}}', '0s')).toBe(template)
  })

  it('makes another step the `from` blank', () => {
    const query = 'match a >> * >> B(b)'
    const e = line(query, 'filter duration(a, B) > 5s')
    const d = draft(query, e, onStep(ref(query, 'B(b)')))
    expect(d.build(defaults(d)).template).toBe('filter duration({{from:tag}}, {{target:tag}}) > 5s')
  })

  it.each([
    ['in a list of names', onlySessionsWith(QUERY, 'x'), 'filter {{event:event}} in SEQ.name', "filter 'x' in SEQ.name"],
    ['after collapse', line(QUERY, 'collapse x'), 'collapse {{event:event}}', 'collapse x'],
  ])('makes the clicked event a blank %s', (_, e, template, literal) => {
    const d = draft(QUERY, e, onStep(B, 'tag', 'x'))
    expect(shown(d)).toEqual([['event', 'x', true]])
    expect(d.build(defaults(d))).toEqual({ template, appliesTo: ['chip'] })
    expect(d.build(new Set())).toEqual({ template: literal, appliesTo: ['tag', 'chip'] })
  })

  it.each(['gap', 'prefix', 'suffix'] as const)(
    'stays on offer on an event of the %s with the event written in', (place) => {
      const d = draft(QUERY, onlySessionsWith(QUERY, 'x'), onStep(null, place, 'x'))
      expect(d.build(new Set()).appliesTo).toEqual([place, 'chip'])
    })

  it('keeps to the clicked place when the written-in template names a step', () => {
    const d = draft(QUERY, line(QUERY, 'filter b[0].n > 1'), onStep(B, 'tag', 'b'))
    expect(d.build(new Set()).appliesTo).toEqual(['tag'])
  })

  // an event named like a word of SOL: the word in the line is not a use of it
  const WORDS = ['set', 'least', 'null', 'filter', 'replace', 'after', 'with', 'PREFIX', 'duration', 'min']
  const around = WORDS.flatMap((word) => [
    [word, `match ${patternEvent(word)} >> * >> b`], [word, `match b >> * >> ${patternEvent(word)}`],
  ])
  it.each(around)('leaves %s alone in a Timing and a removal line: %s', (_, query) => {
    const b = ref(query, 'b', 'tag', 5)
    const cap = edit(timingEdit(query, b, 'from-here', { kind: 'cap', ms: 2000, text: '2 s' }))
    expect(draft(query, cap, onStep(b)).build(new Set()).template)
      .toBe('set after({{target:tag}}).pace = least(after({{target:tag}}).dt, 2 s)')
    const remove = edit(removeElementEvents(query, b))
    expect(draft(query, remove, onStep(b)).build(new Set()).template).toBe('replace {{target:tag}} with null')
  })

  it.each([
    ['least', 'filter duration(least, b) > 1s', 'filter duration({{from:tag}}, {{target:tag}}) > 1s'],
    ['least', 'filter least[0].n > least(b[0].n, 1)', 'filter {{from:tag}}[0].n > least({{target:tag}}[0].n, 1)'],
    ['duration', 'filter duration(duration, b) > 1s', 'filter duration({{from:tag}}, {{target:tag}}) > 1s'],
    ['s', 'set b.pace = 5 s', 'set {{target:tag}}.pace = 5 s'],
  ])('still takes a use of the step %s: %s', (event, text, template) => {
    const query = `match ${event} >> * >> b`
    const d = draft(query, line(query, text), onStep(ref(query, 'b', 'tag', query.length - 1)))
    expect(d.build(new Set()).template).toBe(template)
  })

  it.each([
    ['5 min', 'filter b[0].dt > 5 min', 'filter {{target:tag}}[0].dt > {{duration:duration}}'],
    ['2.5 h', 'set b.pace = least(b.dt, 2.5 h)', 'set {{target:tag}}.pace = least({{target:tag}}.dt, {{duration:duration}})'],
  ])('takes %s as one duration', (literal, text, template) => {
    const d = draft(QUERY, line(QUERY, text), onStep(B))
    expect(shown(d)).toEqual([['duration', literal, false]])
    expect(d.build(all(d)).template).toBe(template)
  })

  it.each<[string, string, [string, string, boolean][], string]>([
    ['a field and its value', "filter b[0].plan = 'pro'", [['field', 'plan', false], ['value', "'pro'", false]],
      'filter {{target:tag}}[0].{{field:field}} = {{value:value}}'],
    ['a nested field and a number', 'filter b[0].items[1].count >= -3',
      [['field', 'items[1].count', false], ['number', '-3', false]],
      'filter {{target:tag}}[0].{{field:field}} >= {{number:number}}'],
    ['two numbers', 'filter b[0].n > 1 and b[-1].n < 2',
      [['field', 'n', false], ['number', '1', false], ['number', '2', false]],
      'filter {{target:tag}}[0].{{field:field}} > {{number:number}} and {{target:tag}}[-1].{{field:field}} < {{number2:number}}'],
    ['built-in fields', 'filter b[0].dt > 1min and b[0].pace < 2min and SEQ.split_count = 1',
      [['duration', '1min', false], ['duration', '2min', false], ['number', '1', false]],
      'filter {{target:tag}}[0].dt > {{duration:duration}} and {{target:tag}}[0].pace < {{duration2:duration}} and SEQ.split_count = {{number:number}}'],
    ['a text no field is compared with', "filter SEQ.entity_id != 'e-1'", [['string', "'e-1'", false]],
      'filter SEQ.entity_id != {{string:string}}'],
  ])('offers %s', (_, text, options, template) => {
    const query = 'match a >> * >> b'
    const d = draft(query, line(query, text), onStep(ref(query, 'b')))
    // the line names no step: a bare `b` is its own tag
    expect(shown(d)).toEqual(options)
    expect(d.build(all(d)).template).toBe(template)
  })

  const LITERAL = "filter b[0].note = '{{x:tag}}'"
  it('keeps a text that looks like a blank from becoming one: it is always filled in', () => {
    const d = draft('match b', line('match b', LITERAL), onStep(ref('match b', 'b')))
    expect(d.options.find((o) => o.type === 'value')).toMatchObject({ on: true, locked: true })
    expect(d.build(new Set()).template).toBe('filter {{target:tag}}[0].note = {{value:value}}')
  })

  it.each([
    ['adding to the pattern', edit(addToPattern(QUERY, { kind: 'suffix', lastEnd: B.sourceEnd }, 'c'))],
    ['removing from the pattern', edit(removeFromPattern(QUERY, B))],
    ['naming a step only', edit(nameElement(QUERY, B))],
    ['a new parameter', edit(timingEdit(QUERY, B, 'this', { kind: 'cap', ms: 2000, param: 'cap' }))],
    ['a use of a parameter', line(QUERY, 'set b.pace = $cap')],
    ['a comment that looks like a blank', line(QUERY, 'filter MATCHED // {{x:tag}}')],
    ['no changes', { changes: [] }],
  ])('has no recipe for %s', (_, e) => {
    expect(draftOf(QUERY, e, onStep(B))).toBeNull()
  })

  it('has no recipe for renaming', () => {
    const query = 'match A(a) >> * >> b\nset A.pace = 0s'
    expect(draftOf(query, edit(renameTag(query, 'A', 'Z')), onStep(ref(query, 'A(a)')))).toBeNull()
  })

  it.each([
    ['there is no step', onStep(null, 'row')],
    ['the prefix was clicked', onStep('PREFIX', 'prefix')],
    ['a later step was clicked', onStep(ref(QUERY, 'a'))],
  ])('has no recipe for a line naming a step when %s', (_, click) => {
    expect(draftOf(QUERY, line(QUERY, 'replace b with null'), click)).toBeNull()
  })

  it('leaves the names of a `match` the lines bring along', () => {
    const query = 'match a'
    const d = draft(query, line(query, 'match a >> X(y)\nreplace X with null'), onStep(ref(query, 'a')))
    expect(d.build(defaults(d)).template).toBe('match a >> X(y)\nreplace X with null')
  })

  const DURATION = recipe('d', 'D', 'filter duration({{from:tag}}, {{target:tag}}) > {{limit:duration}}', ['tag'])
  it.each<[string, ReturnType<typeof recipe>, string, string, Fill, RecipeClick['place'], string | null]>([
    ['a duration between two steps', DURATION, 'match home >> * >> checkout\nset checkout.pace = 0s', 'checkout',
      { limit: '5s' }, 'tag', null],
    ['a field filter', recipe('k', 'K', 'filter {{target:tag}}[0].{{field:field}} = {{value:value}}', ['tag']),
      QUERY, 'b', { field: 'plan', value: "'pro'" }, 'tag', null],
    ['repeats', recipe('r', 'R', 'collapse {{event:event}}', ['chip']), QUERY, 'b', {}, 'tag', 'orders.events'],
    ['events in a list of names', recipe('n', 'N', 'filter {{event:event}} in SEQ.name', ['chip']), QUERY, 'b', {},
      'tag', "O'Brien"],
    ['a gap timing', recipe('g', 'G', 'set {{target:tag}}.pace = least({{target:tag}}.dt, {{d:duration}})', ['gap']),
      QUERY, '*', { d: '2s' }, 'gap', null],
  ])('gives a template that fills back to the same lines: %s', (_, source, query, step, fill, place, event) => {
    const target = ref(query, step, step === '*' ? 'gap' : 'tag', 6)
    const click = onStep(target, place, event)
    const from = stepsBefore(query, target)[0]
    const made = edit(fillRecipe(query, source, click, { ...fill, ...(from ? { from } : {}) }))
    const d = draft(query, made, click)
    const { template, appliesTo } = d.build(all(d))
    // what the dialog saved, filled with what was taken out of it
    const saved = recipe('s', 'S', template, appliesTo)
    const back: Fill = from ? { from } : {}
    const taken = d.options.filter((o) => o.type !== 'event')
    for (const p of saved.placeholders) {
      const index = Number(p.name.slice(p.type.length) || 1) - 1
      if (p.type !== 'tag' && p.type !== 'event') back[p.name] = taken.filter((o) => o.type === p.type)[index].text
    }
    const again = edit(fillRecipe(query, saved, click, back))
    expect(applyChanges(query, again.changes).text).toBe(applyChanges(query, made.changes).text)
  })

  it('takes the naming of later uses as part of the edit', () => {
    const query = 'match a >> * >> b\nset b.pace = 1s'
    const click = onStep(ref(query, 'b'))
    const d = draft(query, edit(timingEdit(query, click.target as ElementRef, 'this', { kind: 'cut' })), click)
    expect(d.build(defaults(d)).template).toBe('set {{target:tag}}.pace = 0s')
  })

  it('excluding an entity is offered on rows', () => {
    const d = draft(QUERY, excludeEntity(QUERY, 'e-1'), onStep(null, 'row'))
    expect(d.build(defaults(d))).toEqual({ template: "filter SEQ.entity_id != 'e-1'", appliesTo: ['row'] })
  })
})

describe('recipeId', () => {
  it.each([
    ['Keep pro plans', [], 'keep-pro-plans'],
    ['9 lives', [], 'recipe-9-lives'],
    ['Überprüfen!', [], 'uberprufen'],
    ['заказ …', [], 'recipe'],
    ['Keep pro plans', ['keep-pro-plans'], 'keep-pro-plans-2'],
    ['Keep pro plans', ['keep-pro-plans', 'keep-pro-plans-2'], 'keep-pro-plans-3'],
    ['builtin keep', [], 'my-builtin-keep'],
    ['a'.repeat(200), [], 'a'.repeat(64)],
    ['a'.repeat(200), ['a'.repeat(64)], `${'a'.repeat(62)}-2`],
  ])('%s (taken %j) → %s', (name, taken, id) => {
    expect(recipeId(name, new Set(taken))).toBe(id)
  })
})

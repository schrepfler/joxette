import { describe, expect, it } from 'vitest'
import { applyChanges } from './menuShared'
import { isRefusal, keepOnlyPath, patternLabels, patternsOf, type ElementRef, type PathStep, type SolEdit } from './solEdits'
import {
  addNext, dropPath, editLines, entitiesWithRun, NO_PLACE_REASON, pasteSteps, removeLine, removeSteps, repeatSteps, sentAgain, timeSteps,
} from './stepEdits'

const run = (query: string, edit: SolEdit | { refused: string }) =>
  isRefusal(edit) ? `refused: ${edit.refused}` : applyChanges(query, edit.changes).text
function ref(query: string, text: string): ElementRef {
  const pe = patternsOf(query).at(-1)!.find((e) => e.text === text)!
  return { kind: 'tag', label: null, sourceStart: pe.start, sourceEnd: pe.end }
}
const ev = (name: string): PathStep => ({ name, kind: 'event', element: null })
const el = (element: number): PathStep => ({ name: 'x', kind: 'tag', element })

describe('dropPath', () => {
  const Q = 'match A(a) >> * >> B(b|c)?\nfilter MATCHED'
  it.each([
    ['into the prefix', [ev('p')], 'start >> p >> * >> (a) >> * >> (b|c)?'],
    ['to the first step', [ev('p'), el(0)], 'start >> p >> (a) >> * >> (b|c)?'],
    ['through a gap with events', [el(0), el(1)], 'start >> (a) >> ()+ >> (b|c)?'],
    ['past a gap without events', [el(0), el(2)], 'start >> (a) >> (b|c)'],
    ['into the suffix, the last step empty', [el(0), el(1), ev('s t')], "start >> (a) >> ()+ >> 's t'"],
  ])('%s', (_n, path, pattern) => {
    expect(run(Q, dropPath(Q, path, { elements: [0, 1, 2] }))).toBe(`match ${pattern}\nfilter not MATCHED\n${Q}`)
  })

  it('drops a second path, keeps one after that, and leaves the main pattern its colours', () => {
    const once = run(Q, dropPath(Q, [ev('p')], { elements: [0, 1, 2] }))
    const twice = run(once, dropPath(once, [ev('q')], { elements: [0, 1, 2] }))
    expect(twice.match(/filter not MATCHED/g)).toHaveLength(2)
    expect(twice.endsWith(Q)).toBe(true)
    expect(patternLabels(twice)).toEqual(['A', 'B'])
    const at = { firstStart: twice.indexOf('A(a)'), lastEnd: twice.indexOf('?\nfilter MATCHED') + 1, elements: [0, 1, 2] }
    expect(run(twice, keepOnlyPath(twice, [ev('r'), el(0)], at))).toContain('match start >> r >> A(a)')
  })

  it('stays below the parameters', () => {
    const q = 'param d = 2s\nmatch a >> b'
    expect(run(q, dropPath(q, [ev('p')], { elements: [0, 1] }))).toBe('param d = 2s\nmatch start >> p >> * >> a >> b\nfilter not MATCHED\nmatch a >> b')
  })

  it.each([
    ['match split a >> b', 'Not available for match split'],
    ['match a >> b if a.x = 1', 'Not available for a match with a condition'],
    ['match a >> b\nmatch a >> b', 'Only for queries with one match'],
    ['match a >> b\ncollapse a', 'Not available while the query collapses repeats'],
    ['match a >> b\nreplace PREFIX with null', 'Not available while the query reshapes the prefix or suffix'],
  ])('refuses %s', (q, refused) => {
    expect(dropPath(q, [el(0)], { elements: [0, 1] })).toEqual({ refused })
  })
})

describe('entitiesWithRun', () => {
  it.each([[true, 'filter MATCHED'], [false, 'filter not MATCHED']])('keep %s', (keep, filter) => {
    const q = 'match a >> * >> b'
    expect(run(q, entitiesWithRun(q, ['x', 'y z'], keep))).toBe(`match x >> 'y z'\n${filter}\n${q}`)
  })
  it('refuses once the events were changed before the match', () => {
    const q = 'collapse a\nmatch a'
    expect(entitiesWithRun(q, ['x'], true)).toEqual({ refused: 'Not available while the query changes the events before the match' })
  })
})

describe('addNext', () => {
  const Q = 'match A(a)+ >> * >> b'
  it.each([
    ['A(a)+', 'a', 'match A(a)+ >> n >> * >> b'],
    ['b', 'b', 'match A(a)+ >> * >> b >> n'],
    ['*', 'x', 'match A(a)+ >> * >> x >> n >> * >> b'],
  ])('after %s', (step, event, expected) => {
    expect(run(Q, addNext(Q, ref(Q, step), event, 'n'))).toBe(expected)
  })
})

describe('timeline edits', () => {
  const Q = 'match a >> * >> B(b)'
  const [a, gap, b] = [ref(Q, 'a'), ref(Q, '*'), ref(Q, 'B(b)')]
  const NAMED = 'match A(a) >> Gap1()* >> B(b)'
  it.each([
    ['cut', timeSteps(Q, [gap, b], { kind: 'cut' }), 'match a >> Gap1()* >> B(b)\nset Gap1.pace = 0s\nset B.pace = 0s'],
    ['trim', timeSteps(Q, ['PREFIX'], { kind: 'cap', ms: 2000 }), `${Q}\nset PREFIX.pace = least(PREFIX.dt, 2s)`],
    ['remove', removeSteps(Q, [a, gap]), `${NAMED}\nreplace A with null\nreplace Gap1 with null`],
    ['repeat one', repeatSteps(Q, [gap], false), 'match a >> Gap1()* >> B(b)\nreplace Gap1 with Gap1 >> Gap1'],
    ['repeat several', repeatSteps(Q, [a, gap, b], true), `${NAMED}\nreplace B with B >> A >> Gap1 >> B`],
    ['copy after', pasteSteps(Q, [a, gap], b, 'after', false), `${NAMED}\nreplace B with B >> A >> Gap1`],
    ['copy before', pasteSteps(Q, ['SUFFIX'], a, 'before', false), 'match A(a) >> * >> B(b)\nreplace A with SUFFIX >> A'],
    ['move', pasteSteps(Q, [a], b, 'after', true), 'match A(a) >> * >> B(b)\nreplace B with B >> A\nreplace A with null'],
  ])('%s', (_n, edit, expected) => {
    expect(run(Q, edit)).toBe(expected)
  })

  it('refuses what has no place', () => {
    expect(repeatSteps(Q, [a, gap], false)).toEqual({ refused: NO_PLACE_REASON })
    expect(pasteSteps(Q, [a], a, 'after', true)).toEqual({ refused: "A step can't be moved next to itself" })
    const split = 'match split a >> b'
    expect(removeSteps(split, [ref(split, 'a')])).toEqual({ refused: 'match split leaves no steps to use' })
  })

  it('lists the lines that edit and takes one out', () => {
    const q = 'match A(a)\nset A.pace = 0s // cut\nfilter MATCHED\nreplace A with null'
    expect(editLines(q).map((l) => l.text)).toEqual(['set A.pace = 0s', 'replace A with null'])
    expect(run(q, removeLine(q, editLines(q)[1]))).toBe('match A(a)\nset A.pace = 0s // cut\nfilter MATCHED')
  })

  it.each([
    ['replace A with A >> A', ['A']],
    ['replace B with B >> A', ['A']],
    ['replace B with B >> A\nreplace A with null', []],
    ['replace A with N(@A) >> A', ['A']],
    ['replace A with A >> (pause)', []],
    ['replace A with null', []],
  ])('%s sends again %j', (lines, expected) => {
    expect(sentAgain(`match A(a) >> B(b)\n${lines}`)).toEqual(expected)
  })
})

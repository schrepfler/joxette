import { describe, expect, it } from 'vitest'
import { findStep, stepKey } from './followStep'
import { patternsOf, type ElementRef } from './solEdits'

/** The first pattern element written `text`. */
function ref(query: string, text: string): ElementRef {
  const pe = patternsOf(query).flat().find((e) => e.text === text)!
  return { kind: 'tag', label: null, sourceStart: pe.start, sourceEnd: pe.end }
}

/** The text of the element of `after` that the step `text` of `before` is followed to. */
function followed(before: string, text: string, after: string): string | null {
  const found = findStep(after, stepKey(before, ref(before, text))!)
  return found && after.slice(found.sourceStart, found.sourceEnd)
}

describe('following a step without a name', () => {
  it.each([
    ['a gap removed and another added', 'match a >> * >> b >> c', '*', 'match a >> b >> * >> c'],
    ['a last gap removed and one added before it was', 'match a >> b >> *', '*', 'match a >> * >> b'],
    ['a group replaced by another', 'match a >> (x | y) >> b', '(x | y)', 'match a >> (z | w) >> b'],
    ['an anchor replaced by a gap', 'match start >> a', 'start', 'match * >> a'],
    ['a named gap removed and another added', 'match a >> Gap1()* >> b', 'Gap1()*', 'match a >> b >> Gap2()*'],
  ])('is gone after %s', (_n, before, text, after) => {
    expect(followed(before, text, after)).toBeNull()
  })

  it.each([
    ['a step inserted before it', 'match a >> * >> b', '*', 'match z >> a >> * >> b'],
    ['a gap and a step inserted before it', 'match a >> * >> b', '*', 'match y >> * >> a >> * >> b'],
    ['a line added above', 'match a >> (x | y)', '(x | y)', '// note\nmatch a >> (x | y)'],
    ['the step after it gets a name', 'match a >> * >> b', '*', 'match a >> * >> B(b)'],
  ])('is still there after %s', (_n, before, text, after) => {
    expect(followed(before, text, after)).toBe(text)
  })
})

import { describe, expect, it } from 'vitest'
import { eventsOfTag, fieldAt, hintValue } from './sol-hints'

describe('eventsOfTag', () => {
  it.each([
    ['match A(checkout | view)', 'A', ['checkout', 'view']],
    ['match A(checkout, view)+ >> * >> B(paid)', 'B', ['paid']],
    ["match x >> A('orders.events' | 'it''s'){2,3}", 'A', ['orders.events', "it's"]],
    ['match A(checkout) >> * >> A(view | checkout)', 'A', ['checkout', 'view']],
    ['match A(checkout)\nmatch A(view)', 'A', ['checkout', 'view']],
    ['match A(checkout) // A(view)', 'A', ['checkout']],
  ])('%s: %s can be %j', (query, tag, expected) => expect(eventsOfTag(query, tag)).toEqual(expected))

  it.each([
    ['match checkout >> view', 'checkout'],
    ['match A() >> view', 'A'],
    ['match A()* >> view', 'A'],
    ['match A(^view)', 'A'],
    ['match A(checkout | ^view)', 'A'],
    ['match A(checkout)', 'SEQ'],
    ['match A(checkout)', 'PREFIX'],
    ['match A(checkout)', 'B'],
    ['match A(checkout) >> A()', 'A'],
    ['match A(check', 'A'],
    ['match A(orders.events)', 'A'],
    // the tag's events are new ones
    ['match A(checkout) >> B(view)\nreplace B with A(synthetic)', 'A'],
    ['', 'A'],
  ])("%s: can't tell %s", (query, tag) => expect(eventsOfTag(query, tag)).toBeNull())
})

describe('fieldAt', () => {
  /** `|` marks the position. */
  const at = (marked: string) => fieldAt(marked.replace('|', ''), marked.indexOf('|'))
  it.each([
    ['filter A[0].pl|an = 1', { tag: 'A', index: '0', field: 'plan' }],
    ['filter |A[0].plan', { tag: 'A', index: '0', field: 'plan' }],
    ['filter A.plan|', { tag: 'A', index: null, field: 'plan' }],
    ['filter A[-1].address.city| = 1', { tag: 'A', index: '-1', field: 'address.city' }],
    ['filter 1 < A[ 0 ] . items[ 0 ] . sku|', { tag: 'A', index: '0', field: 'items[0].sku' }],
    ['filter A[0:2].n|', { tag: 'A', index: '0:2', field: 'n' }],
    ['match A(x) if checkout[0].plan|', { tag: 'checkout', index: '0', field: 'plan' }],
    ['filter sum(A.n|) > 2', { tag: 'A', index: null, field: 'n' }],
  ])('%s', (marked, expected) => expect(at(marked)).toEqual(expected))

  it.each([
    'filter A[0].plan |', 'filter A[0]|', "filter 'A[0].pl|an'", 'filter // A[0].pl|an', 'match Orders.ev|ents',
    'filter A[0].|\nfilter B[0].x', 'filter 1.5|', 'set after(A).pa|ce = 1s', '|',
  ])('nothing at %s', marked => expect(at(marked)).toBeNull())
})

describe('hintValue', () => {
  it.each([
    ['text', 'pro', "'pro'"],
    ['text', "O'Brien", "'O''Brien'"],
    ['text', '12', "'12'"],
    ['date', '2026-12-01', "'2026-12-01'"],
    ['number', 5, '5'],
    ['number', -5, '-5'],
    ['number', 12.5, '12.5'],
    ['number', 1e-7, '0.0000001'],
    ['number', -1.5e-7, '-0.00000015'],
    // an integer JSON can't carry comes as a text; it is a number in SOL
    ['number', '9007199254740993', '9007199254740993'],
    ['boolean', true, 'true'],
    ['boolean', false, 'false'],
    // rounded by JSON, or by SOL's unary minus, or beyond its integers; text or number can't be told apart
    ['number', 9007199254740992, null],
    ['number', 1e21, null],
    ['number', '-9007199254740993', null],
    ['number', '9223372036854775808', null],
    ['mixed', '9007199254740993', null],
    ['mixed', 'x', "'x'"],
  ] as const)('%s %j is written %s', (kind, value, sol) => expect(hintValue(kind, value)).toBe(sol))
})

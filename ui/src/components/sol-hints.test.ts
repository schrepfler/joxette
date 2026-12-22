import { describe, expect, it } from 'vitest'
import type { SolFieldHint, SolHints } from '../api/client'
import { eventsOfTag, fieldAt, fieldNames, fieldOfParam, fieldValues, hintValue, paramHint, valueText } from './sol-hints'
import type { ParamType } from './sol-editor/solParams'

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

describe('fieldOfParam', () => {
  const plan = { tag: 'A', field: 'plan' }
  it.each([
    ['filter A[0].plan = $p', plan],
    ['filter $p <= A[0].amount', { tag: 'A', field: 'amount' }],
    ["filter A[0].plan in ('x', $p)", plan],
    ['filter A[0].plan in ($p)', plan],
    ...['=', '!=', '<', '>', '<=', '>='].map((op): [string, typeof plan] => [`filter not A[-1].plan ${op} $p and MATCHED`, plan]),
    ['match A(x) if A[0].address.city = $p', { tag: 'A', field: 'address.city' }],
    ['match A(x) if (B[0].n > 1 or $p = A[0].items[0].sku)', { tag: 'A', field: 'items[0].sku' }],
    ['match A(x) >> B(y)\nset A.big = A[0].plan = $p', plan],
    ['combine big = A[0].plan = $p, n = 1', plan],
    ['replace A with B(x) dims n = coalesce(1, 2), B[0].n = A[0].plan = $p', plan],
    ['filter if(A[0].plan = $p, 1, 2) = 1', plan],
    ['filter A[0].plan\n  = $p', plan],
    // one of each event's values equals it
    ['filter $p in A.plan', plan],
    // the same field twice, and uses that compare nothing
    ['filter A[0].plan = $p or A[-1].plan = $p', plan],
    ['filter A[0].plan = $p and A[0].n > $p + 1\nset A.x = $p', plan],
  ])('%s', (query, expected) => expect(fieldOfParam(`param p = 1\n${query}`, 'p')).toEqual(expected))

  it.each([
    '', 'filter A[0].plan = 1', 'filter A[0].plan = $pp',
    'filter A[0].plan = $p and A[0].tier = $p', 'filter A[0].plan = $p and B[0].plan = $p',
    'filter A[0].plan = ($p)', 'filter A[0].n between 1 and $p', 'filter A[0].n between $p and 9', 'filter A[0].n = $p + 1', 'filter A[0].n + 1 = $p', 'filter 2 * A[0].n > $p', 'filter A[0].n > 2 * $p', 'filter A[0].n > -$p',
    'set A.pace = least(A.dt, $p)', "filter A[0].plan in ('x', lower($p))", 'filter max(A.amount) > $p',
    // assignments
    'set A[0].plan = $p', "replace A with B(x) dims plan = $p", 'replace A with B(x) dims n = 1, A[0].plan = $p', 'combine n = $p',
    // a list of values never equals one, and the sequence's own fields aren't the events'
    'filter A.plan = $p', "filter A.plan in ('x', $p)", 'filter SEQ.plan = $p', 'filter MATCHED[0].plan = $p',
    'filter true // A[0].plan = $p', "filter 'A[0].plan = $p' = 'x'", 'filter (A[0].plan) = lower($p)',
  ])('none in %s', (query) => expect(fieldOfParam(`param p = 1\n${query}`, 'p')).toBeNull())

  it('does not read its own line', () => expect(fieldOfParam('param p = A[0].plan = $p', 'p')).toBeNull())
})

describe('paramHint', () => {
  const field = (f: Partial<SolFieldHint>): SolFieldHint =>
    ({ name: 'f', kind: 'text', indexed: false, present: 1, distinct: 2, values: [], ...f })
  const hintsOf = (...events: [string, SolFieldHint[]][]): SolHints =>
    ({ sampledPerEvent: 200, eventsCut: false, events: events.map(([name, fields]) => ({ name, sampled: 200, fields })) })
  const counted = (...values: (string | number | boolean)[]) => values.map((value, i) => ({ value, count: 10 - i }))
  const QUERY = 'match A(x)\nfilter A[0].f = $p'
  const ask = (type: ParamType, ...fields: SolFieldHint[]) => paramHint(hintsOf(['x', fields]), QUERY, { name: 'p', type })
  const texts = (h: ReturnType<typeof paramHint>) => h?.values.map((v) => v.text) ?? []

  it('offers texts as the input takes them, most common first, without an empty one', () => {
    expect(ask('string', field({ values: counted('pro', "O'Brien", '', '12') }))).toEqual({
      values: [{ text: 'pro', count: 10 }, { text: "O'Brien", count: 9 }, { text: '12', count: 7 }], of: 200, range: null })
  })

  it.each<[ParamType, (string | number | boolean)[], string[]]>([
    ['number', ['pro', '12', 12.5, 3, 1e-7, -4], ['12.5', '3', '0.0000001', '-4']],
    ['integer', ['pro', 1.5, 3, -4, true], ['3', '-4']],
    ['string', [12, true, 'a'], ['a']],
    ['duration', ['5min', 5], []],
    ['boolean', [true], []],
  ])('for a %s only what fits its type', (type, values, expected) => {
    expect(texts(ask(type, field({ kind: 'mixed', values: counted(...values) })))).toEqual(expected)
  })

  it('never offers an integer JSON numbers cannot hold', () => {
    expect(ask('integer', field({ kind: 'number', values: counted('9007199254740993', 9007199254740992) }))).toBeNull()
    expect(ask('number', field({ kind: 'number', values: counted('9007199254740993', 1e21) }))).toBeNull()
  })

  it('knows nothing of an index field that was not sampled, nor compares an index time with a text', () => {
    expect(ask('string', field({ indexed: true, present: 0, distinct: 0 }))).toBeNull()
    expect(ask('string', field({ kind: 'date', indexed: true, min: '2026-12-01T00:00:00Z', max: '2026-12-02T00:00:00Z' }))).toBeNull()
  })

  it('merges the events the tag can be', () => {
    const hints = hintsOf(
      ['x', [field({ kind: 'number', min: 5, max: 10, values: counted(5, 10) })]],
      ['y', [field({ kind: 'number', min: 0.5, max: 940, values: counted(10) })]],
      ['z', [field({ kind: 'number', min: -1, max: 2, values: counted(1) })]])
    expect(paramHint(hints, 'match A(x | y)\nfilter A[0].f > $p', { name: 'p', type: 'number' })).toEqual({
      values: [{ text: '10', count: 19 }, { text: '5', count: 10 }], of: 400, range: '0.5 to 940' })
  })

  it.each<[ParamType, Partial<SolFieldHint>, string | null]>([
    ['number', { kind: 'number', min: 0.5, max: 940 }, '0.5 to 940'],
    ['integer', { kind: 'number', min: 0.5, max: '9007199254740993' }, '0.5 to 9007199254740993'],
    ['number', { kind: 'number', min: 3, max: 3 }, '3'],
    ['string', { kind: 'date', min: '2026-12-01', max: '2026-12-20' }, '2026-12-01 to 2026-12-20'],
    ['string', { kind: 'number', min: 1, max: 2 }, null],
    ['number', { kind: 'date', min: '2026-12-01', max: '2026-12-20' }, null],
    ['duration', { kind: 'number', min: 1, max: 2 }, null],
  ])('range for a %s of %j: %s', (type, f, range) => expect(ask(type, field(f))?.range ?? null).toBe(range))

  it('is null without a compared or known field', () => {
    expect(paramHint(hintsOf(['x', [field({ values: counted('a') })]]), 'match A(x)', { name: 'p', type: 'string' })).toBeNull()
    expect(ask('string')).toBeNull()
  })
})

describe('field suggestions for a recipe', () => {
  const field = (name: string, f: Partial<SolFieldHint> = {}): SolFieldHint =>
    ({ name, kind: 'text', indexed: false, present: 1, distinct: 2, values: [], ...f })
  const hints: SolHints = {
    sampledPerEvent: 200, eventsCut: false, events: [
      { name: 'a', sampled: 200, fields: [
        field('rare', { present: 0.1 }),
        field('plan', { values: [{ value: 'pro', count: 5 }, { value: 'free', count: 20 }] }),
        field('address.city', { present: 0.5 }),
        field('ix_tier', { kind: 'number', indexed: true, present: 0.4, values: [{ value: 3, count: 2 }] }),
      ] },
      { name: 'b', sampled: 200, fields: [
        field('plan', { values: [{ value: 'pro', count: 30 }] }),
        field('amount', { kind: 'number', present: 1, values: [
          { value: 0.0000015, count: 4 }, { value: '9007199254740993', count: 3 }, { value: 1e21, count: 2 },
        ] }),
        field('paid', { kind: 'boolean', values: [{ value: true, count: 9 }] }),
      ] },
    ],
  }

  it('lists the fields of the events, most present first', () => {
    expect(fieldNames(hints, ['a'])).toEqual(['plan', 'address.city', 'ix_tier', 'rare'])
  })

  it.each([[null], [['unknown']]])('lists every event\'s fields for %j', (events) => {
    expect(fieldNames(hints, events)).toEqual(['plan', 'amount', 'paid', 'address.city', 'ix_tier', 'rare'])
  })

  it('lists nothing without hints', () => {
    expect(fieldNames(undefined, null)).toEqual([])
    expect(fieldValues(undefined, null, 'plan')).toEqual([])
  })

  it.each<[string[] | null, string, string[]]>([
    [['a'], 'plan', ['free', 'pro']],
    [null, 'plan', ['pro', 'free']],
    [['b'], 'amount', ['0.0000015', '9007199254740993']],
    [['b'], 'paid', ['true']],
    [['a'], 'amount', []],
    [null, 'missing', []],
  ])('lists the values of %j %s as typed: %j', (events, name, expected) => {
    expect(fieldValues(hints, events, name)).toEqual(expected)
  })

  it.each<[string, string, string]>([
    ['amount', '12', '12'],
    ['amount', ' -1.5 ', '-1.5'],
    ['amount', '9007199254740993', '9007199254740993'],
    ['amount', '-9007199254740993', "'-9007199254740993'"],
    ['amount', '99999999999999999999', "'99999999999999999999'"],
    ['amount', '.5', '0.5'],
    ['amount', '+3', '3'],
    ['amount', '1e3', '1000'],
    ['amount', '-.5', '-0.5'],
    ['amount', '1e21', "'1e21'"],
    ['amount', 'pro', "'pro'"],
    ['paid', 'true', 'true'],
    ['paid', 'False', 'false'],
    ['paid', 'yes', "'yes'"],
    ['plan', '12', "'12'"],
    ['plan', 'true', "'true'"],
    ['plan', "O'Brien", "'O''Brien'"],
    ['plan', 'shop.eu and filter', "'shop.eu and filter'"],
    ['missing', '12', "'12'"],
  ])('writes %s = %j as %s', (name, typed, expected) => {
    expect(valueText(hints, ['b'], name, typed)).toBe(expected)
  })

  it.each(['12', 'true'])('quotes %s without hints', (typed) => {
    expect(valueText(undefined, null, 'amount', typed)).toBe(`'${typed}'`)
  })
})

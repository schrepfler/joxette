// @vitest-environment jsdom
import { describe, expect, it } from 'vitest'
import { EditorState } from '@codemirror/state'
import { CompletionContext, type CompletionResult } from '@codemirror/autocomplete'
import { ensureSyntaxTree } from '@codemirror/language'
import { EditorView } from '@codemirror/view'
import type { SolFieldHint, SolHints } from '../api/client'
import { declaredParams, detectContext, makeCompletionProvider, OPERATOR_COMPLETIONS, solDiagnostics, solHintsField, solLanguage } from './sol-language'

describe('detectContext', () => {
  it('wants only event types right after a tag binding paren', () => {
    expect(detectContext('match A(')).toBe('event-type')
  })

  it('wants only event types while typing a partial event type inside a tag binding', () => {
    expect(detectContext('match A(foot')).toBe('event-type')
  })

  it('wants only event types inside a later tag binding in the pattern', () => {
    expect(detectContext('match A(footballMatchDetails) >> * >> B(')).toBe('event-type')
  })

  it('still wants a fresh match-pattern term right after >>', () => {
    expect(detectContext('match A(footballMatchDetails) >> ')).toBe('match-pattern')
  })

  it('still wants tag-field completions after a dot', () => {
    expect(detectContext('A.')).toBe('tag-field')
  })

  it('still wants expression completions after if', () => {
    expect(detectContext('if ')).toBe('expression')
  })
})

describe('OPERATOR_COMPLETIONS', () => {
  const bySymbol = (label: string) => OPERATOR_COMPLETIONS.find(c => c.label === label)

  it('lists every pattern symbol from the SOL spec, each with a name and description', () => {
    for (const label of ['>>', '*', '+', '?', '|', '^', '{n}', '{n,}', '{,m}', '{n,m}']) {
      const completion = bySymbol(label)
      expect(completion, `expected an entry for "${label}"`).toBeDefined()
      expect(completion!.detail, `expected a name for "${label}"`).toBeTruthy()
      expect(completion!.info, `expected a description for "${label}"`).toBeTruthy()
    }
  })

  it('lists every relational/arithmetic symbol from the SOL spec, each with a name and description', () => {
    for (const label of ['=', '!=', '<', '>', '<=', '>=', '+', '-', '*', '/', '^', 'between', 'in']) {
      const completion = bySymbol(label)
      expect(completion, `expected an entry for "${label}"`).toBeDefined()
      expect(completion!.detail, `expected a name for "${label}"`).toBeTruthy()
    }
  })

  it('documents both meanings of a symbol that is overloaded between patterns and expressions', () => {
    const star = bySymbol('*')!
    expect(star.info).toMatch(/wildcard/i)
    expect(star.info).toMatch(/multiplication/i)
  })
})

describe('timing vocabulary', () => {
  const run = (doc: string, fieldPaths: string[] = []) => {
    const state = EditorState.create({ doc })
    const ctx = new CompletionContext(state, doc.length, true)
    const r = makeCompletionProvider([], fieldPaths)(ctx) as CompletionResult | null
    return r?.options.map(o => o.label) ?? []
  }

  it('detects $ as a param reference', () => {
    expect(detectContext('param cap = 2s\nset X.pace = $c')).toBe('param-ref')
  })

  it('completes declared params after $', () => {
    expect(run('param cap = 2s\nset X.pace = $c')).toEqual(['$cap'])
  })

  it.each([
    ['filter $', []],
    ['param cap = 2s\nfilter $', ['$cap']],
    ['filter $.va', []],
    ['param cap = 2s\nmatch A(a)\nfilter A[0].address.$', []],
    ['param cap = 2s\nmatch A(a)\nfilter A[0].address. $c', []],
    ['param cap = 2s\nmatch A(a)\nfilter A[0].$c', []],
    ["param cap = 2s\nmatch A(a)\nfilter A[0].x = 'a.' or $c", ['$cap']],
  ])('offers only params after $: %j', (doc, expected) => {
    expect(run(doc, ['$.value.x', '$.key'])).toEqual(expected)
  })

  it('offers dt and pace after Tag.', () => {
    const labels = run('match X() >> *\nset X.')
    expect(labels).toEqual(expect.arrayContaining(['dt', 'pace']))
  })

  it.each(['param', 'least()', 'greatest()', 'after()'])('offers %s', label => {
    const labels = run('')
    expect(labels).toContain(label)
  })
})

describe('index field completion', () => {
  const indexFields = [{ name: 'ix_marketSetFixtureId', type: 'long', source: 'value', expression: '$.marketSet.fixtureId', topics: ['t'] }]
  const run = (doc: string) => {
    const state = EditorState.create({ doc })
    const ctx = new CompletionContext(state, doc.length, true)
    const r = makeCompletionProvider([], [], indexFields)(ctx) as CompletionResult | null
    return r?.options ?? []
  }

  it('offers ix_ fields after a tag dot with type, source and boost above bare field paths', () => {
    const o = run('match A >> B\nfilter A.').find(c => c.label === 'ix_marketSetFixtureId')!
    expect(o.type).toBe('property')
    expect(o.detail).toBe('indexed long · $.marketSet.fixtureId')
    expect(o.boost).toBeGreaterThan(3)
  })

  it('offers ix_ fields without a dot prefix', () => {
    expect(run('filter ix_').map(c => c.label)).toContain('ix_marketSetFixtureId')
  })
})

describe('nan/inf functions', () => {
  it('offers is_nan and is_inf in an expression', () => {
    const doc = 'match A(a)\nfilter is_'
    const state = EditorState.create({ doc })
    const r = makeCompletionProvider([], [])(new CompletionContext(state, doc.length, true)) as CompletionResult | null
    expect((r?.options ?? []).map(c => c.label)).toEqual(expect.arrayContaining(['is_nan()', 'is_inf()']))
  })
})

describe('field names', () => {
  const PATHS = ['$.value.plan', '$.value.address.city', '$.value.first-name', '$.value.a.first-name.b', '$.key']
  const complete = (doc: string) => {
    const state = EditorState.create({ doc })
    return makeCompletionProvider([], PATHS)(new CompletionContext(state, doc.length, true)) as CompletionResult | null
  }
  const fields = (doc: string) => (complete(doc)?.options ?? []).map(o => o.label).filter(l => !['dt', 'pace'].includes(l))

  it.each(['A.', 'A[0].', 'SEQ.', 'A[-1].', "match A('x.y') if A[0]."])('offers names SOL can write after %s', tail => {
    expect(fields(tail.startsWith('match') ? tail : `match A(a)\nfilter ${tail}`)).toEqual(['plan', 'address.city'])
  })

  it('completes a nested name from the dot after the tag', () => {
    const doc = 'match A(a)\nfilter A[0].address.ci'
    const r = complete(doc)!
    expect(r.options.map(o => o.label)).toEqual(['address.city'])
    expect(r.from).toBe(doc.indexOf('address'))
  })

  it.each(['', 'filter ', 'match A(a)\nfilter A[0].n = ', 'match A(a)\nset '])('offers no $. path and no bare field in %j', doc => {
    const labels = fields(doc)
    expect(labels.filter(l => l.startsWith('$') || l === 'plan')).toEqual([])
  })
})

describe('event names', () => {
  const TYPES = ['home', 'orders.events', "it's", 'order-created', 'urn:order', 'order paid', 'заказ']
  /** The document after picking `label` at the end of `before` (`after` follows the cursor). */
  const pick = (before: string, label: string, after = '') => {
    const state = EditorState.create({ doc: before + after })
    const r = makeCompletionProvider(TYPES, [])(new CompletionContext(state, before.length, true)) as CompletionResult | null
    const c = r?.options.find(o => o.label === label)
    if (!c) return null
    return before.slice(0, r!.from) + ((c.apply as string | undefined) ?? c.label) + (before + after).slice(r!.to ?? before.length)
  }

  it.each([
    ['match ho', 'home', '', 'match home'],
    ['match ', 'orders.events', '', "match 'orders.events'"],
    ['match orders.ev', 'orders.events', '', "match 'orders.events'"],
    ['match A(', "it's", ')', "match A('it''s')"],
    ["match A('ord", 'orders.events', '', "match A('orders.events'"],
    ["match A('", 'orders.events', "')", "match A('orders.events')"],
    ["match A(^'", 'home', "')", "match A(^'home')"],
    ["match A('x' | '", "it's", "'", "match A('x' | 'it''s'"],
    ['match order-cr', 'order-created', '', "match 'order-created'"],
    ['match A(order-cr', 'order-created', ')', "match A('order-created')"],
    ['match home >> A(home | ^order-', 'order-created', '', "match home >> A(home | ^'order-created'"],
    ['match urn:or', 'urn:order', '', "match 'urn:order'"],
    ['match split A(home, urn:', 'urn:order', '', "match split A(home, 'urn:order'"],
    ['match home >> order pa', 'order paid', '', "match home >> 'order paid'"],
    ['match A(order pa', 'order paid', '', "match A('order paid'"],
    ['match зак', 'заказ', '', "match 'заказ'"],
    ['match A(ЗАК', 'заказ', '', "match A('заказ'"],
    // a closed name is replaced to its closing quote, one that only lacks its quote is closed
    ["match 'ord", 'orders.events', "ers.events'", "match 'orders.events'"],
    ["match A('it", "it's", "''s' | home)", "match A('it''s' | home)"],
    ["match A('ord", 'orders.events', ") >> B('home')", "match A('orders.events') >> B('home')"],
    ["match 'ord", 'orders.events', "\nfilter 'home' in SEQ.name", "match 'orders.events'\nfilter 'home' in SEQ.name"],
  ])('%s + %s', (before, label, after, expected) => {
    expect(pick(before, label, after)).toBe(expected)
  })

  it.each(['match order-e', 'match x:h', 'match ывh', 'match зzz'])('offers no name behind the unknown text of %s', doc => {
    expect(TYPES.filter(t => pick(doc, t) !== null)).toEqual([])
  })

  it.each([
    ['match home i', 'if', 'match home if'],
    ['match home\nfil', 'filter', 'match home\nfilter'],
    ['match home >> SE', 'SEQ', 'match home >> SEQ'],
    ['match A(home)', '>>', 'match A(home)>>'],
    ['match A(home) if len', 'length()', 'match A(home) if length('],
  ])('still completes %s + %s', (before, label, expected) => expect(pick(before, label)).toBe(expected))

  it('drops the open list once the text is in no event name', () => {
    const doc = 'match order-'
    const r = makeCompletionProvider(TYPES, [])(new CompletionContext(EditorState.create({ doc }), doc.length, true)) as CompletionResult
    const valid = r.validFor as (text: string) => boolean
    expect(['order-cre', 'order-x'].map(valid)).toEqual([true, false])
  })

  it.each(["filter 'ho", '// match ho', "match A(a) if A[0].x = 'match ho"])('offers nothing inside %s', doc => {
    const state = EditorState.create({ doc })
    expect(makeCompletionProvider(TYPES, [])(new CompletionContext(state, doc.length, true))).toBeNull()
  })

  it.each([
    ["match A('x) >> B(') >> ", 'match-pattern'],
    ["match A(a) if A[0].x = ' >> '", 'general'],
    ["match A('a // b') >> B(", 'event-type'],
    ["match 'x' >> Orders.", 'match-pattern'],
  ])('reads quoted text as one token: %s', (doc, ctx) => expect(detectContext(doc)).toBe(ctx))
})

describe('highlighting', () => {
  /** `[text, highlight tag]` of every styled token. */
  const tokens = (doc: string) => {
    const state = EditorState.create({ doc, extensions: solLanguage() })
    const out: [string, string][] = []
    ensureSyntaxTree(state, doc.length, 5000)!.iterate({
      enter: n => { if (n.name !== 'Document') out.push([doc.slice(n.from, n.to), n.name]) },
    })
    return out
  }

  it.each(["'O''Brien'", "''", "''''", "'a // b'", "'a) ; >> -- b'"])('reads %s as one string', text => {
    expect(tokens(`match ${text} // c`)).toEqual([['match', 'keyword'], [text, 'string'], ['// c', 'comment']])
  })

  it('keeps a string open over lines', () => {
    expect(tokens("set x = 'a''\nmatch' // c").map(t => t[1])).toEqual(
      ['keyword', 'variableName', 'operator', 'string', 'string', 'comment'])
  })
})

describe('solDiagnostics', () => {
  const TYPES = ['home', 'orders.events', "it's)"]
  it.each([
    "match A('it''s)') >> 'orders.events' >> * >> end",
    "match home // it's (fine",
    "match A(a) if A[0].x = '('".replace('(a)', '(home)'),
    "match A(home | 'orders.events'){2,3} >> B()\nfilter A[0].plan in ('other', 'x')",
  ])('finds nothing wrong in %s', doc => {
    expect(solDiagnostics(doc, TYPES, ['$.value.x'])).toEqual([])
  })

  // the message types alone say nothing about events named by their topic
  it.each([undefined, { sampledPerEvent: 200, events: [], eventsCut: false }])('without hints a quoted name may be a topic', sampled => {
    expect(solDiagnostics("match A('orders.created') >> 'it''s'", TYPES, [], sampled)).toEqual([])
  })

  it.each<[string, string, string, SolHints?]>([
    ["match 'x.y' >> home", "'x.y'", "Unknown event type 'x.y'", { sampledPerEvent: 200, events: [{ name: 'home', sampled: 1, fields: [] }], eventsCut: false }],
    ["match A(home | nope)", 'nope', "Unknown event type 'nope'"],
  ])('warns about an unknown name in %s', (doc, text, message, sampled) => {
    const [d, ...rest] = solDiagnostics(doc, TYPES, [], sampled)
    expect(rest).toEqual([])
    expect(doc.slice(d.from, d.to)).toBe(text)
    expect(d.message).toContain(message)
  })
})

describe('collapse and before', () => {
  const TYPES = ['home', 'orders.events', 'filter', 'collapse']
  const complete = (doc: string) => {
    const state = EditorState.create({ doc })
    return makeCompletionProvider(TYPES, [])(new CompletionContext(state, doc.length, true)) as CompletionResult | null
  }
  const labels = (doc: string) => complete(doc)?.options.map(o => o.label) ?? []

  it("offers the event types inside a quote written right after collapse", () => {
    expect(labels("filter MATCHED\ncollapse'")).toEqual(TYPES)
  })

  it.each(['match a\ncollapse ', 'match a\ncollapse ho', "match a\ncollapse '", 'collapse '])(
    'offers only the event types in %j', doc => {
      expect(labels(doc)).toEqual(doc.endsWith('ho') ? ['home'] : TYPES)
    })

  it.each([
    ['match a\ncollapse ord', 'orders.events', "'orders.events'"],
    ['match a\ncollapse fil', 'filter', "'filter'"],
    ['match a\ncollapse col', 'collapse', 'collapse'],
    ['match a\ncollapse orders.ev', 'orders.events', "'orders.events'"],
    ["match a\ncollapse 'ord", 'orders.events', "orders.events'"],
  ])('completes %j with %s written as %s', (doc, label, apply) => {
    const result = complete(doc)!
    expect(result.options.find(o => o.label === label)?.apply).toBe(apply)
    expect(result.from).toBe(doc.indexOf('\n') + (doc.includes("'") ? 11 : 10))
  })

  it("offers the event types inside the quotes of a collapse after another statement", () => {
    expect(labels("filter MATCHED\ncollapse '")).toEqual(TYPES)
  })

  it.each(['match a\n', 'match a\ncoll'])('offers collapse where a statement starts: %j', doc => {
    expect(complete(doc)?.options.filter(o => o.label === 'collapse').map(o => o.type)).toContain('keyword')
  })

  it.each(['match a >> coll', 'filter coll', 'match a >>\ncoll'])('not elsewhere: %j', doc => {
    expect(complete(doc)?.options.filter(o => o.type === 'keyword').map(o => o.label) ?? []).not.toContain('collapse')
  })

  it.each([
    ['collapse x', 'collapse', 'keyword'],
    ["  collapse 'x.y'", 'collapse', 'keyword'],
    ['match a >> collapse', 'collapse', 'variableName'],
    ['collapse = 1', 'collapse', 'variableName'],
    ["collapse'x'", 'collapse', 'keyword'],
    ['match a >> split\ncollapse x', 'collapse', 'keyword'],
    ['match split\ncollapse if x', 'collapse', 'variableName'],
    ['before(A)', 'before', 'variableName.standard'], // CodeMirror's name for a builtin
  ])('highlights %j: %s as %s', (doc, word, token) => {
    const state = EditorState.create({ doc, extensions: [solLanguage()] })
    const node = ensureSyntaxTree(state, doc.length, 5000)!.resolveInner(doc.indexOf(word), 1)
    expect(node.name).toBe(token)
  })

  it('offers before( with its description', () => {
    const option = complete('match A(home)\nfilter bef')!.options.find(o => o.label === 'before()')!
    expect(option.apply).toBe('before(')
    expect(option.detail).toBe("before(Tag): events — Events before the tag's first event")
  })

  it.each([
    ['match home\ncollapse nope', 'nope'],
    ["match home\ncollapse 'no.pe'", "'no.pe'"],
  ])('warns about the unknown event in %j', (doc, text) => {
    const hints: SolHints = { sampledPerEvent: 200, events: [{ name: 'home', sampled: 1, fields: [] }], eventsCut: false }
    const [d, ...rest] = solDiagnostics(doc, TYPES, [], hints)
    expect(rest).toEqual([])
    expect(doc.slice(d.from, d.to)).toBe(text)
    expect(d.message).toContain('Unknown event type')
  })

  it("finds nothing wrong in a known event after collapse", () => {
    expect(solDiagnostics("match home\ncollapse 'orders.events'", TYPES, [])).toEqual([])
  })

  it('writes the sessionize snippet with an index on its tag', () => {
    const snippet = complete('')!.options.find(o => o.detail === 'sessionize')!
    expect(snippet.apply).toBe('match split E()\nif SUFFIX[0].dt > 30min')
  })
})

describe('declaredParams', () => {
  it('ignores param lines inside text and comments', () => {
    expect(declaredParams("param a = 'x\nparam b = 1'\n// param c = 1\nparam d = 2")).toEqual(['a', 'd'])
  })
})

const field = (name: string, kind: SolFieldHint['kind'], present: number, more: Partial<SolFieldHint> = {}): SolFieldHint =>
  ({ name, kind, indexed: false, present, distinct: 0, values: [], ...more })
const value = (value: string | number | boolean, count: number) => ({ value, count })
const HINTS: SolHints = {
  sampledPerEvent: 200,
  eventsCut: false,
  events: [
    { name: 'checkout', sampled: 200, fields: [
      field('address.city', 'text', 0.92, { example: 'Zagreb' }),
      field('plan', 'text', 1, { values: [value('pro', 140), value("O'Brien", 60)] }),
      field('amount', 'number', 0.996, { values: [value(-5, 2), value(12.5, 90)] }),
      field('paid', 'boolean', 0.5, { values: [value(true, 99), value(false, 1)] }),
      field('items', 'list', 0.4),
      field('items[0].sku', 'text', 0.4, { values: [value('s1', 80)] }),
      field('rare', 'text', 0.001),
      field('ix_tier', 'number', 0.8, { indexed: true, values: [value(3, 160)] }),
      field('ix_header', 'text', 0, { indexed: true }),
    ] },
    { name: 'view', sampled: 100, fields: [field('page', 'text', 1), field('plan', 'text', 0.5, { values: [value('pro', 10), value('free', 40)] })] },
    { name: 'huge', sampled: 0, fields: [] },
  ],
}
const BUILT_IN = ['dt', 'pace', 'name', 'ts', 'topic', 'partition', 'offset', 'recorded_at', 'key', 'entity_id', 'message_type']

describe('hints in completion', () => {
  const PATHS = ['$.value.old']
  const provider = makeCompletionProvider(['checkout'], PATHS)
  const stateOf = (doc: string, hints: SolHints | undefined) => EditorState.create({ doc, extensions: [solHintsField.init(() => hints)] })
  /** `‸` marks the cursor, else it is at the end. */
  const complete = (marked: string, hints: SolHints | null = HINTS) => {
    const at = marked.indexOf('‸') < 0 ? marked.length : marked.indexOf('‸')
    const doc = marked.slice(0, at) + marked.slice(at + 1)
    const state = stateOf(doc, hints ?? undefined)
    return { state, at, result: provider(new CompletionContext(state, at, true)) as CompletionResult | null }
  }
  const options = (marked: string, hints?: SolHints | null) => [...complete(marked, hints).result?.options ?? []]
    .sort((a, b) => (b.boost ?? 0) - (a.boost ?? 0))
  const fields = (marked: string) => options(marked).filter(o => !BUILT_IN.includes(o.label)).map(o => [o.label, o.detail])
  /** The document after picking `label` (`shown` when two options have it). */
  const pick = (marked: string, label: string, shown?: string) => {
    const { state, at, result } = complete(marked)
    const option = result?.options.find(o => o.label === label && (shown === undefined || o.displayLabel === shown))
    if (!result || !option) return null
    const view = new EditorView({ state })
    if (typeof option.apply === 'function') option.apply(view, option, result.from, result.to ?? at)
    else view.dispatch({ changes: { from: result.from, to: result.to ?? at, insert: option.apply ?? option.label } })
    const text = view.state.doc.toString()
    view.destroy()
    return text
  }

  it("offers the fields of the tag's events, most present first", () => {
    expect(fields('match A(checkout)\nfilter A[0].')).toEqual([
      ['plan', 'text · 100%'], ['amount', 'number · 99%'], ['address.city', 'text · 92%'], ['ix_tier', 'number · indexed'],
      ['paid', 'boolean · 50%'], ['items', 'list · 40%'], ['items[0].sku', 'text · 40%'], ['rare', 'text · <1%'],
      ['ix_header', 'text · indexed'],
    ])
  })

  it.each([
    ['match A(checkout | view)\nfilter A[0].', ['plan · text · 83%', 'page · text · 33%']],
    // can't tell which events: every event's fields, one several have once
    ['match A(^view)\nfilter A[0].', ['plan · text · 83%', 'page · text · 33%']],
    ['match A(checkout)\nfilter SEQ.', ['plan · text · 83%', 'page · text · 33%']],
    ['match A(view)\nfilter A[0].', ['page · text · 100%', 'plan · text · 50%']],
    ['match A(huge)\nfilter A[0].', ['plan · text · 83%', 'page · text · 33%']],
    ['match A(unseen | view)\nfilter A[0].', ['page · text · 100%', 'plan · text · 50%']],
  ])('%j', (doc, expected) => {
    const seen = fields(doc).map(f => f.join(' · '))
    expect(seen.filter(f => /^(page|plan) /.test(f))).toEqual(expected)
    expect(new Set(seen).size).toBe(seen.length)
  })

  it('keeps the built-in fields, and leaves out the names of today', () => {
    const labels = options('match A(checkout)\nfilter A[0].').map(o => o.label)
    expect(labels).toEqual(expect.arrayContaining(BUILT_IN))
    expect(labels).not.toContain('old')
  })

  it.each<[string, string, string]>([
    ['match A(checkout) if A.pl', 'plan', 'match A(checkout) if A[0].plan'],
    ['match A(checkout)\nfilter A.', 'plan', 'match A(checkout)\nfilter A[0].plan'],
    ['match A(checkout)\nfilter A.address.ci', 'address.city', 'match A(checkout)\nfilter A[0].address.city'],
    ['match A(checkout)\nfilter A.pl‸ = 1', 'plan', 'match A(checkout)\nfilter A[0].plan = 1'],
    ['match A(checkout)\nfilter A.d', 'dt', 'match A(checkout)\nfilter A[0].dt'],
    ['match A(checkout)?\nfilter A.pl', 'plan', 'match A(checkout)?\nfilter A[0].plan'],
    ['match A(checkout)\nfilter A[-1].pl', 'plan', 'match A(checkout)\nfilter A[-1].plan'],
    // a function that takes a list
    ...['sum', 'min', 'max', 'avg', 'any', 'all', 'unique', 'length', 'MAX'].map(fn =>
      [`match A(checkout)\nfilter ${fn}(A.am`, 'amount', `match A(checkout)\nfilter ${fn}(A.amount`] as [string, string, string]),
    ['match A(checkout)\nfilter max(abs(A.am', 'amount', 'match A(checkout)\nfilter max(abs(A.amount'],
    ['match A(checkout)\nfilter sum((A.am', 'amount', 'match A(checkout)\nfilter sum((A.amount'],
    // one that takes one value, or the condition around it
    ['match A(checkout)\nfilter lower(A.pl', 'plan', 'match A(checkout)\nfilter lower(A[0].plan'],
    ['match A(checkout)\nfilter abs(A.am', 'amount', 'match A(checkout)\nfilter abs(A[0].amount'],
    ['match A(checkout)\nfilter max(A.amount) > A.am', 'amount', 'match A(checkout)\nfilter max(A.amount) > A[0].amount'],
    ['match A(checkout)\nfilter (A.am', 'amount', 'match A(checkout)\nfilter (A[0].amount'],
    ['match A(checkout)\nfilter A[0].amount in (1, 2) and A.pl', 'plan', 'match A(checkout)\nfilter A[0].amount in (1, 2) and A[0].plan'],
    // the right side of `in` is a list
    ["match A(checkout)\nfilter 'x' in A.pl", 'plan', "match A(checkout)\nfilter 'x' in A.plan"],
    ["match A(checkout)\nfilter 'x' in (A.pl", 'plan', "match A(checkout)\nfilter 'x' in (A.plan"],
    ["match A(checkout)\nfilter 1 in abs(A.am", 'amount', 'match A(checkout)\nfilter 1 in abs(A.amount'],
    ["match A(checkout)\nfilter 'x' in SEQ.pl", 'plan', "match A(checkout)\nfilter 'x' in SEQ.plan"],
    ['match A(checkout)\nfilter SEQ.pl', 'plan', 'match A(checkout)\nfilter SEQ.plan'],
    // no condition
    ['match A(checkout)\nset A.pa', 'pace', 'match A(checkout)\nset A.pace'],
    ['match A(checkout)\nset A.x = A.am', 'amount', 'match A(checkout)\nset A.x = A.amount'],
    ['match A(checkout)\nset A.x = if(A.pa', 'paid', 'match A(checkout)\nset A.x = if(A[0].paid'],
    ['match A(checkout)\ncombine n = A.am', 'amount', 'match A(checkout)\ncombine n = A.amount'],
  ])('%j + %s', (doc, label, expected) => expect(pick(doc, label)).toBe(expected))

  it.each(['match A(view)+', 'match A(view)*', 'match A(view){2,}', 'match A(view){3}', 'match A(view){,5}'])(
    'offers the first and the last event of %s', match => {
      expect(pick(`${match}\nfilter A.pa`, 'page', 'A[0].page')).toBe(`${match}\nfilter A[0].page`)
      expect(pick(`${match}\nfilter A.pa`, 'page', 'A[-1].page')).toBe(`${match}\nfilter A[-1].page`)
    })
  it.each(['match A(view)', 'match A(view)?', 'match A(view){1}', 'match A(view){0,1}'])('offers one form for %s', match => {
    expect(options(`${match}\nfilter A.pa`).filter(o => o.label === 'page')).toHaveLength(1)
  })

  it.each(['filter MATCHED.', 'filter MATCHED.pl', 'filter not MATCHED[0].pl', 'filter 1 in MATCHED.pl'])('offers no field in %s, which SOL cannot read', tail => {
    expect(complete(`match A(checkout)\n${tail}`).result).toBeNull()
    expect(complete(`match A(checkout)\n${tail}`, null).result).toBeNull()
  })
  it('offers the first and the last event before and after the match', () => {
    expect(pick('match A(checkout)\nfilter PREFIX.pl', 'plan', 'PREFIX[0].plan')).toBe('match A(checkout)\nfilter PREFIX[0].plan')
    expect(pick('match A(checkout)\nfilter SUFFIX.pl', 'plan', 'SUFFIX[-1].plan')).toBe('match A(checkout)\nfilter SUFFIX[-1].plan')
  })

  it('adds the names of today when an event may have more fields than listed', () => {
    const full = (n: number): SolHints => ({ ...HINTS, events: [
      { name: 'checkout', sampled: 9, fields: [field('plan', 'text', 1), ...Array.from({ length: n - 1 }, (_, i) => field(`f${i}`, 'text', 1))] },
      HINTS.events[1],
    ] })
    const more = makeCompletionProvider([], ['$.value.old', '$.value.plan'], [{ name: 'ix_old', type: 'long', source: 'key', expression: '$', topics: [] }])
    const labels = (match: string, n: number) => {
      const doc = `match ${match}\nfilter A[0].`
      return (more(new CompletionContext(stateOf(doc, full(n)), doc.length, true)) as CompletionResult).options.map(o => o.label)
    }
    expect(labels('A(checkout)', 100)).toEqual(expect.arrayContaining(['f98', 'old', 'ix_old']))
    expect(labels('A(checkout)', 100).filter(l => l === 'plan')).toHaveLength(1)
    expect(labels('A(checkout)', 99)).not.toContain('old')
    expect(labels('A(view)', 100)).not.toContain('old')
  })

  const C = 'match A(checkout)\nfilter '
  it.each([
    ['A[0].amount = 5-le', 'least()'], ['A[0].amount = -le', 'length()'], ['A[0].address.city = 5-le', 'least()'],
  ])('still offers functions in %s', (tail, label) => expect(options(C + tail).map(o => o.label)).toContain(label))
  it.each(['A[0].amount = 1', 'A[0].amount = 12.', 'A[0].amount = -5', 'A[0].amount in (1', 'A[0].paid = true', "A[0].plan = 'pro'"])(
    'offers nothing for the complete value in %s', tail => expect(complete(C + tail).result).toBeNull())
  it.each([
    ['A[0].plan = ', "'pro'", '140 of 200', "A[0].plan = 'pro'"],
    ['A[0].plan = ', "'O''Brien'", '60 of 200', "A[0].plan = 'O''Brien'"],
    ['A[0].plan != pr', "'pro'", '140 of 200', "A[0].plan != 'pro'"],
    ["A[0].plan = '‸'", 'pro', '140 of 200', "A[0].plan = 'pro'"],
    ["A[0].plan = 'O‸", "O'Brien", '60 of 200', "A[0].plan = 'O''Brien'"],
    ["A[0].plan = 'x‸x' and MATCHED", 'pro', '140 of 200', "A[0].plan = 'pro' and MATCHED"],
    ["A[0].plan = '‸\nfilter 'a' in SEQ.name", 'pro', '140 of 200', "A[0].plan = 'pro'\nfilter 'a' in SEQ.name"],
    ['A[-1].plan in (', "'pro'", '140 of 200', "A[-1].plan in ('pro'"],
    ["A[0].plan in ('x', '‸')", 'pro', '140 of 200', "A[0].plan in ('x', 'pro')"],
    ["A[0].plan in ('x', ", "'pro'", '140 of 200', "A[0].plan in ('x', 'pro'"],
    ['A[0].amount = ', '12.5', '90 of 199', 'A[0].amount = 12.5'],
    ['A[0].amount = -', '-5', '2 of 199', 'A[0].amount = -5'],
    ['A[0].paid = ', 'true', '99 of 100', 'A[0].paid = true'],
    ['A[0].items[0].sku = ', "'s1'", '80 of 80', "A[0].items[0].sku = 's1'"],
    ['A[0].ix_tier = ', '3', '160 of 160', 'A[0].ix_tier = 3'],
  ])('offers values: %s + %s', (tail, label, detail, expected) => {
    expect(options(C + tail).find(o => o.label === label)?.detail).toBe(detail)
    expect(pick(C + tail, label)).toBe(C + expected)
  })

  it('adds up the counts of several events, most common first', () => {
    const seen = options('match A(checkout | view)\nfilter A[0].plan = ').filter(o => o.label.startsWith("'"))
    expect(seen.map(o => [o.label, o.detail])).toEqual([["'pro'", '150 of 250'], ["'O''Brien'", '60 of 250'], ["'free'", '40 of 250']])
  })

  it.each([
    'A[0].address.city = ',      // only an example
    'A.plan = ',                 // a list equals no value
    'A[0].plan < ', 'A[0].nope = ', 'lower(A[0].plan) = ', "length(A[0].plan, ",
    'SEQ.plan = ', "1 + A[0].plan = ",
  ])('offers no values after %s', tail => {
    expect(options(C + tail).filter(o => /^['\d-].|^true$/.test(o.label))).toEqual([])
  })
  it.each(["A[0].address.city = '‸'", "'‸'", "A.plan = '‸'"])('offers nothing inside the quotes of %s', tail => {
    expect(complete(C + tail).result).toBeNull()
  })
  it('offers no values where a field is written', () => {
    expect(options('match A(checkout)\nset A[0].plan = ').map(o => o.label)).not.toContain("'pro'")
    expect(options('match A(checkout)\nset x = A[0].plan = ').map(o => o.label)).toContain("'pro'")
  })
  it('still offers functions and tags where a value goes', () => {
    expect(options(C + 'A[0].plan = ').map(o => o.label)).toEqual(expect.arrayContaining(['lower()', 'SEQ']))
  })

  it('offers the event names of the hints in a pattern, one both lists have once', () => {
    const labels = options('match A(').map(o => o.label)
    expect(labels.filter(l => l === 'checkout')).toHaveLength(1)
    expect(labels).toContain('view')
  })

  it.each([[null], [{ ...HINTS, events: [] }]])('gives the names of today without hints (%#)', hints => {
    const labels = (doc: string) => options(doc, hints).map(o => o.label)
    expect(labels('match A(checkout)\nfilter A[0].')).toEqual(['dt', 'pace', 'old'])
    expect(options('match A(checkout)\nfilter A.', hints).every(o => typeof o.apply !== 'function')).toBe(true)
    expect(labels(C + 'A[0].plan = ')).not.toContain("'pro'")
    expect(labels('match A(')).toEqual(['checkout'])
  })
})

describe('hints in notes', () => {
  const notes = (doc: string, hints: SolHints | null = HINTS, types = ['checkout', 'view', 'huge']) => solDiagnostics(doc, types, [], hints ?? undefined)
  const A = 'match A(checkout)\nfilter '

  it.each([
    [A + 'A[0].plna = 1', 'A[0].plna', "'plna' not seen in the 200 recent checkout messages"],
    [A + 'max(A.plna) > 1', 'A.plna', "'plna' not seen in the 200 recent checkout messages"],
    [A + 'A[0].address.street = 1', 'A[0].address.street', "'address.street' not seen in the 200 recent checkout messages"],
    ['match A(checkout | view)\nfilter A[0].nope = 1', 'A[0].nope', "'nope' not seen in the 200 recent checkout and 100 recent view messages"],
  ])('%s', (doc, text, message) => {
    const [d, ...rest] = notes(doc)
    expect(rest).toEqual([])
    expect(doc.slice(d.from, d.to)).toBe(text)
    expect(d).toMatchObject({ severity: 'info', message })
  })

  it.each([
    'A[0].plan = 1', 'A[0].address = 1', 'A[0].items[3].sku = 1', 'A[0].items[0].other = 1', 'A[-1].ix_other = 1', 'A[0].split_index = 1',
    'A[0].key.x = 1', 'A[0].dt > 1s', 'SEQ.nope = 1', 'PREFIX[0].nope = 1', 'B[0].nope = 1', "A[0].plan = 'A[0].nope' // A[0].nope",
  ])('says nothing about %s', tail => expect(notes(A + tail)).toEqual([]))

  it.each([
    'match A(checkout | view)\nfilter A[0].page = 1',          // some event has it
    'match A(checkout | huge)\nfilter A[0].nope = 1',          // no message of one was read
    'match checkout\nfilter checkout[0].nope = 1',
    'match A(checkout)\nset A.nope = 1\nfilter A[0].nope = 1',
    'match A(checkout)\nset nope = 1\nfilter A[0].nope.deep = 1',
    'match A(checkout)\nreplace A with A dims foo = 1, A.nope = 2\nfilter A[0].nope = A[0].foo',
    'match A(checkout)\ncombine n = 1, nope = 2\nfilter A[0].nope = 1',
  ])('says nothing in %j', doc => expect(notes(doc)).toEqual([]))

  it('says nothing about an event the hints leave out, or one with more fields than they list', () => {
    const doc = 'match A(checkout | other)\nfilter A[0].nope = 1'
    expect(notes(doc, { ...HINTS, eventsCut: true }, ['checkout', 'other'])).toEqual([])
    const full = Array.from({ length: 100 }, (_, i) => field(`f${i}`, 'text', 1))
    expect(notes(A + 'A[0].nope = 1', { ...HINTS, events: [{ name: 'checkout', sampled: 9, fields: full }] })).toEqual([])
  })

  it.each([
    ["A.plan = 'pro'", 'A.plan', "A[0].plan = 'pro'"],
    ["A.plan != 'pro' and MATCHED", 'A.plan', "A[0].plan != 'pro' and MATCHED"],
    ["not ('pro' = A.plan)", 'A.plan', "not ('pro' = A[0].plan)"],
    ['A.address.city = $city', 'A.address.city', 'A[0].address.city = $city'],
    ['A.amount = -5', 'A.amount', 'A[0].amount = -5'],
    ['A.dt = 5 min or MATCHED', 'A.dt', 'A[0].dt = 5 min or MATCHED'],
  ])('a list equals no value: %s', (tail, text, fixed) => {
    const doc = A + tail
    const [d, ...rest] = notes(doc)
    expect(rest).toEqual([])
    expect(doc.slice(d.from, d.to)).toBe(text)
    expect(d.severity).toBe('info')
    expect(d.message).toBe(`${text} is a list and never equals one value; use ${text.replace('A.', 'A[0].')}`)
    const view = new EditorView({ state: EditorState.create({ doc }) })
    d.actions![0].apply(view, d.from, d.to)
    expect(view.state.doc.toString()).toBe(A + fixed)
    view.destroy()
  })

  it.each([
    "A[0].plan = 'pro'", "'pro' in A.plan", 'A.amount > 5', 'max(A.amount) = 5', "any(A.plan = 'pro')", 'A.plan = A.plan',
    "MATCHED.plan = 'pro'", 'A.plan = unique(A.plan)', "SEQ.plan = 'pro'", "B.plan = 'pro'", "'x' in (A.plan)", 'A.plan = ', 'A[0:2].plan = 1',
  ])('no such note for %s', tail => expect(notes(A + tail)).toEqual([]))
  it('no such note where a field is written', () => {
    expect(notes("match A(checkout)\nset A.plan = 'pro'")).toEqual([])
  })

  it.each([null, { ...HINTS, events: [] }])('no notes without hints (%#)', hints => {
    expect(notes(A + "A[0].plna = 1 and A.plan = 'pro'", hints)).toEqual([])
  })

  const unknown = (doc: string, types: string[], hints?: SolHints) => notes(doc, hints, types).filter(d => d.severity === 'warning')
  it('knows the event names of the hints', () => {
    expect(unknown('match view >> checkout', ['checkout'], HINTS)).toEqual([])
    expect(unknown('match view >> nope', [], HINTS)).toHaveLength(1)
    expect(unknown('match view >> nope', ['checkout'], { ...HINTS, eventsCut: true })).toHaveLength(1)
    // more events than listed, and nothing else to judge by
    expect(unknown('match view >> nope', [], { ...HINTS, eventsCut: true })).toEqual([])
  })
  it.each([[[]], [['checkout']]])('flags no event when older messages were not looked at (types %j)', types => {
    expect(unknown('match view >> nope', types, { ...HINTS, recordedFrom: '2026-12-12T12:00:00Z' })).toEqual([])
    expect(unknown('match view >> nope', types, { ...HINTS, events: [], recordedFrom: '2026-12-12T12:00:00Z' })).toEqual([])
  })
})

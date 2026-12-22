import { describe, expect, it } from 'vitest'
import { EditorState } from '@codemirror/state'
import { CompletionContext, type CompletionResult } from '@codemirror/autocomplete'
import { ensureSyntaxTree } from '@codemirror/language'
import { declaredParams, detectContext, makeCompletionProvider, OPERATOR_COMPLETIONS, solDiagnostics, solLanguage } from './sol-language'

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

  it.each([
    ["match 'x.y' >> home", "'x.y'", "Unknown event type 'x.y'"],
    ["match A(home | nope)", 'nope', "Unknown event type 'nope'"],
  ])('warns about an unknown name in %s', (doc, text, message) => {
    const [d, ...rest] = solDiagnostics(doc, TYPES, [])
    expect(rest).toEqual([])
    expect(doc.slice(d.from, d.to)).toBe(text)
    expect(d.message).toContain(message)
  })
})

describe('declaredParams', () => {
  it('ignores param lines inside text and comments', () => {
    expect(declaredParams("param a = 'x\nparam b = 1'\n// param c = 1\nparam d = 2")).toEqual(['a', 'd'])
  })
})

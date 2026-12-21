import { describe, expect, it } from 'vitest'
import { EditorState } from '@codemirror/state'
import { CompletionContext, type CompletionResult } from '@codemirror/autocomplete'
import { detectContext, makeCompletionProvider, OPERATOR_COMPLETIONS } from './sol-language'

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

  it('still offers field paths after $ when no param is declared', () => {
    expect(run('filter $', ['$.value.x'])).toEqual(['$.value.x'])
  })

  it('offers params and field paths together after $', () => {
    expect(run('param cap = 2s\nfilter $', ['$.value.x'])).toEqual(['$cap', '$.value.x'])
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

import { describe, expect, it } from 'vitest'
import { pathOptions } from './streamSuggest'

const fields = { entityTypes: [], messageTypes: false, sampled: 10, paths: [
  { path: '$.id', present: 1, distinct: 1000, sampleValues: ['1'] },
  { path: '$.status', present: 0.9, distinct: 3, sampleValues: ['PAID'] },
  { path: '$.order.state', present: 0.5, distinct: 12, sampleValues: ['x'] },
] }

describe('pathOptions', () => {
  it('lists low-cardinality paths first, marked, then the rest, filtered by the typed text', () => {
    expect(pathOptions(fields, '').map(o => [o.value, o.mark ?? null, o.group])).toEqual([
      ['$.status', 'good lane', 'Detected fields'], ['$.order.state', 'good lane', 'Detected fields'], ['$.id', null, 'Detected fields'],
    ])
    expect(pathOptions(fields, '$.or').map(o => o.value)).toEqual(['$.order.state'])
    expect(pathOptions(fields, '').find(o => o.value === '$.id')!.hint).toBe('100% · 1000+ values')
    expect(pathOptions(null, '')).toEqual([])
  })
})

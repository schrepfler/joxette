import { describe, expect, it, vi } from 'vitest'
import { cassettesApi } from '../../api/client'
import { entityOptions, pathOptions } from './streamSuggest'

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

  it('searches entity ids by the typed text, most recently active first', async () => {
    const spy = vi.spyOn(cassettesApi, 'searchEntities').mockResolvedValue({
      data: [{ entityType: 'order', entityId: 'o-12', firstSeen: '', lastSeen: '2026-12-06T10:00:00Z', messageCount: 3,
        sourceTopics: [], lastMessageType: null }], hasMore: false } as never)
    const opts = await entityOptions('order', 'o-1')
    expect(spy).toHaveBeenCalledWith('order', { q: 'o-1', limit: 20, sortBy: 'lastActive' })
    expect(opts.map(o => o.value)).toEqual(['o-12'])
    expect(opts[0].hint).toMatch(/^last seen /)
  })
})

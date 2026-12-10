import { afterEach, describe, expect, it, vi } from 'vitest'
import type { TopicMatcherConfig } from '../../api/client'
import { deleteTaggingRule, taggingRuleName } from './$topic'

afterEach(() => vi.unstubAllGlobals())

const rule = (over: Partial<TopicMatcherConfig>): TopicMatcherConfig => ({
  topic: 'feed.v1', id: 5, ordinal: 0, messageType: null, labelFrom: 'firstKey', idSource: 'value', idExpression: null, ...over,
})

describe('topic page tagging rule removal', () => {
  it.each([
    ['firstKey', rule({ id: 5 }), '/matchers/5'],
    ['value', rule({ id: 6, labelFrom: 'value', idSource: 'header', idExpression: '__TypeId__' }), '/matchers/6'],
    ['literal', rule({ id: 7, labelFrom: 'literal', messageType: 'order', idExpression: '$.o' }), '/matchers/7'],
  ])('deletes a %s rule by id', async (_n, r, path) => {
    const fetchMock = vi.fn().mockResolvedValue(new Response(null, { status: 204 }))
    vi.stubGlobal('fetch', fetchMock)
    await deleteTaggingRule('feed.v1', r)
    expect(fetchMock).toHaveBeenCalledTimes(1)
    expect(String(fetchMock.mock.calls[0][0])).toMatch(new RegExp(`/v1/topics/feed\\.v1${path}$`))
    expect((fetchMock.mock.calls[0][1] as RequestInit).method).toBe('DELETE')
  })

  it('names rules without a literal label by their label source', () => {
    expect(taggingRuleName(rule({}))).toBe('first object key')
    expect(taggingRuleName(rule({ labelFrom: 'value' }))).toBe('label from value')
    expect(taggingRuleName(rule({ labelFrom: 'literal', messageType: 'order' }))).toBe('order')
  })
})

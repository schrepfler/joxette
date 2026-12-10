// @vitest-environment jsdom
import { afterEach, describe, expect, it } from 'vitest'
import { cleanup, render, screen } from '@testing-library/react'
import { EntityOnlyNote, fieldPathsQuery, type TopicRuleSources } from './editorSources'

const sources = (s: Partial<TopicRuleSources>): TopicRuleSources => ({
  entityOnly: true, types: [], recordSource: { kind: 'topics', topics: ['feed'] }, fieldPaths: [], ready: true, ...s,
})

afterEach(cleanup)

describe('EntityOnlyNote', () => {
  it.each([
    ['a general topic', { entityOnly: false }, null],
    ['entity_only, still resolving its types', { ready: false }, /records entity_only: samples and field suggestions/],
    ['entity_only feeding types', { types: ['fixture', 'order'] }, /come from the fixture, order table/],
    ['entity_only feeding no type', {}, /feeds no entity type, so nothing is recorded/],
  ] as [string, Partial<TopicRuleSources>, RegExp | null][])('%s', (_n, s, text) => {
    const { container } = render(<EntityOnlyNote sources={sources(s)} />)
    if (text == null) expect(container.textContent).toBe('')
    else expect(screen.getByText(text)).toBeTruthy()
  })
})

describe('fieldPathsQuery', () => {
  it('one key per table, whichever editor asks', () => {
    expect(fieldPathsQuery({ entityType: 'fixture' }).queryKey).toEqual(['rule-editor', 'fields', 'entity', 'fixture'])
    expect(fieldPathsQuery({ topic: 'feed' }).queryKey).toEqual(['rule-editor', 'fields', 'topic', 'feed'])
  })
})

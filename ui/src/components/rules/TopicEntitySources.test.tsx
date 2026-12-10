// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from 'vitest'
import { cleanup, render, screen } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { TopicEntitySources } from './TopicEntitySources'

vi.mock('@tanstack/react-router', () => ({
  Link: ({ children, params }: { children: React.ReactNode; params: { topic: string; entityType: string } }) =>
    <a href={`/topics/${params.topic}/matchers/${params.entityType}`}>{children}</a>,
}))
vi.mock('../../api/client', () => ({
  entitiesApi: {
    list: async () => [{ entityType: 'fixture' }, { entityType: 'order' }],
    getSources: async (t: string) => (t === 'fixture' ? [{ topic: 'feed' }] : [{ topic: 'other' }]),
  },
}))

afterEach(() => cleanup())

describe('TopicEntitySources', () => {
  it('links one editor per entity type the topic feeds', async () => {
    render(<QueryClientProvider client={new QueryClient()}><TopicEntitySources topic="feed" /></QueryClientProvider>)
    const link = await screen.findByRole('link', { name: /fixture/ })
    expect(link.getAttribute('href')).toBe('/topics/feed/matchers/fixture')
    expect(screen.queryByRole('link', { name: /order/ })).toBeNull()
  })
})

// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from 'vitest'
import { cleanup, render, screen } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { TopicEntitySources } from './TopicEntitySources'

vi.mock('@tanstack/react-router', () => ({
  Link: ({ children, params }: { children: React.ReactNode; params: { topic: string; entityType: string } }) =>
    <a href={`/topics/${params.topic}/matchers/${params.entityType}`}>{children}</a>,
}))
const api = vi.hoisted(() => ({
  list: vi.fn(),
  getSources: vi.fn(),
}))
vi.mock('../../api/client', () => ({ entitiesApi: api }))

function renderIt() {
  render(<QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}><TopicEntitySources topic="feed" /></QueryClientProvider>)
}

afterEach(() => { cleanup(); vi.clearAllMocks() })

describe('TopicEntitySources', () => {
  it('links one editor per entity type the topic feeds', async () => {
    api.list.mockResolvedValue([{ entityType: 'fixture' }, { entityType: 'order' }])
    api.getSources.mockImplementation(async (t: string) => (t === 'fixture' ? [{ topic: 'feed' }] : [{ topic: 'other' }]))
    renderIt()
    const link = await screen.findByRole('link', { name: /fixture/ })
    expect(link.getAttribute('href')).toBe('/topics/feed/matchers/fixture')
    expect(screen.queryByRole('link', { name: /order/ })).toBeNull()
  })

  it('does not claim "no entity type" while loading', async () => {
    api.list.mockReturnValue(new Promise(() => {}))
    renderIt()
    expect(screen.queryByText(/feeds no entity type/)).toBeNull()
    expect(screen.queryByRole('list')).toBeNull()
  })

  it('shows an error, not the empty text, when a query fails', async () => {
    api.list.mockResolvedValue([{ entityType: 'fixture' }])
    api.getSources.mockRejectedValue(new Error('boom'))
    renderIt()
    expect((await screen.findByRole('alert')).textContent).toContain('boom')
    expect(screen.queryByText(/feeds no entity type/)).toBeNull()
  })

  it('says so, without a list, once settled with nothing fed', async () => {
    api.list.mockResolvedValue([{ entityType: 'order' }])
    api.getSources.mockResolvedValue([{ topic: 'other' }])
    renderIt()
    expect(await screen.findByText(/feeds no entity type/)).toBeTruthy()
    expect(screen.queryByRole('list')).toBeNull()
  })
})

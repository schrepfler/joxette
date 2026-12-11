// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from 'vitest'
import { cleanup, fireEvent, render, screen } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import type { PeekMessage } from '../../api/client'

const navigate = vi.hoisted(() => vi.fn())
vi.mock('@tanstack/react-router', () => ({ useNavigate: () => navigate }))
vi.mock('../AddTopicModal', () => ({ AddTopicModal: ({ defaultTopic }: { defaultTopic: string }) => <div>add {defaultTopic}</div> }))
const api = vi.hoisted(() => ({
  topicsApi: { get: vi.fn() },
  entitiesApi: { list: vi.fn(), getSources: vi.fn() },
}))
vi.mock('../../api/client', () => api)

import { BuildRuleMenu } from './BuildRuleMenu'
import { MAX_SUPPLIED_VALUE_CHARS } from './useSuppliedMessage'

const message = { partition: 0, offset: 5, timestamp: 't', key: 'k', value: '{"a":1}', valueEncoding: 'utf8' as const, headers: [] }
const wrap = (m: PeekMessage = message) => render(<QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}>
  <BuildRuleMenu topic="feed" message={m} /></QueryClientProvider>)

afterEach(() => { cleanup(); vi.clearAllMocks() })

describe('BuildRuleMenu', () => {
  it('offers the tagging editor and each entity type the topic feeds', async () => {
    api.topicsApi.get.mockResolvedValue({ topic: 'feed', mode: 'both' })
    api.entitiesApi.list.mockResolvedValue([{ entityType: 'fixture', buckets: 16 }, { entityType: 'other', buckets: 16 }])
    api.entitiesApi.getSources.mockImplementation(async (t: string) => (t === 'fixture' ? [{ topic: 'feed' }] : [{ topic: 'x' }]))
    wrap()
    fireEvent.click(await screen.findByRole('button', { name: 'Build a rule from this message…' }))
    expect(await screen.findByRole('menuitem', { name: 'Entity matchers · fixture' })).toBeTruthy()
    expect(screen.queryByRole('menuitem', { name: 'Entity matchers · other' })).toBeNull()
    fireEvent.click(screen.getByRole('menuitem', { name: 'Message tagging rules' }))
    expect(navigate).toHaveBeenCalledWith({
      href: '/topics/feed/tagging?data=message',
      state: { joxetteMessage: { key: 'k', value: '{"a":1}', valueEncoding: 'utf8', headers: [] } },
    })
  })

  it('an entity matchers item opens that type\'s editor with the message in router state only', async () => {
    api.topicsApi.get.mockResolvedValue({ topic: 'feed', mode: 'both' })
    api.entitiesApi.list.mockResolvedValue([{ entityType: 'fix ture', buckets: 16 }])
    api.entitiesApi.getSources.mockResolvedValue([{ topic: 'feed' }])
    wrap()
    fireEvent.click(await screen.findByRole('button', { name: 'Build a rule from this message…' }))
    fireEvent.click(await screen.findByRole('menuitem', { name: 'Entity matchers · fix ture' }))
    const arg = navigate.mock.calls[0][0] as { href: string }
    expect(arg.href).toBe('/topics/feed/matchers/fix%20ture?data=message')
    expect(arg.href).not.toContain('a%22')
  })

  it('a topic Joxette does not record offers to record it', async () => {
    api.topicsApi.get.mockRejectedValue(new Error('HTTP 404'))
    api.entitiesApi.list.mockResolvedValue([])
    wrap()
    fireEvent.click(await screen.findByRole('button', { name: 'Record this topic to build rules' }))
    expect(screen.getByText('add feed')).toBeTruthy()
  })

  it('a value over the preview limit is not handed over', async () => {
    api.topicsApi.get.mockResolvedValue({ topic: 'feed', mode: 'both' })
    api.entitiesApi.list.mockResolvedValue([])
    wrap({ ...message, value: 'x'.repeat(MAX_SUPPLIED_VALUE_CHARS + 1) })
    const button = await screen.findByRole('button', { name: 'Build a rule from this message…' }) as HTMLButtonElement
    expect(button.disabled).toBe(true)
    expect(screen.getByText(/over 1 MiB/)).toBeTruthy()
  })
})

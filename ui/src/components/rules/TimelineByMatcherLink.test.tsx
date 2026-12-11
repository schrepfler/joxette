// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from 'vitest'
import { act, cleanup, render, screen, waitFor } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { configApi } from '../../api/client'
import { parseStreamSearch } from '../stream/streamUrlState'
import { TimelineByMatcherLink, timelineByMatcherSearch } from './TimelineByMatcherLink'

vi.mock('@tanstack/react-router', () => ({
  Link: ({ to, search, children }: { to: string; search: Record<string, string>; children: string }) =>
    <a href={`${to}?${new URLSearchParams(search)}`}>{children}</a>,
}))

afterEach(() => { cleanup(); vi.restoreAllMocks() })

const mount = () => render(
  <QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}>
    <TimelineByMatcherLink topic="feed.fixture" type="fixture" />
  </QueryClientProvider>)

describe('timelineByMatcherSearch', () => {
  it('opens the topic with matcher lanes, as the timeline reads it back', () => {
    const search = `?${new URLSearchParams(timelineByMatcherSearch('feed.fixture', 'fixture'))}`
    expect(parseStreamSearch(search)).toMatchObject({ source: { kind: 'topics', topics: ['feed.fixture'] }, lanesBy: 'matcher:fixture' })
  })
})

describe('TimelineByMatcherLink', () => {
  it('links to the timeline by matcher when index reads are on', async () => {
    vi.spyOn(configApi, 'getRuntime').mockResolvedValue({ deployment: { index: { enabled: true, readEnabled: true } }, domain: {} } as never)
    mount()
    const link = await screen.findByRole('link', { name: 'Open in timeline by matcher' })
    expect(link.getAttribute('href')).toContain('lanes=matcher%3Afixture')
  })

  it.each([
    [{ enabled: true, readEnabled: false }],
    [undefined],
  ])('is absent for index %j', async index => {
    const spy = vi.spyOn(configApi, 'getRuntime').mockResolvedValue({ deployment: { index }, domain: {} } as never)
    mount()
    await waitFor(() => expect(spy).toHaveBeenCalled())
    await act(async () => { await Promise.resolve() })
    expect(screen.queryByRole('link', { name: 'Open in timeline by matcher' })).toBeNull()
  })
})

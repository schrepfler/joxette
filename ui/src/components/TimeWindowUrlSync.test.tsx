// @vitest-environment jsdom
import { describe, it, expect, beforeEach } from 'vitest'
import { act, render, waitFor } from '@testing-library/react'
import type { FC } from 'react'
import {
  Outlet, RouterProvider, createMemoryHistory, createRootRoute, createRoute, createRouter,
} from '@tanstack/react-router'
import { TimeWindowUrlSync } from './TimeWindowUrlSync'
import { DEFAULT_SPAN_MS, goLive, setWindow, timeWindowStore } from '../stores/timeWindow'

const FROM = '2026-12-05T10:00:00.000Z'
const TO = '2026-12-05T11:00:00.000Z'
// The app registers its own router type globally; this test builds a separate tree.
const Provider = RouterProvider as unknown as FC<{ router: unknown }>

function renderAt(path: string) {
  const root = createRootRoute({ component: () => <><TimeWindowUrlSync /><Outlet /></> })
  const children = [
    createRoute({ getParentRoute: () => root, path: '/', component: () => <div>home</div> }),
    createRoute({ getParentRoute: () => root, path: '/other', component: () => <div>other</div> }),
  ]
  const router = createRouter({
    routeTree: root.addChildren(children),
    history: createMemoryHistory({ initialEntries: [path] }),
  })
  render(<Provider router={router} />)
  return router
}

beforeEach(() => {
  timeWindowStore.setState(() => ({ live: true, from: null, to: null, spanMs: DEFAULT_SPAN_MS }))
})

describe('TimeWindowUrlSync', () => {
  it('unpins the window from a URL with from and to', async () => {
    renderAt(`/?from=${FROM}&to=${TO}`)

    await waitFor(() => expect(timeWindowStore.state.live).toBe(false))
    expect(timeWindowStore.state.from).toBe(Date.parse(FROM))
    expect(timeWindowStore.state.to).toBe(Date.parse(TO))
  })

  it('stays live without them', async () => {
    const router = renderAt('/')

    await waitFor(() => expect(router.state.status).toBe('idle'))
    expect(timeWindowStore.state.live).toBe(true)
  })

  it('writes an unpinned window into the URL and Live removes it', async () => {
    const router = renderAt('/')
    await waitFor(() => expect(router.state.status).toBe('idle'))

    act(() => setWindow(Date.parse(FROM), Date.parse(TO)))
    await waitFor(() => expect(new URLSearchParams(router.history.location.search).get('from')).toBe(FROM))

    act(() => goLive())
    await waitFor(() => expect(router.history.location.search).not.toContain('from='))
  })

  it('keeps a past window when navigating to a page without params', async () => {
    const router = renderAt(`/?from=${FROM}&to=${TO}`)
    await waitFor(() => expect(timeWindowStore.state.live).toBe(false))

    act(() => router.history.push('/other'))

    await waitFor(() => {
      expect(router.history.location.pathname).toBe('/other')
      expect(new URLSearchParams(router.history.location.search).get('to')).toBe(TO)
    })
    expect(timeWindowStore.state.live).toBe(false)
  })
})

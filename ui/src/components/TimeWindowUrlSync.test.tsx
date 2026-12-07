// @vitest-environment jsdom
import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest'
import { act, cleanup, render, waitFor } from '@testing-library/react'
import type { FC } from 'react'
import {
  Outlet, RouterProvider, createMemoryHistory, createRootRoute, createRoute, createRouter,
} from '@tanstack/react-router'
import { TimeWindowBar } from './TimeWindowBar'
import { TimeWindowUrlSync } from './TimeWindowUrlSync'
import { DEFAULT_SPAN_MS, goLive, setWindow, timeWindowStore } from '../stores/timeWindow'

const FROM = '2026-12-05T10:00:00.000Z'
const TO = '2026-12-05T11:00:00.000Z'
// The app registers its own router type globally; this test builds a separate tree.
const Provider = RouterProvider as unknown as FC<{ router: unknown }>

function renderAt(path: string) {
  return renderAtQ(path).router
}

function renderAtQ(path: string) {
  const root = createRootRoute({ component: () => <><TimeWindowUrlSync /><TimeWindowBar /><Outlet /></> })
  const children = [
    createRoute({ getParentRoute: () => root, path: '/', component: () => <div>home</div> }),
    createRoute({ getParentRoute: () => root, path: '/other', component: () => <div>other</div> }),
  ]
  const router = createRouter({
    routeTree: root.addChildren(children),
    history: createMemoryHistory({ initialEntries: [path] }),
  })
  const r = render(<Provider router={router} />)
  return { router, ...r }
}

afterEach(cleanup)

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

  it('writing the window into the URL does not reset the page scroll', async () => {
    const router = renderAt('/')
    await waitFor(() => expect(router.state.status).toBe('idle'))
    const scrollTo = vi.spyOn(window, 'scrollTo').mockImplementation(() => {})
    try {
      act(() => setWindow(Date.parse(FROM), Date.parse(TO)))
      await waitFor(() => expect(new URLSearchParams(router.history.location.search).get('from')).toBe(FROM))
      await new Promise(r => setTimeout(r, 50))
      expect(scrollTo).not.toHaveBeenCalled()
      // A real navigation afterwards still scrolls to the top.
      await act(async () => { await router.navigate({ to: '/other' as never }) })
      await waitFor(() => expect(scrollTo).toHaveBeenCalled())
    } finally { scrollTo.mockRestore() }
  })

  it('m1: back navigation drops a pending pinned move instead of writing it onto the restored entry', async () => {
    const router = renderAt(`/?from=${FROM}&to=${TO}`)
    await waitFor(() => expect(timeWindowStore.state.live).toBe(false))
    act(() => router.history.push('/other?x=1'))
    await waitFor(() => expect(router.history.location.pathname).toBe('/other'))
    const W2 = [Date.parse(FROM) + 600_000, Date.parse(TO) + 600_000] as const
    act(() => setWindow(W2[0], W2[1]))   // pending: the settle delay has not elapsed
    act(() => router.history.back())
    await waitFor(() => expect(router.history.location.pathname).toBe('/'))
    vi.useFakeTimers()
    try { await act(async () => { await vi.advanceTimersByTimeAsync(1000) }) } finally { vi.useRealTimers() }
    const q = new URLSearchParams(router.history.location.search)
    expect(q.get('from')).toBe(FROM)
    expect(q.get('to')).toBe(TO)
    expect(timeWindowStore.state.from).toBe(Date.parse(FROM))
  })

  it('m1: unmounting flushes a pending move', async () => {
    const r = renderAtQ(`/?from=${FROM}&to=${TO}`)
    await waitFor(() => expect(timeWindowStore.state.live).toBe(false))
    const W2 = new Date(Date.parse(FROM) + 600_000).toISOString()
    act(() => setWindow(Date.parse(W2), Date.parse(TO) + 600_000))
    expect(new URLSearchParams(r.router.history.location.search).get('from')).toBe(FROM)
    r.unmount()
    expect(new URLSearchParams(r.router.history.location.search).get('from')).toBe(W2)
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

  it('a sibling consumer shows the past window on first load', async () => {
    const { findByTestId } = renderAtQ(`/?from=${FROM}&to=${TO}`)
    const live = await findByTestId('time-window-live')
    await waitFor(() => expect((live as HTMLButtonElement).disabled).toBe(false))
  })

  it('sets the store on a later URL change carrying from and to', async () => {
    const router = renderAt('/')
    await waitFor(() => expect(router.state.status).toBe('idle'))

    act(() => router.history.push(`/other?from=${FROM}&to=${TO}`))

    await waitFor(() => expect(timeWindowStore.state.live).toBe(false))
    expect(timeWindowStore.state.from).toBe(Date.parse(FROM))
  })

  it('ignores a malformed URL', async () => {
    const router = renderAt('/?from=garbage&to=nope')
    await waitFor(() => expect(router.state.status).toBe('idle'))
    expect(timeWindowStore.state.live).toBe(true)
  })

  it('writes an unpinned store back on a first run with no params', async () => {
    setWindow(Date.parse(FROM), Date.parse(TO))
    const router = renderAt('/')
    await waitFor(() => expect(new URLSearchParams(router.history.location.search).get('from')).toBe(FROM))
  })

  it('coalesces a burst of window changes into a few history writes, ending on the final window', async () => {
    const router = renderAt('/?keep=1')
    await waitFor(() => expect(router.state.status).toBe('idle'))
    const replace = vi.spyOn(router.history, 'replace')
    const start = Date.parse(FROM)
    act(() => {
      for (let i = 0; i < 100; i++) setWindow(start + i * 1000, start + i * 1000 + 3_600_000)
    })
    const last = start + 99 * 1000
    await waitFor(() => expect(new URLSearchParams(router.history.location.search).get('from')).toBe(new Date(last).toISOString()))
    expect(new URLSearchParams(router.history.location.search).get('to')).toBe(new Date(last + 3_600_000).toISOString())
    expect(new URLSearchParams(router.history.location.search).get('keep')).toBe('1')
    expect(replace.mock.calls.length).toBeGreaterThanOrEqual(1)
    expect(replace.mock.calls.length).toBeLessThanOrEqual(2)
  })

  it('writes a pending window on pointerup without waiting for it to settle', async () => {
    const router = renderAt(`/?from=${FROM}&to=${TO}`)
    await waitFor(() => expect(timeWindowStore.state.from).toBe(Date.parse(FROM)))
    const moved = Date.parse(FROM) + 60_000
    act(() => setWindow(moved, moved + 3_600_000))
    expect(new URLSearchParams(router.history.location.search).get('from')).toBe(FROM)   // still pending
    act(() => { window.dispatchEvent(new Event('pointerup')) })
    expect(new URLSearchParams(router.history.location.search).get('from')).toBe(new Date(moved).toISOString())
  })

  it('writes a switch between live and pinned at once', async () => {
    const router = renderAt('/')
    await waitFor(() => expect(router.state.status).toBe('idle'))
    act(() => setWindow(Date.parse(FROM), Date.parse(TO)))
    expect(new URLSearchParams(router.history.location.search).get('from')).toBe(FROM)
    act(() => goLive())
    expect(router.history.location.search).not.toContain('from=')
  })

  it('another URL write while a window write is pending does not snap the store back', async () => {
    const router = renderAt(`/?from=${FROM}&to=${TO}`)
    await waitFor(() => expect(timeWindowStore.state.from).toBe(Date.parse(FROM)))
    const moved = Date.parse(FROM) + 60_000
    act(() => setWindow(moved, moved + 3_600_000))
    // e.g. the stream timeline writes ?sel= while the window write is still pending
    act(() => { router.history.replace(`/${router.history.location.search}&sel=a`) })
    await waitFor(() => expect(new URLSearchParams(router.history.location.search).get('sel')).toBe('a'))
    expect(timeWindowStore.state.from).toBe(moved)
    await waitFor(() => expect(new URLSearchParams(router.history.location.search).get('from')).toBe(new Date(moved).toISOString()))
    expect(timeWindowStore.state.from).toBe(moved)
    expect(new URLSearchParams(router.history.location.search).get('sel')).toBe('a')
  })
})

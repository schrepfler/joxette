// @vitest-environment jsdom
import { afterEach, expect, it, vi } from 'vitest'
import { cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'

vi.mock('./SolEditor', () => ({ SolEditor: () => null }))
import { SolQueryPanel } from './SolQueryPanel'

const calls: { url: string; signal?: AbortSignal | null }[] = []
const isMatch = (u: string) => /\/topics\/orders\/sol-match/.test(u)

function stub(match: (init?: RequestInit) => Promise<Response>) {
  calls.length = 0
  vi.stubGlobal('fetch', vi.fn((url: string, init?: RequestInit) => {
    calls.push({ url: String(url), signal: init?.signal })
    return isMatch(String(url)) ? match(init) : Promise.resolve(new Response('[]', { headers: { 'Content-Type': 'application/json' } }))
  }))
}

/** Never answers; rejects as fetch does once its signal aborts. */
const hang = (init?: RequestInit) => new Promise<Response>((_, reject) =>
  init?.signal?.addEventListener('abort', () => reject(new DOMException('aborted', 'AbortError'))))

function open() {
  return render(
    <QueryClientProvider client={new QueryClient()}><SolQueryPanel mode="topic" topic="orders" /></QueryClientProvider>)
}

const cancelsFor = () => {
  const id = new URL(calls.find((c) => isMatch(c.url))!.url, 'http://x').searchParams.get('requestId')
  return calls.filter((c) => c.url.endsWith(`/timeline/requests/${id}/cancel`)).length
}

afterEach(() => { cleanup(); vi.unstubAllGlobals() })

it.each(['Cancel', 'leaving'])('%s stops a running topic query on the server, without an error', async (how) => {
  stub(hang)
  const { unmount } = open()
  fireEvent.click(screen.getByRole('button', { name: /run/i }))
  const cancel = await screen.findByRole('button', { name: 'Cancel' })
  await waitFor(() => expect(calls.some((c) => isMatch(c.url))).toBe(true))

  if (how === 'Cancel') fireEvent.click(cancel)
  else unmount()

  expect(cancelsFor()).toBe(1)
  if (how === 'Cancel') await waitFor(() => expect(screen.queryByRole('button', { name: 'Cancel' })).toBeNull())
  expect(screen.queryByText(/abort/i)).toBeNull()
})

it.each([['2026-12-05T10:00:00Z', true], [null, false]])('says how far a query searched (%s)', async (searchedUntil, shown) => {
  stub(() => Promise.resolve(new Response(JSON.stringify(
    { records: [], matched: false, unexpectedNulls: [], tags: {}, sequenceLength: 0, searchedUntil }))))
  open()
  fireEvent.click(screen.getByRole('button', { name: /run/i }))
  await screen.findByText('○ No match')
  expect(screen.queryByText(/up to 2026-12-05 10:00:00 UTC/) !== null).toBe(shown)
})

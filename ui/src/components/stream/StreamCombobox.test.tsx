// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from 'vitest'
import { act, cleanup, fireEvent, render, screen } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { useState } from 'react'
import { StreamCombobox, SUGGEST_DEBOUNCE_MS } from './StreamCombobox'
import { StreamUnavailableError } from '../../api/streamTimeline'

function Host({ suggest, onCommit }: { suggest: (t: string) => Promise<{ value: string }[]>; onCommit: (v: string) => void }) {
  const [v, setV] = useState('')
  return (
    <QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}>
      <StreamCombobox label="Value" value={v} onChange={setV} onCommit={onCommit} suggest={t => suggest(t)} suggestKey={['t']} />
    </QueryClientProvider>
  )
}

afterEach(() => { cleanup(); vi.useRealTimers() })

describe('StreamCombobox', () => {
  it('debounces, lists options, moves with the arrows and commits with Enter', async () => {
    vi.useFakeTimers()
    const suggest = vi.fn(async (t: string) => [{ value: `${t}1` }, { value: `${t}2` }])
    const onCommit = vi.fn()
    render(<Host suggest={suggest} onCommit={onCommit} />)
    const box = screen.getByRole('combobox', { name: 'Value' })
    fireEvent.focus(box)
    fireEvent.change(box, { target: { value: 'a' } })
    fireEvent.change(box, { target: { value: 'ab' } })
    await act(async () => { await vi.advanceTimersByTimeAsync(SUGGEST_DEBOUNCE_MS) })
    // TanStack Query delivers the result on a zero-delay timer, also faked here.
    await act(async () => { await vi.advanceTimersByTimeAsync(0) })
    expect(suggest).toHaveBeenLastCalledWith('ab')
    expect(suggest.mock.calls.filter(c => c[0] === 'a')).toHaveLength(0)
    expect(box.getAttribute('aria-expanded')).toBe('true')
    fireEvent.keyDown(box, { key: 'ArrowDown' })
    fireEvent.keyDown(box, { key: 'ArrowDown' })
    expect(box.getAttribute('aria-activedescendant')).toBe(screen.getAllByRole('option')[1].id)
    fireEvent.keyDown(box, { key: 'Enter' })
    expect(onCommit).toHaveBeenCalledWith('ab2')
  })

  it('commits free text with Enter and closes with Escape', async () => {
    const onCommit = vi.fn()
    render(<Host suggest={async () => []} onCommit={onCommit} />)
    const box = screen.getByRole('combobox', { name: 'Value' })
    fireEvent.focus(box)
    fireEvent.change(box, { target: { value: 'free' } })
    fireEvent.keyDown(box, { key: 'Escape' })
    expect(box.getAttribute('aria-expanded')).toBe('false')
    fireEvent.keyDown(box, { key: 'Enter' })
    expect(onCommit).toHaveBeenCalledWith('free')
  })

  it('says suggestions are unavailable on a 503 and keeps free text', async () => {
    render(<Host suggest={async () => { throw new StreamUnavailableError('timed out') }} onCommit={() => {}} />)
    const box = screen.getByRole('combobox', { name: 'Value' })
    fireEvent.focus(box)
    expect(await screen.findByText('Suggestions unavailable')).toBeTruthy()
    fireEvent.change(box, { target: { value: 'x' } })
    expect((box as HTMLInputElement).value).toBe('x')
  })
})

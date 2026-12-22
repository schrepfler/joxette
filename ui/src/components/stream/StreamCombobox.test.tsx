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

  it('lists the local options first and the requested ones after them once the text settles', async () => {
    vi.useFakeTimers()
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    const suggest = vi.fn(async (t: string) => [{ value: `r-${t}`, group: 'Remote' }])
    function Both() {
      const [v, setV] = useState('')
      return (
        <QueryClientProvider client={client}>
          <StreamCombobox label="Both" value={v} onChange={setV} onCommit={() => {}}
            localOptions={t => [{ value: `l-${t}`, group: 'Local' }]} suggest={t => suggest(t)} suggestKey={['both']} />
        </QueryClientProvider>
      )
    }
    render(<Both />)
    const box = screen.getByRole('combobox', { name: 'Both' })
    fireEvent.focus(box)
    fireEvent.change(box, { target: { value: 'x' } })
    expect(screen.getAllByRole('option').map(o => o.textContent)).toEqual(['l-x'])
    await act(async () => { await vi.advanceTimersByTimeAsync(SUGGEST_DEBOUNCE_MS) })
    await act(async () => { await vi.advanceTimersByTimeAsync(0) })
    expect(screen.getAllByRole('option').map(o => o.textContent)).toEqual(['l-x', 'r-x'])
    expect([...document.querySelectorAll('.sv-combo-group')].map(g => g.textContent)).toEqual(['Local', 'Remote'])
  })

  it('clears the active option when the options change under it', async () => {
    const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    const two = async () => [{ value: 'x1' }, { value: 'x2' }]
    const one = async () => [{ value: 'y1' }]
    const view = (k: string, s: () => Promise<{ value: string }[]>) => (
      <QueryClientProvider client={qc}>
        <StreamCombobox label="Value" value="" onChange={() => {}} onCommit={() => {}} suggest={s} suggestKey={[k]} />
      </QueryClientProvider>
    )
    const { rerender } = render(view('a', two))
    const box = screen.getByRole('combobox', { name: 'Value' })
    fireEvent.focus(box)
    await screen.findByRole('option', { name: 'x2' })
    fireEvent.keyDown(box, { key: 'ArrowDown' })
    fireEvent.keyDown(box, { key: 'ArrowDown' })
    expect(box.getAttribute('aria-activedescendant')).toBe(screen.getByRole('option', { name: 'x2' }).id)
    rerender(view('b', one))
    await screen.findByRole('option', { name: 'y1' })
    expect(box.getAttribute('aria-activedescendant')).toBeNull()
  })

  it('lists local options at once, without a query', () => {
    const onCommit = vi.fn()
    render(
      <StreamCombobox label="Path" value="$.s" onChange={() => {}} onCommit={onCommit}
        localOptions={t => [{ value: `${t}tatus` }]} />,
    )
    const box = screen.getByRole('combobox', { name: 'Path' })
    fireEvent.focus(box)
    fireEvent.mouseDown(screen.getByRole('option', { name: '$.status' }))
    expect(onCommit).toHaveBeenCalledWith('$.status')
  })

  it.each([['click'], ['keyboard']])('onPick takes a picked option (%s) instead of onCommit; Enter on free text still commits', how => {
    const onCommit = vi.fn()
    const onPick = vi.fn()
    const onChange = vi.fn()
    render(
      <StreamCombobox label="Path" value="$.s" onChange={onChange} onCommit={onCommit} onPick={onPick}
        localOptions={t => [{ value: `${t}tatus` }]} />,
    )
    const box = screen.getByRole('combobox', { name: 'Path' })
    fireEvent.focus(box)
    if (how === 'click') fireEvent.mouseDown(screen.getByRole('option', { name: '$.status' }))
    else {
      fireEvent.keyDown(box, { key: 'ArrowDown' })
      fireEvent.keyDown(box, { key: 'Enter' })
    }
    expect(onChange).toHaveBeenCalledWith('$.status')
    expect(onPick).toHaveBeenCalledWith('$.status')
    expect(onCommit).not.toHaveBeenCalled()
    fireEvent.keyDown(box, { key: 'Enter' })
    expect(onCommit).toHaveBeenCalledWith('$.s')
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

  it.each([false, true])('typing drops the highlight, even when the options stay the same (quiet: %s)', quiet => {
    const onCommit = vi.fn()
    const Local = () => {
      const [v, setV] = useState('')
      return <StreamCombobox quiet={quiet} label="Value" value={v} onChange={setV} onCommit={onCommit}
        localOptions={t => ['pro', 'premium'].filter(o => o.includes(t)).map(value => ({ value }))} />
    }
    render(<Local />)
    const box = screen.getByRole('combobox', { name: 'Value' }) as HTMLInputElement
    fireEvent.focus(box)
    fireEvent.keyDown(box, { key: 'ArrowDown' })
    fireEvent.change(box, { target: { value: 'pr' } })
    expect(screen.getAllByRole('option')).toHaveLength(2)
    expect(box.getAttribute('aria-activedescendant')).toBeNull()
    fireEvent.keyDown(box, { key: 'Enter' })
    expect(onCommit.mock.calls).toEqual([['pr']])
    expect(box.value).toBe('pr')
    // picking after typing still works: the first ArrowDown opens the closed list
    fireEvent.keyDown(box, { key: 'ArrowDown' })
    fireEvent.keyDown(box, { key: 'ArrowDown' })
    fireEvent.keyDown(box, { key: 'ArrowDown' })
    fireEvent.keyDown(box, { key: 'Enter' })
    expect(onCommit).toHaveBeenLastCalledWith('premium')
    expect(box.value).toBe('premium')
  })

  describe('quiet', () => {
    const setup = (plain = false) => {
      const outer = vi.fn()
      const Quiet = () => {
        const [v, setV] = useState('')
        return (
          <div onKeyDown={outer}>
            <StreamCombobox quiet plain={plain} label="Value" value={v} onChange={setV} onCommit={() => {}}
              localOptions={t => ['pro', 'free'].filter(o => o.includes(t)).map(value => ({ value }))} inputProps={{ id: 'x', disabled: false, className: 'mine' }} />
          </div>
        )
      }
      render(<Quiet />)
      return { outer, box: screen.getByLabelText('Value') as HTMLInputElement }
    }

    it('shows no list without a suggestion, and Escape then goes on', () => {
      const { outer, box } = setup()
      expect([box.id, box.className]).toEqual(['x', 'mine'])
      fireEvent.focus(box)
      expect(screen.getAllByRole('option')).toHaveLength(2)
      fireEvent.keyDown(box, { key: 'Escape' })
      expect(outer).not.toHaveBeenCalled()
      fireEvent.change(box, { target: { value: 'other' } })
      expect(screen.queryByRole('listbox')).toBeNull()
      expect(box.getAttribute('aria-expanded')).toBe('false')
      fireEvent.keyDown(box, { key: 'Escape' })
      expect(outer).toHaveBeenCalledTimes(1)
    })

    it('a click opens the list again after a pick', () => {
      const { box } = setup()
      fireEvent.focus(box)
      fireEvent.mouseDown(screen.getByRole('option', { name: 'pro' }))
      expect(screen.queryByRole('listbox')).toBeNull()
      fireEvent.click(box)
      expect(screen.getByRole('option', { name: 'pro' })).toBeTruthy()
    })

    it('plain is a text input that leaves every key alone', () => {
      const { outer, box } = setup(true)
      fireEvent.focus(box)
      fireEvent.change(box, { target: { value: 'p' } })
      expect(screen.queryByRole('listbox')).toBeNull()
      expect(box.getAttributeNames().filter(n => n === 'role' || n.startsWith('aria-'))).toEqual(['aria-label'])
      for (const key of ['ArrowDown', 'Enter', 'Escape']) expect(fireEvent.keyDown(box, { key })).toBe(true)
      expect(outer).toHaveBeenCalledTimes(3)
    })
  })
})

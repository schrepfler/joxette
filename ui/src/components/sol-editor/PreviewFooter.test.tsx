// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from 'vitest'
import { cleanup, fireEvent, render, screen } from '@testing-library/react'
import type { SolBatchResult } from '../../api/client'
import { PreviewFooter } from './PreviewFooter'

afterEach(cleanup)

const result = { totalSequences: 500, entityTotal: 5364, matchedSequences: 160, originalTotalMs: 11_400_000, replayedTotalMs: 1_320_000 } as SolBatchResult

describe('PreviewFooter', () => {
  it('reads the totals and calls onSpeed', () => {
    const onSpeed = vi.fn()
    render(<PreviewFooter result={result} speed={1} onSpeed={onSpeed} pending={false} onLoadMore={() => {}} />)
    expect(screen.getByText('500 of 5364 entities · 160 matched (would replay) · 3h10m → 22m (×1)')).toBeTruthy()
    const select = screen.getByRole('combobox') as HTMLSelectElement
    expect([...select.options].map((o) => o.value)).toEqual(['0.5', '1', '2', '5', '10'])
    fireEvent.change(select, { target: { value: '5' } })
    expect(onSpeed).toHaveBeenCalledWith(5)
  })

  it('marks pending as busy and tolerates no result', () => {
    const { container } = render(<PreviewFooter result={null} speed={1} onSpeed={() => {}} pending onLoadMore={() => {}} />)
    expect(container.firstElementChild!.getAttribute('aria-busy')).toBe('true')
  })

  it('loads the next page on click, and disables the button when all is loaded or pending', () => {
    const onLoadMore = vi.fn()
    const r = { ...result, totalSequences: 100, entityTotal: 5364, matchedSequences: 24 } as SolBatchResult
    const { rerender } = render(<PreviewFooter result={r} speed={1} onSpeed={() => {}} pending={false} onLoadMore={onLoadMore} />)
    expect(screen.getByText(/^100 of 5364 entities · 24 matched \(would replay\) · /)).toBeTruthy()
    fireEvent.click(screen.getByRole('button', { name: 'Load next 100' }))
    expect(onLoadMore).toHaveBeenCalledTimes(1)

    rerender(<PreviewFooter result={{ ...r, totalSequences: 5364 }} speed={1} onSpeed={() => {}} pending={false} onLoadMore={onLoadMore} />)
    const done = screen.getByRole('button', { name: 'Load next 100' }) as HTMLButtonElement
    expect(done.disabled).toBe(true)
    expect(done.title).toBe('All entities loaded')

    rerender(<PreviewFooter result={r} speed={1} onSpeed={() => {}} pending onLoadMore={onLoadMore} />)
    expect((screen.getByRole('button', { name: 'Load next 100' }) as HTMLButtonElement).disabled).toBe(true)
  })
})

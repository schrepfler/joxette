// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from 'vitest'
import { cleanup, fireEvent, render, screen } from '@testing-library/react'
import type { SolBatchResult } from '../../api/client'
import { PreviewFooter } from './PreviewFooter'

afterEach(cleanup)

const result = { totalSequences: 500, matchedSequences: 160, originalTotalMs: 11_400_000, replayedTotalMs: 1_320_000 } as SolBatchResult

describe('PreviewFooter', () => {
  it('reads the totals and calls onSpeed', () => {
    const onSpeed = vi.fn()
    render(<PreviewFooter result={result} speed={1} onSpeed={onSpeed} pending={false} />)
    expect(screen.getByText('500 sequences · 160 matched (would replay) · 3h10m → 22m (×1)')).toBeTruthy()
    const select = screen.getByRole('combobox') as HTMLSelectElement
    expect([...select.options].map((o) => o.value)).toEqual(['0.5', '1', '2', '5', '10'])
    fireEvent.change(select, { target: { value: '5' } })
    expect(onSpeed).toHaveBeenCalledWith(5)
  })

  it('marks pending as busy and tolerates no result', () => {
    const { container } = render(<PreviewFooter result={null} speed={1} onSpeed={() => {}} pending />)
    expect(container.firstElementChild!.getAttribute('aria-busy')).toBe('true')
  })
})

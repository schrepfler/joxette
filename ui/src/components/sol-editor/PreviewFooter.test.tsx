// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from 'vitest'
import { cleanup, fireEvent, render, screen } from '@testing-library/react'
import type { SolBatchResult } from '../../api/client'
import { PreviewFooter, type PreviewFooterProps } from './PreviewFooter'

afterEach(cleanup)

const result = { totalSequences: 500, entityTotal: 5364, matchedSequences: 160, originalTotalMs: 11_400_000, replayedTotalMs: 1_320_000 } as SolBatchResult

const props = (over: Partial<PreviewFooterProps> = {}): PreviewFooterProps => ({
  result, rowCount: 160, atEnd: false, speed: 1, onSpeed: () => {}, pending: false, unmatched: false, onUnmatched: () => {}, ...over,
})

describe('PreviewFooter', () => {
  it('reads the totals and calls onSpeed', () => {
    const onSpeed = vi.fn()
    render(<PreviewFooter {...props({ onSpeed })} />)
    expect(screen.getByText('500 of 5364 entities scanned · 160 matched · 3h10m → 22m (×1)')).toBeTruthy()
    const select = screen.getByRole('combobox') as HTMLSelectElement
    expect([...select.options].map((o) => o.value)).toEqual(['0.5', '1', '2', '5', '10'])
    fireEvent.change(select, { target: { value: '5' } })
    expect(onSpeed).toHaveBeenCalledWith(5)
  })

  it.each<[string, Partial<PreviewFooterProps>, string]>([
    ['scanning', { result: { ...result, totalSequences: 100, matchedSequences: 24 } as SolBatchResult, rowCount: 24 },
      '100 of 5364 entities scanned · 24 matched · 3h10m → 22m (×1)'],
    ['at the end', { result: { ...result, totalSequences: 5364 } as SolBatchResult, atEnd: true },
      'all 5364 entities scanned · 160 matched · 3h10m → 22m (×1)'],
    ['at the end without rows', { result: { ...result, totalSequences: 5364, matchedSequences: 0 } as SolBatchResult, atEnd: true, rowCount: 0 },
      'no matches in 5364 entities scanned'],
  ])('%s', (_, over, text) => {
    render(<PreviewFooter {...props(over)} />)
    expect(screen.getByTestId('preview-status').textContent).toBe(text)
  })

  it('rowsModeCountLine', () => {
    render(<PreviewFooter {...props({ pieces: { pieces: 3, entities: 1 } })} />)
    expect(screen.getByTestId('preview-status').textContent)
      .toBe('3 pieces of 1 entities · 500 of 5364 entities scanned · 160 matched · 3h10m → 22m (×1)')
  })

  it('marks pending as busy and tolerates no result', () => {
    const { container } = render(<PreviewFooter {...props({ result: null, pending: true })} />)
    expect(container.firstElementChild!.getAttribute('aria-busy')).toBe('true')
    expect(screen.queryByTestId('preview-status')).toBeNull()
  })

  it('has no Load next 100 button and toggles Include unmatched', () => {
    const onUnmatched = vi.fn()
    const { rerender } = render(<PreviewFooter {...props({ onUnmatched })} />)
    expect(screen.queryByRole('button', { name: 'Load next 100' })).toBeNull()
    const toggle = screen.getByRole('checkbox', { name: 'Include unmatched' }) as HTMLInputElement
    expect(toggle.checked).toBe(false)
    fireEvent.click(toggle)
    expect(onUnmatched).toHaveBeenCalledWith(true)
    rerender(<PreviewFooter {...props({ onUnmatched, unmatched: true })} />)
    expect((screen.getByRole('checkbox', { name: 'Include unmatched' }) as HTMLInputElement).checked).toBe(true)
  })

  it('offers Keep scanning only when given and not at the end', () => {
    const onKeepScanning = vi.fn()
    const { rerender } = render(<PreviewFooter {...props()} />)
    expect(screen.queryByRole('button', { name: 'Keep scanning' })).toBeNull()
    rerender(<PreviewFooter {...props({ onKeepScanning })} />)
    fireEvent.click(screen.getByRole('button', { name: 'Keep scanning' }))
    expect(onKeepScanning).toHaveBeenCalledTimes(1)
    rerender(<PreviewFooter {...props({ onKeepScanning, atEnd: true })} />)
    expect(screen.queryByRole('button', { name: 'Keep scanning' })).toBeNull()
  })

  it('speedOnly leaves only Speed', () => {
    const onSpeed = vi.fn()
    render(<PreviewFooter {...props({ speedOnly: true, onSpeed, onKeepScanning: () => {}, onRetry: () => {}, moreError: 'x' })} />)
    expect(screen.queryByTestId('preview-status')).toBeNull()
    expect(screen.queryByTestId('preview-more-error')).toBeNull()
    expect(screen.queryByRole('checkbox')).toBeNull()
    expect(screen.queryAllByRole('button')).toHaveLength(0)
    fireEvent.change(screen.getByRole('combobox', { name: 'Speed' }), { target: { value: '2' } })
    expect(onSpeed).toHaveBeenCalledWith(2)
  })
})

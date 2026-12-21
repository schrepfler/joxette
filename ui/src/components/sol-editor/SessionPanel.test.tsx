// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { act, cleanup, fireEvent, render, screen, within } from '@testing-library/react'
import type { SolSegment, SolSequenceExample } from '../../api/client'
import { SOL_TAG_PALETTE } from '../sol-colors'
import { SessionPanel } from './SessionPanel'
import { NOTHING_TO_PLAY } from './scrubber'
import { EXAMPLE_EXTRAS, recordedOf } from './testFixtures'

const seg = (
  kind: SolSegment['kind'], label: string | null, element: number | null, from: number, to: number, originalMs: number, replayedMs: number,
): SolSegment => ({ kind, label, element, from, to, count: to - from, firstTs: null, lastTs: null, originalMs, replayedMs })

const example = (over: Partial<SolSequenceExample> = {}): SolSequenceExample => ({
  entityId: 'o1', events: ['a', 'b', 'c'], tags: {}, matched: true, truncated: false,
  segments: [seg('prefix', null, null, 0, 1, 2000, 2000), seg('gap', null, 1, 1, 2, 60000, 0), seg('tag', 'checkout', 2, 2, 3, 1000, 1000)],
  timestamps: [], originalTotalMs: 63000, replayedTotalMs: 3000, ...EXAMPLE_EXTRAS,
  recorded: recordedOf(['a', 'b', 'c']), sources: [0, 1, 2], offsetsMs: [0, 2000, 2500], ...over,
})
const tagColors = { checkout: SOL_TAG_PALETTE[1] }
const show = (examples: SolSequenceExample[], row: number | 'merged' = 0, onRow = vi.fn(), dimmed = false) =>
  render(<SessionPanel examples={examples} row={row} onRow={onRow} tagColors={tagColors} speed={1} dimmed={dimmed} />)

let now = 0
let frames: FrameRequestCallback[] = []
beforeEach(() => {
  now = 0
  frames = []
  vi.spyOn(performance, 'now').mockImplementation(() => now)
  vi.stubGlobal('requestAnimationFrame', (cb: FrameRequestCallback) => { frames.push(cb); return frames.length })
  vi.stubGlobal('cancelAnimationFrame', () => { frames = [] })
})
afterEach(() => { cleanup(); vi.restoreAllMocks(); vi.unstubAllGlobals() })

const runFrame = (advanceMs: number) => act(() => {
  now += advanceMs
  const cbs = frames
  frames = []
  cbs.forEach((cb) => cb(now))
})
const range = () => screen.getByRole('slider', { name: 'Playhead' }) as HTMLInputElement

describe('SessionPanel', () => {
  it('segmentTableShowsTotals', () => {
    show([example()])
    expect(screen.getByText('o1 · how it replays')).toBeTruthy()
    const rows = within(screen.getByRole('table')).getAllByRole('row').slice(1)
      .map((r) => within(r).getAllByRole('cell').map((c) => c.textContent))
    expect(rows).toEqual([
      ['Prefix', '1', '2s', '2s'],
      ['⋯', '1', '1m', '0s'],
      ['checkout', '1', '1s', '1s'],
      ['Total', '3', '1m03s', '3s'],
    ])
  })

  it('rangeSeeksAndMovesTheRecordedLine', () => {
    const { container } = show([example()])
    fireEvent.change(range(), { target: { value: '2000' } })
    const line = container.querySelector('line[data-testid="recorded-line"]')!
    const width = Number(container.querySelector('svg')!.getAttribute('viewBox')!.split(' ')[2])
    expect(Number(line.getAttribute('x1')) / width).toBeCloseTo(62000 / 63000, 2)
    expect(screen.getByText('00:02 / 00:03')).toBeTruthy()
  })

  it('playAdvancesWithFakeTimers', () => {
    show([example()])
    fireEvent.click(screen.getByRole('button', { name: 'Play preview' }))
    runFrame(1000)
    expect(range().value).toBe('1000')
    const log = screen.getByRole('log')
    expect(within(log).getByText('a').closest('[data-status]')!.getAttribute('data-status')).toBe('sent')
    expect(screen.getByRole('button', { name: 'Pause preview' })).toBeTruthy()
    fireEvent.click(screen.getByRole('button', { name: 'Pause preview' }))
    expect(frames.length).toBe(0)
    expect(range().value).toBe('1000')
  })

  it('stopsAtTheEnd', () => {
    show([example()])
    fireEvent.click(screen.getByRole('button', { name: 'Play preview' }))
    runFrame(5000)
    expect(range().value).toBe('3000')
    expect(screen.getByRole('button', { name: 'Play preview' })).toBeTruthy()
  })

  it('cancelsTheFrameOnUnmount', () => {
    const { unmount } = show([example()])
    fireEvent.click(screen.getByRole('button', { name: 'Play preview' }))
    unmount()
    expect(frames.length).toBe(0)
  })

  it('zeroLengthDisablesPlay', () => {
    show([example({ segments: [], replayedTotalMs: 0, originalTotalMs: 0, offsetsMs: [0, 0, 0] })])
    const play = screen.getByRole('button', { name: 'Play preview' }) as HTMLButtonElement
    expect(play.disabled).toBe(true)
    expect(play.title).toBe(NOTHING_TO_PLAY)
  })

  it('mergedModeListsEveryEntity', () => {
    const e1 = example()
    const e2 = example({ entityId: 'o2', events: ['x', 'y'], sources: [0, 1], offsetsMs: [0, 500], recorded: recordedOf(['x', 'y']) })
    show([e1, e2], 'merged')
    expect(screen.getAllByText('All 2, merged').map((n) => n.tagName)).toContain('STRONG')
    fireEvent.change(range(), { target: { value: '3000' } })
    const rows = Array.from(screen.getByRole('log').querySelectorAll('[data-status]'))
    expect(rows.map((r) => `${r.getAttribute('data-entity')}:${r.getAttribute('data-event')}`)).toEqual(['o2:y', 'o1:b', 'o1:c'])
    expect(screen.queryByRole('table')).toBeNull()
  })

  it('logsTheEntityOfEachRowOnTies', () => {
    const e1 = example({ entityId: 'o1', events: ['a'], sources: [0], offsetsMs: [0], recorded: recordedOf(['a']) })
    const e2 = example({ entityId: 'o2', events: ['a'], sources: [0], offsetsMs: [0], recorded: recordedOf(['a']) })
    show([e1, e2], 'merged')
    fireEvent.change(range(), { target: { value: '0' } })
    const rows = Array.from(screen.getByRole('log').querySelectorAll('[data-status]'))
    expect(rows.map((r) => r.getAttribute('data-entity'))).toEqual(['o1', 'o2'])
  })

  it('playheadOpacityLivesInCssAndTheEndIsReachable', () => {
    show([example({ replayedTotalMs: 2550 })])
    expect(range().style.opacity).toBe('')
    expect(range().className).toContain('sv-playhead')
    expect(range().step).toBe('1')
    fireEvent.change(range(), { target: { value: '2550' } })
    expect(range().value).toBe('2550')
  })

  it('arrowKeysMoveTheRangeByAReasonableStep', () => {
    show([example()])
    fireEvent.keyDown(range(), { key: 'ArrowRight' })
    expect(range().value).toBe('100')
    fireEvent.keyDown(range(), { key: 'PageUp' })
    expect(range().value).toBe('1100')
    fireEvent.keyDown(range(), { key: 'ArrowLeft' })
    expect(range().value).toBe('1000')
  })

  it('changingTheSessionReportsTheRow', () => {
    const onRow = vi.fn()
    show([example(), example({ entityId: 'o2' })], 0, onRow)
    fireEvent.change(screen.getByRole('combobox', { name: 'Session' }), { target: { value: 'merged' } })
    expect(onRow).toHaveBeenCalledWith('merged')
    fireEvent.change(screen.getByRole('combobox', { name: 'Session' }), { target: { value: '1' } })
    expect(onRow).toHaveBeenCalledWith(1)
  })

  it('dimsWhenStale', () => {
    show([example()], 0, vi.fn(), true)
    expect(screen.getByTestId('session-panel').getAttribute('data-stale')).toBe('true')
  })

  it('rendersNothingWithoutExamples', () => {
    const { container } = show([])
    expect(container.firstChild).toBeNull()
  })
})

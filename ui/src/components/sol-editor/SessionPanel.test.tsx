// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { act, cleanup, fireEvent, render, screen, within } from '@testing-library/react'
import type { SolSegment, SolSequenceExample } from '../../api/client'
import { SOL_TAG_PALETTE } from '../sol-colors'
import { SessionPanel } from './SessionPanel'
import { NOTHING_TO_PLAY } from './scrubber'
import { EXAMPLE_EXTRAS, wholePiece, recordedOf } from './testFixtures'

const seg = (
  kind: SolSegment['kind'], label: string | null, element: number | null, from: number, to: number, originalMs: number, replayedMs: number,
): SolSegment => ({ kind, label, element, from, to, count: to - from, firstTs: null, lastTs: null, originalMs, replayedMs })

/** Recorded a@0 b@2s (prefix), c@62s (gap), d@62s e@63s (checkout): bands 0–2s, 2s–62s, 62s–63s. */
const RECORDED = [0, 2000, 62000, 62000, 63000].map((ms, i) => ({
  ...recordedOf(['a', 'b', 'c', 'd', 'e'])[i], ts: new Date(Date.parse('2026-01-01T00:00:00Z') + ms).toISOString(),
}))
const example = (over: Partial<SolSequenceExample> = {}): SolSequenceExample => ({
  entityId: 'o1', events: ['a', 'b', 'c', 'd', 'e'], tags: {}, matched: true, truncated: false,
  segments: [seg('prefix', null, null, 0, 2, 2000, 2000), seg('gap', null, 1, 2, 3, 60000, 0), seg('tag', 'checkout', 2, 3, 5, 1000, 1000)],
  timestamps: [], originalTotalMs: 63000, replayedTotalMs: 3000, ...EXAMPLE_EXTRAS, pieces: wholePiece(5),
  recorded: RECORDED, sources: [0, 1, 2, 3, 4], offsetsMs: [0, 1000, 2000, 2000, 2500], ...over,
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
      ['Prefix', '2', '2s', '2s'],
      ['⋯', '1', '1m', '0s'],
      ['checkout', '2', '1s', '1s'],
      ['Total', '5', '1m03s', '3s'],
    ])
  })

  it('segmentTableCountsEventsPastTheCap', () => {
    // The gap runs past the 80 shown events: 40 shown of 60.
    const offsets = Array.from({ length: 80 }, (_, i) => i * 1000)
    const recorded = recordedOf(offsets.map(() => 'e'))
    show([example({
      events: offsets.map(() => 'e'), truncated: true, recorded, sources: offsets.map((_, i) => i), offsetsMs: offsets,
      segments: [seg('prefix', null, null, 0, 40, 39000, 39000), { ...seg('gap', null, 1, 40, 80, 60000, 40000), count: 60 }],
      // The cut gap's recorded end falls back to its start (record 39) + 60s.
      originalTotalMs: 99000, replayedTotalMs: 79000,
    })])
    const rows = within(screen.getByRole('table')).getAllByRole('row').slice(1)
      .map((r) => within(r).getAllByRole('cell')[1].textContent)
    expect(rows).toEqual(['40', '60', '100'])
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
    const e1 = example({ events: ['a', 'b', 'c'], sources: [0, 1, 2], offsetsMs: [0, 2000, 2500], recorded: recordedOf(['a', 'b', 'c']) })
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

  it('segmentTableAddsAnUncoveredRowSoRowsSumToTheTotal', () => {
    // A dropped prefix: p0@0 and p1@5s are gone, a@10s and b@12s replay. Bands cover [5s, 12s]; [0, 5s] is bare.
    const recorded = [0, 5000, 10000, 12000].map((ms, i) => ({
      ...recordedOf(['p0', 'p1', 'a', 'b'])[i], ts: new Date(Date.parse('2026-01-01T00:00:00Z') + ms).toISOString(),
    }))
    show([example({
      events: ['a', 'b'], recorded, sources: [2, 3], offsetsMs: [0, 2000],
      segments: [seg('tag', 'a', 0, 0, 1, 5000, 0), seg('gap', null, 1, 1, 2, 2000, 2000)],
      originalTotalMs: 12000, replayedTotalMs: 2000,
    })])
    const rows = within(screen.getByRole('table')).getAllByRole('row').slice(1)
      .map((r) => within(r).getAllByRole('cell').map((c) => c.textContent))
    expect(rows).toEqual([
      ['a', '1', '5s', '0s'],
      ['⋯', '1', '2s', '2s'],
      ['Uncovered', '', '5s', ''],
      ['Total', '2', '12s', '2s'],
    ])
  })

  it('segmentTableHasNoUncoveredRowWhenBandsCoverEverything', () => {
    show([example()])
    expect(within(screen.getByRole('table')).queryByText('Uncovered')).toBeNull()
  })

  it('namesTheReplayedBandUnderThePointer', () => {
    show([example()])
    vi.spyOn(range(), 'getBoundingClientRect').mockReturnValue(
      { left: 0, top: 0, width: 300, height: 24, right: 300, bottom: 24, x: 0, y: 0, toJSON: () => ({}) } as DOMRect)
    // Replayed bands: Prefix [0, 2s], gap [2s, 2s] (cut), checkout [2s, 3s]; 300 px for 3 s.
    fireEvent.pointerMove(range(), { clientX: 50 })
    expect(range().title).toBe('Prefix · replayed 2s')
    fireEvent.pointerMove(range(), { clientX: 250 })
    expect(range().title).toBe('checkout · replayed 1s')
    fireEvent.pointerLeave(range())
    expect(range().title).toBe('')
  })

  it('aNewSessionResetsThePlayheadToZero', () => {
    const examples = [example(), example({ entityId: 'o2' })]
    const { rerender } = show(examples, 0)
    fireEvent.change(range(), { target: { value: '2000' } })
    expect(range().value).toBe('2000')
    rerender(<SessionPanel examples={examples} row={1} onRow={vi.fn()} tagColors={tagColors} speed={1} dimmed={false} />)
    expect(range().value).toBe('0')
  })

  it('anAllCutReplayHasARangeOfZero', () => {
    show([example({
      segments: [seg('prefix', null, null, 0, 2, 2000, 0), seg('gap', null, 1, 2, 5, 61000, 0)],
      offsetsMs: [0, 0, 0, 0, 0], replayedTotalMs: 0,
    })])
    expect(range().max).toBe('0')
    expect((screen.getByRole('button', { name: 'Play preview' }) as HTMLButtonElement).disabled).toBe(true)
  })

  it('logsASentEventPastTheCapAsBeyondTheShownEvents', () => {
    // The third event replays record 7, past the shown records.
    show([example({ events: ['a', 'b', 'late'], sources: [0, 1, 7], offsetsMs: [0, 1000, 2000], segments: [], replayedTotalMs: 2000 })])
    fireEvent.change(range(), { target: { value: '2000' } })
    const late = within(screen.getByRole('log')).getByText('late').closest('[data-status]')!
    expect(late.getAttribute('data-status')).toBe('sent')
    expect(late.textContent).toContain('beyond the shown events')
  })

  it('playsWhileStale', () => {
    show([example()], 0, vi.fn(), true)
    fireEvent.click(screen.getByRole('button', { name: 'Play preview' }))
    runFrame(500)
    expect(range().value).toBe('500')
  })

  it('playsAgainFromTheStartAfterReachingTheEnd', () => {
    show([example()])
    fireEvent.change(range(), { target: { value: '3000' } })
    fireEvent.click(screen.getByRole('button', { name: 'Play preview' }))
    expect(range().value).toBe('0')
    runFrame(700)
    expect(range().value).toBe('700')
  })

  it('rendersNothingWithoutExamples', () => {
    const { container } = show([])
    expect(container.firstChild).toBeNull()
  })
})

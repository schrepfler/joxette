import type { SolBatchResult } from '../../api/client'
import { btn, btnCompact } from './buttonStyles'
import { compactDuration } from '../stream/streamDraw'

export const SPEEDS = [0.5, 1, 2, 5, 10]

/** The server scans at most this many entities per preview (`maxSequences` is capped there). */
export const MAX_SCAN = 5000

/** The scan after one more "Load next 100", never past {@link MAX_SCAN}. */
export function nextScan(scan: number): number {
  return Math.min(scan + 100, MAX_SCAN)
}

export interface PreviewFooterProps {
  result: SolBatchResult | null
  speed: number
  onSpeed(s: number): void
  pending: boolean
  /** Entities the preview asks to scan (`maxSequences`). */
  scan: number
  onLoadMore(): void
}

export function PreviewFooter({ result, speed, onSpeed, pending, scan, onLoadMore }: PreviewFooterProps) {
  const allLoaded = result != null && result.totalSequences >= result.entityTotal
  const capped = scan >= MAX_SCAN
  return (
    <div aria-busy={pending} style={{ display: 'flex', alignItems: 'center', gap: 8, fontSize: 13, color: 'var(--ink-secondary)', opacity: pending ? 0.6 : 1 }}>
      {result && (
        <span>
          {`${result.totalSequences} of ${result.entityTotal} entities · ${result.matchedSequences} matched (would replay) · `}
          {`${compactDuration(result.originalTotalMs)} → ${compactDuration(result.replayedTotalMs)} (×${speed})`}
        </span>
      )}
      {result && (
        <button type="button" style={{ ...btn, ...btnCompact }} onClick={onLoadMore}
          disabled={pending || allLoaded || capped}
          title={allLoaded ? 'All entities loaded' : capped ? `Scan limit reached (${MAX_SCAN})` : undefined}>
          Load next 100
        </button>
      )}
      <label style={{ marginLeft: 'auto' }}>
        Speed{' '}
        <select value={speed} onChange={(e) => onSpeed(Number(e.target.value))}>
          {SPEEDS.map((s) => <option key={s} value={s}>{`×${s}`}</option>)}
        </select>
      </label>
    </div>
  )
}

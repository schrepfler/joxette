import type { SolBatchResult } from '../../api/client'
import { Shuffle } from 'lucide-react'
import { Button } from '../../design/primitives'
import { compactDuration } from '../stream/streamDraw'

export const SPEEDS = [0.5, 1, 2, 5, 10]

export interface PreviewFooterProps {
  /** The last loaded page: its totals cover every page so far. */
  result: SolBatchResult | null
  /** Example rows loaded so far. */
  rowCount: number
  /** Every entity in the window has been scanned. */
  atEnd: boolean
  speed: number
  onSpeed(s: number): void
  pending: boolean
  /** Unmatched entities are rows too. */
  unmatched: boolean
  onUnmatched(on: boolean): void
  /** Automatic loading stopped: the button allows another round. */
  onKeepScanning?: () => void
  /** Why the next page failed to load; shown with a Retry button (`onRetry`). */
  moreError?: string | null
  onRetry?: () => void
  /** Rows mode: the piece rows and the entities they belong to, said before the totals (which count entities). */
  pieces?: { pieces: number; entities: number }
  /** The entities are scanned in a shuffled order. */
  shuffled?: boolean
  /** Another (true) shuffled order, or back to the order by id. */
  onShuffle?(on: boolean): void
  /** Only the Speed control: the Table tab has its own status line. */
  speedOnly?: boolean
}

/**
 * The status line: "N of M entities scanned · K matched", "all M entities scanned · …", or "no matches in N …";
 * with `pieces` (rows mode) prefixed by "N pieces of M entities · ".
 */
export function previewStatus(result: SolBatchResult, rowCount: number, atEnd: boolean, speed: number,
  pieces?: { pieces: number; entities: number }): string {
  if (atEnd && rowCount === 0) return `no matches in ${result.totalSequences} entities scanned`
  const lead = pieces ? `${pieces.pieces} pieces of ${pieces.entities} entities · ` : ''
  const scanned = atEnd ? `all ${result.totalSequences} entities scanned` : `${result.totalSequences} of ${result.entityTotal} entities scanned`
  return `${lead}${scanned} · ${result.matchedSequences} matched · `
    + `${compactDuration(result.originalTotalMs)} → ${compactDuration(result.replayedTotalMs)} (×${speed})`
}

export function PreviewFooter({ result, rowCount, atEnd, speed, onSpeed, pending, unmatched, onUnmatched, onKeepScanning, moreError, onRetry, pieces, speedOnly = false, shuffled = false, onShuffle }: PreviewFooterProps) {
  return (
    <div aria-busy={pending} style={{ display: 'flex', alignItems: 'center', gap: 8, fontSize: 13, color: 'var(--ink-secondary)', opacity: pending ? 0.6 : 1 }}>
      {!speedOnly && result && <span data-testid="preview-status">{previewStatus(result, rowCount, atEnd, speed, pieces)}</span>}
      {!speedOnly && result && onKeepScanning && !atEnd && (
        <Button type="button" size="sm" onClick={onKeepScanning}>Keep scanning</Button>
      )}
      {!speedOnly && onRetry && (
        <span role="status" data-testid="preview-more-error" style={{ color: 'var(--signal-error-ink)' }}>
          {`Couldn't load more${moreError ? `: ${moreError}` : ''} `}
          <Button type="button" size="sm" onClick={onRetry}>Retry</Button>
        </span>
      )}
      {onShuffle && (
        <span style={{ marginLeft: 'auto', display: 'flex', gap: 4 }}>
          <Button type="button" size="sm" leading={<Shuffle size={14} aria-hidden />} title="Look at other entities first" onClick={() => onShuffle(true)}>Shuffle</Button>
          {shuffled && <Button type="button" size="sm" variant="ghost" title="Back to the order by id" onClick={() => onShuffle(false)}>In order</Button>}
        </span>
      )}
      {!speedOnly && (
        <label style={{ marginLeft: onShuffle ? undefined : 'auto', display: 'flex', alignItems: 'center', gap: 4 }}>
          <input type="checkbox" checked={unmatched} onChange={(e) => onUnmatched(e.target.checked)} />
          Include unmatched
        </label>
      )}
      <label style={speedOnly && !onShuffle ? { marginLeft: 'auto' } : undefined}>
        Speed{' '}
        <select value={speed} onChange={(e) => onSpeed(Number(e.target.value))}>
          {SPEEDS.map((s) => <option key={s} value={s}>{`×${s}`}</option>)}
        </select>
      </label>
    </div>
  )
}

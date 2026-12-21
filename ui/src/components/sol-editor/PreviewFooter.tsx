import type { SolBatchResult } from '../../api/client'
import { btn, btnCompact } from './buttonStyles'
import { compactDuration } from '../stream/streamDraw'

export const SPEEDS = [0.5, 1, 2, 5, 10]

export interface PreviewFooterProps {
  result: SolBatchResult | null
  speed: number
  onSpeed(s: number): void
  pending: boolean
  onLoadMore(): void
}

export function PreviewFooter({ result, speed, onSpeed, pending, onLoadMore }: PreviewFooterProps) {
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
          disabled={pending || result.totalSequences >= result.entityTotal}
          title={result.totalSequences >= result.entityTotal ? 'All entities loaded' : undefined}>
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

import { ModalDialog } from '../ModalDialog'

/** Spec 5.6: a 412 (or a session draft on an old base): their list next to the draft, and what to do. */
export function VersionConflictDialog({ noun, nounPlural = `${noun}s`, theirs, mine, recreated, keepMineDisabled = false, onLoadTheirs, onKeepMine, onReview }: {
  noun: string
  /** For irregular plurals (default `${noun}s`). */
  nounPlural?: string
  theirs: string[]
  mine: string[]
  recreated: string[]
  /** Read-only mode, or the draft has client errors: it can't be saved as it is (Review it instead). */
  keepMineDisabled?: boolean
  onLoadTheirs(): void
  onKeepMine(): void
  onReview(): void
}) {
  return (
    <ModalDialog title={`These ${nounPlural} were changed after you opened them`} onClose={onReview}>
      <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: 16 }}>
        <div><strong>Theirs</strong><ol aria-label="Their list">{theirs.length === 0 ? <li>(empty)</li> : theirs.map((t, i) => <li key={i}>{t}</li>)}</ol></div>
        <div><strong>Yours</strong><ol aria-label="Your draft">{mine.length === 0 ? <li>(empty)</li> : mine.map((m, i) => <li key={i}>{m}</li>)}</ol></div>
      </div>
      {recreated.length > 0 && (
        <ul>{recreated.map((r, i) => <li key={i}>{r} was deleted by someone else and will be re-created with a new id</li>)}</ul>
      )}
      <div style={{ display: 'flex', gap: 8, justifyContent: 'flex-end' }}>
        {/* Review first in DOM order: ModalDialog focuses the first button, and Review is the non-destructive one. */}
        <button type="button" onClick={onReview}>Review</button>
        <button type="button" disabled={keepMineDisabled} onClick={onKeepMine}>Keep mine</button>
        <button type="button" onClick={onLoadTheirs}>Load theirs</button>
      </div>
    </ModalDialog>
  )
}

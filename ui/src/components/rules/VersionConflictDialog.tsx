import { ModalDialog } from '../ModalDialog'

/** Spec 5.6: a 412 (or a session draft on an old base): their list next to the draft, and what to do. */
export function VersionConflictDialog({ noun, theirs, mine, recreated, onLoadTheirs, onKeepMine, onReview }: {
  noun: string
  theirs: string[]
  mine: string[]
  recreated: string[]
  onLoadTheirs(): void
  onKeepMine(): void
  onReview(): void
}) {
  return (
    <ModalDialog title={`These ${noun}s were changed after you opened them`} onClose={onReview}>
      <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: 16 }}>
        <div><strong>Theirs</strong><ol aria-label="Their list">{theirs.map((t, i) => <li key={`${i}-${t}`}>{t}</li>)}</ol></div>
        <div><strong>Yours</strong><ol aria-label="Your draft">{mine.map((m, i) => <li key={`${i}-${m}`}>{m}</li>)}</ol></div>
      </div>
      {recreated.length > 0 && (
        <ul>{recreated.map(r => <li key={r}>{r} was deleted by someone else and will be re-created with a new id</li>)}</ul>
      )}
      <div style={{ display: 'flex', gap: 8, justifyContent: 'flex-end' }}>
        <button type="button" onClick={onLoadTheirs}>Load theirs</button>
        <button type="button" onClick={onKeepMine}>Keep mine</button>
        <button type="button" onClick={onReview}>Review</button>
      </div>
    </ModalDialog>
  )
}

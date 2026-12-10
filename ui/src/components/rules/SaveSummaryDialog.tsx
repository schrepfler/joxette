import { ModalDialog } from '../ModalDialog'

/** Spec 8: what the draft would change, from the current preview, before saving forward-only. */
export function SaveSummaryDialog({ title, lines, compareDetail, waiting, previewFailed, saving, onCancel, onSave }: {
  title: string
  lines: string[]
  compareDetail: string | null
  waiting: boolean
  previewFailed: boolean
  saving: boolean
  onCancel(): void
  onSave(): void
}) {
  return (
    <ModalDialog title={title} onClose={onCancel}>
      {waiting && <div role="status">Waiting for the preview of this draft…</div>}
      {previewFailed && <div>The latest preview failed: these numbers are from an earlier draft, or missing.</div>}
      <ul>
        {lines.map(l => (
          <li key={l} title={compareDetail != null && l.includes('would get a different') ? compareDetail : undefined}>{l}</li>
        ))}
      </ul>
      <div style={{ display: 'flex', gap: 8, justifyContent: 'flex-end' }}>
        <button type="button" onClick={onCancel}>Cancel</button>
        <button type="button" disabled={saving} onClick={onSave}>{saving ? 'Saving…' : 'Save'}</button>
      </div>
    </ModalDialog>
  )
}

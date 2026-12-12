import { ModalDialog } from '../ModalDialog'
import { Button } from '../../design/primitives'

/** Spec 8: what the draft would change, from the current preview, before saving forward-only. */
export function SaveSummaryDialog({ title, lines, compareDetail, waiting, previewFailed, saving, onCancel, onSave, onSaveAndReroute }: {
  title: string
  lines: string[]
  compareDetail: string | null
  waiting: boolean
  previewFailed: boolean
  saving: boolean
  onCancel(): void
  onSave(): void
  /** Offered when the server supports re-route jobs: save, then open the re-route dialog. */
  onSaveAndReroute?(): void
}) {
  return (
    <ModalDialog title={title} onClose={() => { if (!saving) onCancel() }}>
      {waiting && <div role="status" className="rl-stat">Waiting for the preview of this draft…</div>}
      {previewFailed && <div>The latest preview failed: these numbers are from an earlier draft, or missing.</div>}
      {lines.length > 0 && <ul>{lines.map((l, i) => <li key={i}>{l}</li>)}</ul>}
      {compareDetail != null && <div className="rl-stat">{compareDetail}</div>}
      <div style={{ display: 'flex', gap: 8, justifyContent: 'flex-end' }}>
        <Button variant="ghost" size="sm" disabled={saving} onClick={onCancel}>Cancel</Button>
        {onSaveAndReroute && (
          <Button variant="secondary" size="sm" disabled={saving || waiting} onClick={onSaveAndReroute}>Save, then re-route a window…</Button>
        )}
        <Button variant="primary" size="sm" disabled={saving || waiting} onClick={onSave}>{saving ? 'Saving…' : 'Save'}</Button>
      </div>
    </ModalDialog>
  )
}

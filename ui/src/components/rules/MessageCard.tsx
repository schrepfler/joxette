import { useEffect } from 'react'
import type { SuppliedMessage } from '../../api/ruleEditor'
import type { StreamSource } from '../../api/streamTimeline'
import type { MessageView } from '../../lib/previewModel'
import { JsonValue } from './JsonValue'
import { useMessageRecord } from './SelectedMessagePanel'
import './rules.css'

/**
 * A preview lane mark's message, floating next to the click: position, the draft's verdict and the value (read-only;
 * picking a rule is done in its tab). Esc, Close or a pointer press outside it closes it; the selection stays.
 */
export function MessageCard({ topic, source, view, supplied, verdict, onClose, onOpen }: {
  topic: string
  source: StreamSource
  view: MessageView
  supplied: SuppliedMessage | null
  verdict: string[]
  onClose(): void
  /** Opens the message in its own tab below the lanes (where rules are picked from it). */
  onOpen(): void
}) {
  const record = useMessageRecord(topic, source, view, supplied)
  const raw = supplied ? supplied.value : record.data?.value ?? null
  const gone = !supplied && record.isSuccess && record.data === null
  useEffect(() => {
    const onKey = (e: KeyboardEvent) => { if (e.key === 'Escape') onClose() }
    document.addEventListener('keydown', onKey)
    return () => document.removeEventListener('keydown', onKey)
  }, [onClose])
  return (
    <div className="re-card" role="dialog" aria-label="Message">
      <div className="re-card-head">
        <span>
          Partition {view.result.partition} · offset {view.result.offset} · {view.result.timestamp}
          {view.messageType ? ` · ${view.messageType}` : ''}
        </span>
        <button type="button" aria-label="Close" onClick={onClose}>×</button>
      </div>
      {verdict.length > 0 && (
        <ul className="re-verdict" aria-label="Draft result">
          {verdict.map((v, i) => <li key={i}>{v}</li>)}
        </ul>
      )}
      {record.isLoading && <div>Loading the message…</div>}
      {record.isError && <div className="rl-issue error">Could not load the message: {(record.error as Error).message}</div>}
      {gone && <div>message no longer stored</div>}
      {raw !== null && <div className="re-card-value"><JsonValue key={view.key} raw={raw} /></div>}
      <div className="re-card-foot">
        <button type="button" onClick={onOpen}>Open in a tab</button>
      </div>
    </div>
  )
}

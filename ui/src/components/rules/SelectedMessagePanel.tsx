import { useMemo, useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import type { Header } from '../../api/client'
import { ruleEditorApi, type SuppliedMessage } from '../../api/ruleEditor'
import type { StreamSource } from '../../api/streamTimeline'
import type { MessageView } from '../../lib/previewModel'
import type { NewRule } from '../../lib/ruleDraft'
import { HEADER_NAME } from '../../lib/ruleKinds'
import { fieldPathOf, jaywayPath, proposeFieldName, proposeFieldType } from '../../lib/rulePaths'
import { previewValue, type JsonLine } from '../stream/streamJsonLines'
import './rules.css'

/** What a pick becomes: a Jayway rule (entity matcher, tagging rule) or an indexed field (allowlisted path, name and type). */
export interface PickTarget { mode: 'jayway' | 'field'; noun: string; takenNames: string[] }

const SCALAR = new Set(['s', 'n', 'b'])

function pickLine(line: JsonLine, pick: PickTarget): NewRule | null {
  if (pick.mode === 'jayway') return { name: null, source: 'value', expression: jaywayPath(line.path) }
  const expression = fieldPathOf(line)
  if (!expression) return null
  return { name: proposeFieldName(line.path, pick.takenNames), source: 'value', expression, type: proposeFieldType(JSON.parse(line.text)) }
}

/**
 * Spec 6.1 / 7.10: the selected message with the draft's verdict; every scalar line, header and the key can become a
 * rule ("Use as matcher: …"), added at once by the caller. Sampled messages are fetched by position from
 * /timeline/record (aborted when the selection changes); supplied messages are already here.
 */
export function SelectedMessagePanel({ topic, source, view, supplied, verdict, pick, onPick, readOnly }: {
  topic: string
  source: StreamSource
  view: MessageView | null
  supplied: SuppliedMessage | null
  /** The draft's verdict lines (spec 7.10), from the caller. */
  verdict: string[]
  pick: PickTarget
  onPick(rule: NewRule): void
  readOnly: boolean
}) {
  // an entity-sampled message (entity_only topic) is read from the entity type that holds it (spec 6.1)
  const recordSource: StreamSource = view?.result.storedIn ? { kind: 'entityType', type: view.result.storedIn } : source
  const record = useQuery({
    queryKey: ['preview-record', topic, JSON.stringify(recordSource), view?.key, view?.result.timestamp],
    enabled: !supplied && view != null,
    queryFn: ({ signal }) => ruleEditorApi.record(topic, recordSource,
      { partition: view!.result.partition, offset: view!.result.offset, timestamp: view!.result.timestamp }, signal),
  })
  const [expanded, setExpanded] = useState<ReadonlySet<string>>(() => new Set())
  const toggle = (id: string) => setExpanded(prev => {
    const next = new Set(prev)
    if (next.has(id)) next.delete(id)
    else next.add(id)
    return next
  })
  const value = supplied ? supplied.value : record.data?.value ?? null
  const preview = useMemo(() => previewValue(value, expanded), [value, expanded])
  if (!supplied && !view) {
    return <section className="re-panel" aria-label="Selected message"><div>Select a message to see it here.</div></section>
  }
  const gone = !supplied && record.isSuccess && record.data === null
  const headers: Header[] = supplied ? supplied.headers : record.data?.headers ?? []
  const loaded = supplied != null || record.isSuccess
  const field = pick.mode === 'field'
  const headerOffered = (key: string) => !readOnly && (!field || HEADER_NAME.test(key))
  // header values are text: proposeFieldType only upgrades an ISO timestamp, a numeric-looking header stays string
  const pickHeader = (key: string, value: string): NewRule => (field
    ? { name: proposeFieldName([key], pick.takenNames), source: 'header', expression: key, type: proposeFieldType(value) }
    : { name: null, source: 'header', expression: key })
  const pickKey = (): NewRule => (field
    ? { name: proposeFieldName(['key'], pick.takenNames), source: 'key', expression: null, type: 'string' }
    : { name: null, source: 'key', expression: null })
  return (
    <section className="re-panel" aria-label="Selected message">
      {view && (
        <div>
          Partition {view.result.partition} · offset {view.result.offset} · {view.result.timestamp}
          {view.messageType ? ` · ${view.messageType}` : ''}
        </div>
      )}
      {verdict.length > 0 && (
        <ul className="re-verdict" aria-label="Draft result">
          {verdict.map((v, i) => <li key={i}>{v}</li>)}
        </ul>
      )}
      {record.isLoading && <div>Loading the message…</div>}
      {record.isError && <div className="rl-issue error">Could not load the message: {(record.error as Error).message}</div>}
      {gone && <div>message no longer stored</div>}
      {loaded && !gone && (
        <>
          <div>
            Key{supplied?.key ? <>: <code>{supplied.key}</code></> : null}{' '}
            {!readOnly && <button type="button" onClick={() => onPick(pickKey())}>Use the key</button>}
          </div>
          {headers.length > 0 && (
            <>
              <div className="rl-stat">
                Header values that weren't UTF-8 are stored, shown and matched as base64 text; a null header value is stored as "".
              </div>
              <ul aria-label="Headers" className="re-headers">
                {headers.map((h, i) => (
                  <li key={`${i}-${h.key}`}>
                    <code>{h.key}</code>: {h.value}{' '}
                    {headerOffered(h.key) && (
                      <button type="button" onClick={() => onPick(pickHeader(h.key, h.value))}>Use header {h.key}</button>
                    )}
                  </li>
                ))}
              </ul>
            </>
          )}
          {preview?.kind === 'text' && (
            <>
              <div className="rl-stat">value-source rules need a JSON value</div>
              <pre className="re-json">{preview.text}</pre>
            </>
          )}
          {preview?.kind === 'json' && field && !readOnly && (
            <div id="sm-field-note" className="rl-stat">
              Lines marked — are outside the indexed-field path subset (at most 6 steps, plain names) and cannot become fields.
            </div>
          )}
          {preview?.kind === 'json' && (
            <div className="re-json" role="group" aria-label="Value" aria-describedby={field ? 'sm-field-note' : undefined}>
              {preview.lines.map((line, i) => {
                const pickable = SCALAR.has(line.kind) && line.path.length > 0 && !readOnly
                const offered = pickable ? pickLine(line, pick) : null
                return (
                  <div key={i} className="re-json-line" style={{ paddingLeft: line.indent * 7 }}>
                    {line.key !== undefined && <span>{JSON.stringify(line.key)}: </span>}
                    {line.more
                      ? <button type="button" className="re-pick" aria-expanded={line.more.expanded} onClick={() => toggle(line.more!.id)}>{line.text}</button>
                      : <><span>{line.text}</span>{line.suffix}</>}
                    {offered?.expression && (
                      <button type="button" className="re-pick" onClick={() => onPick(offered)}>Use as {pick.noun}: {offered.expression}</button>
                    )}
                    {pickable && !offered && field && (
                      <span className="re-pick" title="outside the indexed-field path subset" aria-hidden="true">—</span>
                    )}
                  </div>
                )
              })}
            </div>
          )}
        </>
      )}
    </section>
  )
}

// Adapted from event-catalog/streamview (server/ui/index.html 1565-1590, 1710-1751 at 959269664357cc957e9755136abe45b34ce01737),
// Copyright 2026 EventCatalog Ltd, Apache License 2.0 — see ./LICENSE and ./NOTICE.
// Modified for Joxette: React; lines from streamJson.ts; Kafka headers; long arrays folded; no flags or "why" marks.
import { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import type { Header } from '../../api/client'
import type { FilterChip } from '../../api/streamTimeline'
import { chipActive, chipForHeader, previewValue, type JsonLine } from './streamJsonLines'

/** A button label that says what happened for a moment (index.html 1736-1740, 1746). */
export function useFlash(usual: string, ms: number): [string, (text: string) => void] {
  const [label, setLabel] = useState(usual)
  const timer = useRef<ReturnType<typeof setTimeout> | null>(null)
  useEffect(() => () => {
    if (timer.current) clearTimeout(timer.current)
  }, [])
  const flash = useCallback((text: string) => {
    if (timer.current) clearTimeout(timer.current)
    setLabel(text)
    timer.current = setTimeout(() => setLabel(usual), ms)
  }, [usual, ms])
  return [label, flash]
}

/** navigator.clipboard.writeText; rejects when the clipboard is missing or refused. */
export async function copyText(text: string): Promise<void> {
  if (!navigator.clipboard?.writeText) throw new Error('Clipboard unavailable')
  await navigator.clipboard.writeText(text)
}

export interface StreamJsonProps {
  /** The record value as fetched: JSON, base64 of JSON, plain text or base64 of binary. */
  raw: string
  filters: FilterChip[]
  onToggleChip(chip: FilterChip): void
}

/** StreamView's highlight(): one <span class="ln"> per JSON line; every filterable scalar is a button. */
export function StreamJson({ raw, filters, onToggleChip }: StreamJsonProps) {
  const [expanded, setExpanded] = useState<ReadonlySet<string>>(() => new Set())
  // Parsing (base64 + JSON.parse) and building the line list is the expensive part for large
  // payloads; filter toggles and parent re-renders must not redo it.
  const preview = useMemo(() => previewValue(raw, expanded), [raw, expanded])
  if (!preview) return null
  if (preview.kind === 'text') {
    return <pre className="sv-code sv-code-text" data-testid="stream-json"><span className="ln s">{preview.text}</span></pre>
  }
  const toggle = (id: string) => setExpanded(prev => {
    const next = new Set(prev)
    if (next.has(id)) next.delete(id)
    else next.add(id)
    return next
  })
  return (
    <pre className="sv-code" data-testid="stream-json">
      {preview.lines.map((line, i) => <Line key={i} line={line} filters={filters} onToggleChip={onToggleChip} onFold={toggle} />)}
    </pre>
  )
}

function Line({ line, filters, onToggleChip, onFold }: {
  line: JsonLine; filters: FilterChip[]; onToggleChip(chip: FilterChip): void; onFold(id: string): void
}) {
  let token
  if (line.more) {
    const id = line.more.id
    token = (
      <button type="button" className="more" aria-expanded={line.more.expanded} onClick={() => onFold(id)}>{line.text}</button>
    )
  } else if (line.clickable && line.chip) {
    const chip = line.chip
    const on = chipActive(filters, chip)
    token = (
      <span className={line.kind}>
        <button type="button" className={on ? 'val on' : 'val'} aria-pressed={on} data-path={line.jsonPath ?? undefined}
          title={on ? 'Remove this filter' : 'Filter the timeline by this value'} onClick={() => onToggleChip(chip)}>{line.text}</button>
      </span>
    )
  } else {
    token = <span className={line.kind}>{line.text}</span>
  }
  return (
    <span className="ln">
      {' '.repeat(line.indent)}
      {line.key !== undefined && <><span className="k">{JSON.stringify(line.key)}</span><span className="p">: </span></>}
      {token}
      {line.suffix && <span className="p">{line.suffix}</span>}
    </span>
  )
}

/** Kafka headers, one `key: value` line each; a header whose key the server accepts is a header:<key> filter. */
export function StreamHeaders({ headers, filters, onToggleChip }: {
  headers: Header[]; filters: FilterChip[]; onToggleChip(chip: FilterChip): void
}) {
  return (
    <pre className="sv-code" data-testid="stream-headers">
      {headers.map((h, i) => {
        const chip = chipForHeader(h.key, h.value)
        const on = chip !== null && chipActive(filters, chip)
        const content = <><span className="k">{h.key}</span><span className="p">: </span><span className="s">{h.value ?? ''}</span></>
        return (
          <span className="ln" key={i}>
            {chip ? (
              <button type="button" className={on ? 'val on' : 'val'} aria-pressed={on} aria-label={`${h.key}: ${h.value ?? ''}`}
                title={on ? 'Remove this filter' : 'Filter the timeline by this header'} onClick={() => onToggleChip(chip)}>{content}</button>
            ) : content}
          </span>
        )
      })}
    </pre>
  )
}

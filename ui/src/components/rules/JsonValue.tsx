import { useMemo, useState, type ReactNode } from 'react'
import { foldablePaths, previewValue, type JsonLine } from '../stream/streamJsonLines'
import './rules.css'

const toggled = (set: ReadonlySet<string>, id: string): ReadonlySet<string> => {
  const next = new Set(set)
  if (next.has(id)) next.delete(id)
  else next.add(id)
  return next
}

/**
 * A message value: JSON as lines whose objects and arrays fold (▾/▸, plus collapse and expand all) and whose long arrays
 * show "+N more"; anything else as one block. `extra` adds controls after a line (the panel's "Use as …" picks). Fold
 * state is the component's own: key it by message so a new message starts expanded.
 */
export function JsonValue({ raw, extra, textNote, jsonNote, describedBy }: {
  raw: string | null
  extra?(line: JsonLine): ReactNode
  /** Shown above a value that is not JSON. */
  textNote?: ReactNode
  /** Shown above a JSON value. */
  jsonNote?: ReactNode
  describedBy?: string
}) {
  const [expanded, setExpanded] = useState<ReadonlySet<string>>(() => new Set())
  const [collapsed, setCollapsed] = useState<ReadonlySet<string>>(() => new Set())
  const preview = useMemo(() => previewValue(raw, expanded, collapsed), [raw, expanded, collapsed])
  const all = useMemo(() => (preview?.kind === 'json' ? foldablePaths(preview.value) : []), [preview])
  if (!preview) return null
  if (preview.kind === 'text') {
    return <>{textNote}<pre className="re-json">{preview.text}</pre></>
  }
  return (
    <>
      {jsonNote}
      {all.length > 0 && (
        <div className="re-json-tools">
          <button type="button" onClick={() => setCollapsed(new Set(all))} disabled={collapsed.size === all.length}>Collapse all</button>
          <button type="button" onClick={() => setCollapsed(new Set())} disabled={collapsed.size === 0}>Expand all</button>
        </div>
      )}
      <div className="re-json" role="group" aria-label="Value" aria-describedby={describedBy}>
        {preview.lines.map((line, i) => (
          <div key={i} className="re-json-line" style={{ paddingLeft: line.indent * 7 }}>
            {line.fold
              ? (
                <button type="button" className="re-fold" aria-expanded={!line.fold.collapsed}
                  aria-label={`${line.fold.collapsed ? 'Expand' : 'Collapse'} ${line.key !== undefined ? JSON.stringify(line.key) : `item ${String(line.path.at(-1))}`}`}
                  onClick={() => setCollapsed(c => toggled(c, line.fold!.id))}>{line.fold.collapsed ? '▸' : '▾'}</button>
              )
              : <span className="re-fold-space" aria-hidden="true" />}
            {line.key !== undefined && <span>{JSON.stringify(line.key)}: </span>}
            {line.more
              ? <button type="button" className="re-pick" aria-expanded={line.more.expanded} onClick={() => setExpanded(e => toggled(e, line.more!.id))}>{line.text}</button>
              : <><span>{line.text}</span>{line.suffix}</>}
            {extra?.(line)}
          </div>
        ))}
      </div>
    </>
  )
}

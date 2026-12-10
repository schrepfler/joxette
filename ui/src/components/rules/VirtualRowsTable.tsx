import { useRef, type ReactNode } from 'react'
import { useVirtualizer } from '@tanstack/react-virtual'
import './rules.css'

const ROW_HEIGHT = 28

/** One column: a header and the cell of a row. */
export interface RowColumn<T> { id: string; header: string; cell(row: T): ReactNode }

/** Spec 7.5: a message's position as a button (in tab order, `aria-pressed` when selected). */
export function SelectMessageButton({ messageKey, selected, onSelect }: { messageKey: string; selected: boolean; onSelect(key: string): void }) {
  return (
    <button type="button" className="re-row-button" aria-label={`Select message ${messageKey}`} aria-pressed={selected}
      onClick={e => { e.stopPropagation(); onSelect(messageKey) }}>{messageKey}</button>
  )
}

/**
 * The preview's messages as an accessible table with virtual rows: a 360 px scroll box, `aria-rowcount` /
 * `aria-rowindex` (the header is row 1), `th scope="col"`; a click anywhere on a row selects it.
 */
export function VirtualRowsTable<T extends { key: string }>({ rows, columns, selectedKey, onSelect, ariaLabel }: {
  rows: T[]
  columns: RowColumn<T>[]
  selectedKey: string | null
  onSelect(key: string): void
  ariaLabel: string
}) {
  const scrollRef = useRef<HTMLDivElement>(null)
  const virtualizer = useVirtualizer({
    count: rows.length, getScrollElement: () => scrollRef.current, estimateSize: () => ROW_HEIGHT, overscan: 12,
  })
  const items = virtualizer.getVirtualItems()
  const top = items.length > 0 ? items[0].start : 0
  const bottom = items.length > 0 ? virtualizer.getTotalSize() - items[items.length - 1].end : 0
  return (
    <div ref={scrollRef} style={{ maxHeight: 360, overflow: 'auto' }}>
      <table className="re-table" aria-label={ariaLabel} aria-rowcount={rows.length + 1}>
        <thead>
          <tr aria-rowindex={1}>
            {columns.map(c => <th key={c.id} scope="col">{c.header}</th>)}
          </tr>
        </thead>
        <tbody>
          {top > 0 && <tr aria-hidden="true" style={{ height: top }} />}
          {items.map(item => {
            const row = rows[item.index]
            return (
              <tr key={row.key} aria-rowindex={item.index + 2} data-selected={selectedKey === row.key} onClick={() => onSelect(row.key)}
                style={{ height: ROW_HEIGHT }}>
                {columns.map(c => <td key={c.id}>{c.cell(row)}</td>)}
              </tr>
            )
          })}
          {bottom > 0 && <tr aria-hidden="true" style={{ height: bottom }} />}
        </tbody>
      </table>
    </div>
  )
}

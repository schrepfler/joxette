import { Fragment } from 'react'
import { fmtCount, type CoverageRow } from '../../lib/previewModel'
import './rules.css'

/** Spec 7.5: per stored message type; a row's button filters the messages table to it (again: clears the filter). */
export function CoverageTable({ rows, selected, onSelect }: {
  rows: CoverageRow[]
  selected: string | null
  onSelect(messageType: string | null): void
}) {
  return (
    <table className="re-table" aria-label="Coverage by message type">
      <thead>
        <tr>
          <th scope="col">Message type</th><th scope="col">Messages</th><th scope="col">Caught by</th>
          <th scope="col">Uncovered</th><th scope="col">Conflicts</th>
        </tr>
      </thead>
      <tbody>
        {rows.map(r => {
          const isSelected = selected === r.messageType
          return (
            <tr key={r.messageType} data-selected={isSelected}>
              <td>
                <button type="button" className="re-row-button" aria-label={`Show the ${r.messageType} messages`} aria-pressed={isSelected}
                  onClick={() => onSelect(isSelected ? null : r.messageType)}>{r.messageType}</button>
              </td>
              <td>{fmtCount(r.messages)}</td>
              <td>{r.caughtBy.length === 0 ? '—' : r.caughtBy.map((c, i) => (
                <Fragment key={c.label}>{i > 0 && ', '}<span>{`${c.label} · ${fmtCount(c.count)}`}</span></Fragment>
              ))}</td>
              <td>{fmtCount(r.uncovered)}</td>
              <td>{r.conflicts.length === 0 ? '0' : r.conflicts.map((c, i) => (
                <Fragment key={`${c.later}-${c.winner}`}>{i > 0 && ', '}
                  <span title={`${c.later} gives another id than ${c.winner}, which wins`}>
                    {`${fmtCount(c.count)} (${c.later} gives another id)`}
                  </span>
                </Fragment>
              ))}</td>
            </tr>
          )
        })}
      </tbody>
    </table>
  )
}

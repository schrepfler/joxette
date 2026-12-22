import { useMemo, useState, type CSSProperties } from 'react'
import type { SolGroupRow, SolGroupsResult } from '../../api/client'
import {
  MATCHED_GROUP, groupText, measureText, medianText, numberText, percentText, sortGroups, type SortDir, type SortKey,
} from './groupTable'

export const SORT_NOTE = 'Sorting covers the 200 largest groups'
/** The order the server sends. */
const DEFAULT_SORT: { key: SortKey; dir: SortDir } = { key: 'units', dir: 'descending' }

interface Column { key: SortKey; title: string; text(r: SolGroupRow): string }

function columnsOf(result: SolGroupsResult): Column[] {
  const { all, unit, hasMatch, measure } = result
  const measureKind = result.fields.find((f) => f.name === measure)?.kind ?? 'number'
  return [
    { key: 'units', title: unit === 'piece' ? 'Pieces' : 'Sequences', text: (r) => numberText(r.units) },
    { key: 'share', title: 'Share', text: (r) => percentText(r.units, all.units) },
    ...(hasMatch ? [{ key: 'matched', title: 'Matched', text: (r) => percentText(r.matched, r.units) } satisfies Column] : []),
    { key: 'original', title: 'Median recorded', text: (r) => medianText(r.medianOriginalMs, r.units) },
    { key: 'replayed', title: 'Median replayed', text: (r) => medianText(r.medianReplayedMs, r.units) },
    ...(measure !== null ? [
      { key: 'sum', title: `Sum ${measure}`, text: (r) => measureText(r.sum, measureKind) },
      { key: 'average', title: `Avg ${measure}`, text: (r) => measureText(r.average, measureKind) },
    ] satisfies Column[] : []),
  ]
}

const line: CSSProperties = { borderBottom: '1px solid var(--rule)' }
const cell: CSSProperties = { ...line, padding: '4px 10px', whiteSpace: 'nowrap', textAlign: 'right' }
const numberCell: CSSProperties = { ...cell, fontFamily: 'var(--font-mono)', fontVariantNumeric: 'tabular-nums' }
/** Stays in view while the numbers scroll sideways, and never takes more than 40% of the table's box. */
const nameCell: CSSProperties = {
  ...cell, textAlign: 'left', maxWidth: 'min(280px, 40cqw)', overflow: 'hidden', textOverflow: 'ellipsis',
  position: 'sticky', left: 0, zIndex: 1, background: 'var(--surface-paper)',
}
/** Titles wrap, so a column is as wide as its numbers need. */
const head: CSSProperties = {
  position: 'sticky', top: 0, zIndex: 1, background: 'var(--surface-paper)', whiteSpace: 'normal', verticalAlign: 'bottom',
}
const headButton: CSSProperties = {
  display: 'flex', alignItems: 'flex-end', width: '100%', font: 'inherit', fontWeight: 600, textAlign: 'inherit', padding: 0, border: 0,
  background: 'none', color: 'inherit', cursor: 'pointer',
}
const headTitle: CSSProperties = { minWidth: 0, maxWidth: 140, overflowWrap: 'break-word' }

/** One row per group: All first, the groups sorted by a header, `Other` last. */
export function GroupTable({ result, dimmed }: { result: SolGroupsResult; dimmed: boolean }) {
  const [picked, setPicked] = useState(DEFAULT_SORT)
  const { groupBy, groups, other, otherValues } = result
  const columns = columnsOf(result)
  // the sorted column can go with its measure or match
  const sort = picked.key === 'value' || columns.some((c) => c.key === picked.key) ? picked : DEFAULT_SORT
  const sorted = useMemo(() => sortGroups(groups, sort.key, sort.dir), [groups, sort.key, sort.dir])

  const kind = groupBy === MATCHED_GROUP ? 'matched' : result.fields.find((f) => f.name === groupBy)?.kind ?? 'text'
  const groupTitle = groupBy === null ? 'Group' : groupBy === MATCHED_GROUP ? 'Matched' : groupBy

  const header = (key: SortKey, title: string) => {
    const active = sort.key === key
    // the first click shows the largest first, but names from A
    const first: SortDir = key === 'value' ? 'ascending' : 'descending'
    const dir: SortDir = !active ? first : sort.dir === 'ascending' ? 'descending' : 'ascending'
    const arrow = <span aria-hidden style={{ flex: 'none', width: 14 }}>{active ? (sort.dir === 'ascending' ? '▲' : '▼') : ''}</span>
    return (
      <th key={key} scope="col" aria-sort={active ? sort.dir : undefined}
        style={{ ...(key === 'value' ? nameCell : cell), ...head, ...(key === 'value' ? { zIndex: 2 } : {}) }}>
        {/* the arrow is on the inner side, so the title lines up with its column */}
        <button type="button" style={{ ...headButton, justifyContent: key === 'value' ? 'flex-start' : 'flex-end' }}
          onClick={() => setPicked({ key, dir })}>
          {key !== 'value' && arrow}<span data-label style={headTitle}>{title}</span>{key === 'value' && arrow}
        </button>
      </th>
    )
  }
  const row = (key: string, name: string, r: SolGroupRow, style?: CSSProperties) => (
    <tr key={key} style={style}>
      <th scope="row" title={name} style={{ ...nameCell, fontWeight: 'inherit' }}>{name}</th>
      {columns.map((c) => <td key={c.key} style={numberCell}>{c.text(r)}</td>)}
    </tr>
  )

  return (
    <div data-testid="group-table" data-dimmed={dimmed} aria-busy={dimmed}
      style={{ flex: 1, minHeight: 0, overflow: 'auto', position: 'relative', containerType: 'inline-size', opacity: dimmed ? 0.6 : 1 }}>
      <table aria-label={groupBy === null ? 'All sequences' : `Sequences by ${groupTitle}`}
        style={{ width: '100%', borderCollapse: 'separate', borderSpacing: 0, fontSize: 13 }}>
        <thead><tr>{header('value', groupTitle)}{columns.map((c) => header(c.key, c.title))}</tr></thead>
        <tbody>
          {row('all', 'All', result.all, { fontWeight: 600 })}
          {sorted.map((r) => row(`${typeof r.value}:${r.value}`, groupText(r.value, kind), r,
            { fontWeight: 400, color: r.value === null ? 'var(--ink-secondary)' : undefined }))}
          {other && row('other', `Other (${numberText(otherValues)} values)`, other, { fontWeight: 400, color: 'var(--ink-secondary)' })}
        </tbody>
      </table>
      {other && <p style={{ margin: 0, padding: '4px 10px', fontSize: 12, color: 'var(--ink-secondary)' }}>{SORT_NOTE}</p>}
    </div>
  )
}

// @vitest-environment jsdom
import { afterEach, describe, expect, it } from 'vitest'
import { cleanup, fireEvent, render, screen, within } from '@testing-library/react'
import type { SolGroupsResult } from '../../api/client'
// with its extension: on a case-insensitive disk './GroupTable' is groupTable.ts
import { GroupTable } from './GroupTable.tsx'
import { groupRow, groupsResult } from './testFixtures'

afterEach(cleanup)

const show = (over: Partial<SolGroupsResult> = {}) => render(<GroupTable result={groupsResult(over)} dimmed={false} />)
const headers = () => screen.getAllByRole('columnheader').map((h) => within(h).getByRole('button').getAttribute('aria-label') ?? h.querySelector('[data-label]')!.textContent)
const rows = () => screen.getAllByRole('row').slice(1).map((r) => [...r.children].map((c) => c.textContent))
const names = () => rows().map((r) => r[0])
const sortBy = (name: string) => fireEvent.click(screen.getByRole('button', { name }))
const ariaSort = (name: string) => screen.getByRole('button', { name }).closest('th')!.getAttribute('aria-sort')

describe('GroupTable', () => {
  it('shows All first, then the groups in the server order', () => {
    show()
    expect(headers()).toEqual(['plan', 'Sequences', 'Share', 'Matched', 'Median recorded', 'Median replayed'])
    expect(rows()).toEqual([
      ['All', '500', '100%', '42%', '2h10m', '3m05s'],
      ['pro', '310', '62%', '55%', '1h48m', '2m51s'],
      ['free', '170', '34%', '21%', '3h02m', '4m10s'],
      ['(none)', '20', '4%', '0%', '12s', '12s'],
    ])
    expect(screen.queryByText('Sorting covers the 200 largest groups')).toBeNull()
  })

  it('shows Sum and Average only with a measure', () => {
    show({
      measure: 'amount', all: groupRow(null, 12500, { measureCount: 3, sum: 51200, average: 120.456 }),
      groups: [groupRow('pro', 12500, { measureCount: 3, sum: 51200, average: 120.456 }), groupRow('free', 0)],
    })
    expect(headers().slice(-2)).toEqual(['Sum amount', 'Avg amount'])
    expect(rows()[1]).toEqual(['pro', '12,500', '100%', '0%', '0s', '0s', '51,200', '120.46'])
    expect(rows()[2]).toEqual(['free', '0', '0%', '—', '—', '—', '—', '—'])
  })

  it('formats a duration measure as durations', () => {
    show({ fields: [{ name: 'wait', kind: 'duration' }], measure: 'wait', groups: [groupRow('pro', 2, { sum: 90_000, average: 45_000 })] })
    expect(rows()[1].slice(-2)).toEqual(['1m30s', '45s'])
  })

  it('counts pieces, and has no Matched column without a match', () => {
    show({ unit: 'piece', hasMatch: false })
    expect(headers()).toEqual(['plan', 'Pieces', 'Share', 'Median recorded', 'Median replayed'])
  })

  it('names the Matched group and its values', () => {
    show({ groupBy: '#matched', groups: [groupRow(false, 290), groupRow(true, 210)] })
    expect(headers()[0]).toBe('Matched')
    expect(names()).toEqual(['All', 'no', 'yes'])
  })

  it('shows only All when nothing is grouped', () => {
    show({ groupBy: null, groups: [], fields: [], hasMatch: false })
    expect(names()).toEqual(['All'])
  })

  it('sorts on a header click, toggles on the next one, and keeps All first and Other last', () => {
    show({ other: groupRow(null, 900, { matched: 900 }), otherValues: 1234 })
    expect(ariaSort('Sequences')).toBe('descending')
    sortBy('plan')
    expect(ariaSort('plan')).toBe('ascending')
    expect(ariaSort('Sequences')).toBeNull()
    expect(names()).toEqual(['All', 'free', 'pro', '(none)', 'Other (1,234 values)'])
    sortBy('plan')
    expect(ariaSort('plan')).toBe('descending')
    expect(names()).toEqual(['All', 'pro', 'free', '(none)', 'Other (1,234 values)'])
    sortBy('Median recorded')
    expect(ariaSort('Median recorded')).toBe('descending')
    expect(names()).toEqual(['All', 'free', 'pro', '(none)', 'Other (1,234 values)'])
    expect(screen.getByText('Sorting covers the 200 largest groups')).toBeTruthy()
  })

  it('goes back to the default order when the sorted column goes', () => {
    const { rerender } = render(<GroupTable result={groupsResult({ measure: 'amount' })} dimmed={false} />)
    sortBy('Sum amount')
    rerender(<GroupTable result={groupsResult()} dimmed />)
    expect(ariaSort('Sequences')).toBe('descending')
    expect(names()).toEqual(['All', 'pro', 'free', '(none)'])
    expect(screen.getByTestId('group-table').getAttribute('data-dimmed')).toBe('true')
  })
})

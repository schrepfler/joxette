// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from 'vitest'
import { cleanup, fireEvent, render, screen } from '@testing-library/react'
import type { SolModelRow } from '../../api/client'
import { TimingPanel, parseDuration } from './TimingPanel'
import { timingEdit, type ElementRef } from './solEdits'

afterEach(cleanup)

const QUERY = 'match search_page >> Gap1()* >> checkout'
const target: ElementRef = { kind: 'gap', label: 'Gap1', sourceStart: 21, sourceEnd: 28 }
const row: SolModelRow = { label: 'Gap1', gap: true, count: 3, kind: 'gap', element: 1, sourceStart: 21, sourceEnd: 28, medianOriginalMs: 3000, p90OriginalMs: 120000, reached: 3, optional: true }

function setup(scope: 'this' | 'from-here' = 'this') {
  const onApply = vi.fn()
  const onCancel = vi.fn()
  render(<TimingPanel target={target} scope={scope} query={QUERY} row={row} onApply={onApply} onCancel={onCancel} />)
  return { onApply, onCancel }
}
const duration = () => screen.getByLabelText('Duration') as HTMLInputElement

describe('TimingPanel', () => {
  it.each([
    [undefined, 'Cap at'],
    ['scale', 'Scale by'],
    ['cut', 'Cut'],
    ['fixed', 'Fixed wait'],
  ] as const)('starts on the rule %s', (initialKind, label) => {
    render(<TimingPanel target={target} scope="this" query={QUERY} row={row} initialKind={initialKind}
      onApply={vi.fn()} onCancel={vi.fn()} />)
    expect((screen.getByLabelText(label) as HTMLInputElement).checked).toBe(true)
  })

  it('offers the four rules and shows the scope', () => {
    setup()
    for (const l of ['Cut', 'Cap at', 'Fixed wait', 'Scale by']) expect(screen.getByLabelText(l)).toBeTruthy()
    expect(screen.getByText('This element')).toBeTruthy()
    cleanup()
    setup('from-here')
    expect(screen.getByText('From here on')).toBeTruthy()
  })

  it('previews a cap and shows the row hints', () => {
    setup()
    fireEvent.click(screen.getByLabelText('Cap at'))
    fireEvent.change(duration(), { target: { value: '2s' } })
    expect(screen.getByText('set Gap1.pace = least(Gap1.dt, 2s)')).toBeTruthy()
    expect(screen.getByText('median 3s · p90 2min')).toBeTruthy()
  })

  it('applies the Task 1 timing edit', () => {
    const { onApply } = setup()
    fireEvent.click(screen.getByLabelText('Cap at'))
    fireEvent.change(duration(), { target: { value: '500ms' } })
    fireEvent.click(screen.getByRole('button', { name: 'Apply' }))
    expect(onApply).toHaveBeenCalledWith(timingEdit(QUERY, target, 'this', { kind: 'cap', ms: 500 }))
  })

  it('disables Apply for an unparsable duration', () => {
    setup()
    fireEvent.click(screen.getByLabelText('Cap at'))
    fireEvent.change(duration(), { target: { value: '2 hours' } })
    expect(screen.getByText('Use a duration like 2s, 5min, 1h')).toBeTruthy()
    expect((screen.getByRole('button', { name: 'Apply' }) as HTMLButtonElement).disabled).toBe(true)
  })

  it('scales by a positive number only', () => {
    const { onApply } = setup()
    fireEvent.click(screen.getByLabelText('Scale by'))
    const factor = screen.getByLabelText('Factor')
    fireEvent.change(factor, { target: { value: '0' } })
    expect((screen.getByRole('button', { name: 'Apply' }) as HTMLButtonElement).disabled).toBe(true)
    fireEvent.change(factor, { target: { value: '4' } })
    fireEvent.click(screen.getByRole('button', { name: 'Apply' }))
    expect(onApply).toHaveBeenCalledOnce()
  })

  it('cancels on Escape', () => {
    const { onCancel } = setup()
    fireEvent.keyDown(duration(), { key: 'Escape' })
    expect(onCancel).toHaveBeenCalled()
  })

  it.each([['500ms', 500], ['2s', 2000], ['1.5min', 90000], ['1h', 3600000], ['1d', 86400000], ['2 hours', null], ['', null]])(
    'parses %s', (text, ms) => expect(parseDuration(text)).toBe(ms))
})

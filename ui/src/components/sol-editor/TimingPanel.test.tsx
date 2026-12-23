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
    expect(onApply).toHaveBeenCalledWith(timingEdit(QUERY, target, 'this', { kind: 'cap', ms: 500, text: '500ms' }))
    expect(onApply.mock.calls[0][0].changes.at(-1).insert).toBe('\nset Gap1.pace = least(Gap1.dt, 500ms)')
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

  const apply = () => screen.getByRole('button', { name: 'Apply' }) as HTMLButtonElement
  const useParam = () => screen.getByLabelText('Use a parameter') as HTMLInputElement
  const paramName = () => screen.getByLabelText('Parameter name') as HTMLInputElement
  const open = (query: string) => {
    const onApply = vi.fn()
    const at = query.indexOf('*')
    render(<TimingPanel target={{ kind: 'gap', label: null, sourceStart: at, sourceEnd: at + 1 }} scope="this" query={query} row={null}
      onApply={onApply} onCancel={vi.fn()} />)
    return onApply
  }

  it.each([['Cut', false], ['Cap at', true], ['Fixed wait', true], ['Scale by', false]])('%s offers a parameter: %s', (rule, offered) => {
    setup()
    fireEvent.click(screen.getByLabelText(rule))
    expect(screen.queryByLabelText('Use a parameter') !== null).toBe(offered)
    expect(screen.queryByLabelText('Parameter name')).toBeNull()
  })

  it.each([
    ['match a >> * >> b', 'Cap at', 'cap'],
    ['match a >> * >> b', 'Fixed wait', 'wait'],
    ['param cap = 1s\nmatch a >> * >> b', 'Cap at', 'cap2'],
  ])('in %j, %s suggests %s', (query, rule, name) => {
    open(query)
    fireEvent.click(screen.getByLabelText(rule))
    fireEvent.click(useParam())
    expect(paramName().value).toBe(name)
  })

  it('the suggestion follows the rule until a name is typed; a rule without one ignores it', () => {
    const onApply = open('match a >> * >> b')
    fireEvent.click(useParam())
    fireEvent.click(screen.getByLabelText('Fixed wait'))
    expect(paramName().value).toBe('wait')
    fireEvent.change(paramName(), { target: { value: 'pause' } })
    fireEvent.click(screen.getByLabelText('Cap at'))
    expect(paramName().value).toBe('pause')
    fireEvent.click(screen.getByLabelText('Cut'))
    fireEvent.click(apply())
    expect(onApply.mock.calls[0][0].changes.map((c: { insert: string }) => c.insert)).toEqual(['Gap1()', '\nset Gap1.pace = 0s'])
  })

  it('applies the parameter line and its use as one edit, both previewed', () => {
    const onApply = open('match a >> * >> b')
    fireEvent.click(useParam())
    expect(screen.getByText('param cap = 2s')).toBeTruthy()
    expect(screen.getByText('set Gap1.pace = least(Gap1.dt, $cap)')).toBeTruthy()
    fireEvent.click(apply())
    expect(onApply).toHaveBeenCalledTimes(1)
    expect(onApply.mock.calls[0][0].changes).toEqual([
      { from: 0, to: 0, insert: 'param cap = 2s\n' },
      { from: 11, to: 11, insert: 'Gap1()' },
      { from: 17, to: 17, insert: '\nset Gap1.pace = least(Gap1.dt, $cap)' },
    ])
  })

  it.each([
    ['1x', '"1x" is not a valid name'],
    ['n', 'There is already a parameter n'],
  ])('the parameter name %s blocks Apply with a reason', (name, reason) => {
    open('param n = 1\nmatch a >> * >> b')
    fireEvent.click(useParam())
    fireEvent.change(paramName(), { target: { value: name } })
    expect(apply().disabled).toBe(true)
    expect(screen.getByRole('alert').textContent).toBe(reason)
    expect(paramName().getAttribute('aria-invalid')).toBe('true')
    expect(duration().getAttribute('aria-invalid')).toBe('false')
    fireEvent.click(useParam())
    expect(apply().disabled).toBe(false)
  })

  const LITERALS = [
    ['4.1min', '4.1min'], ['8.7min', '8.7min'], ['2.3h', '2.3h'], ['1.5s', '1.5s'], ['2s', '2s'], ['1w', '1w'], ['90s', '90s'],
    ['  4.1  min ', '4.1min'],
  ]
  const WAITS = [
    { rule: 'Cap at', name: 'cap', pace: (d: string) => `least(Gap1.dt, ${d})` },
    { rule: 'Fixed wait', name: 'wait', pace: (d: string) => d },
  ]
  it.each(WAITS.flatMap((w) => LITERALS.map(([typed, written]) => ({ ...w, typed, written }))))(
    '$rule writes $typed as $written, also as a parameter', ({ rule, name, pace, typed, written }) => {
      const onApply = open('match a >> * >> b')
      const inserts = (call: number) => onApply.mock.calls[call][0].changes.map((c: { insert: string }) => c.insert)
      fireEvent.click(screen.getByLabelText(rule))
      fireEvent.change(duration(), { target: { value: typed } })
      expect(screen.getByText(`set Gap1.pace = ${pace(written)}`)).toBeTruthy()
      fireEvent.click(apply())
      expect(inserts(0)).toEqual(['Gap1()', `\nset Gap1.pace = ${pace(written)}`])
      fireEvent.click(useParam())
      expect(screen.getByText(`param ${name} = ${written}`)).toBeTruthy()
      fireEvent.click(apply())
      expect(inserts(1)).toEqual([`param ${name} = ${written}\n`, 'Gap1()', `\nset Gap1.pace = ${pace(`$${name}`)}`])
    })

  it('a negative duration is refused as before', () => {
    setup()
    fireEvent.change(duration(), { target: { value: '-2s' } })
    expect(screen.getByRole('alert').textContent).toBe('Use a duration like 2s, 5min, 1h')
    expect(apply().disabled).toBe(true)
  })

  it.each([['500ms', 500], ['2s', 2000], ['1.5min', 90000], ['1h', 3600000], ['1d', 86400000], ['1w', 604800000], ['-2s', null], ['-0s', null], ['-0.5ms', null], ['2 hours', null], ['', null]])(
    'parses %s', (text, ms) => expect(parseDuration(text)).toBe(ms))

  it('the slider writes a duration up to the recorded waits', () => {
    setup()
    const slider = screen.getByRole('slider', { name: 'Duration, up to the recorded waits' })
    fireEvent.change(slider, { target: { value: '50' } })
    expect(duration().value).toBe('30s')
    fireEvent.change(slider, { target: { value: '100' } })
    expect(duration().value).toBe('2min')
    fireEvent.change(slider, { target: { value: '0' } })
    expect(duration().value).toBe('0s')
  })
})

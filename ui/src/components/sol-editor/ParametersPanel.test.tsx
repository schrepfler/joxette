// @vitest-environment jsdom
import { useState } from 'react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { cleanup, fireEvent, render, screen } from '@testing-library/react'
import type { SolHints } from '../../api/client'
import { ParametersPanel } from './ParametersPanel'
import { changedValues, type ParamDrafts, type SolParam } from './solParams'

afterEach(cleanup)

const PARAMS: SolParam[] = [
  { name: 'cap', type: 'duration', default: '5min' },
  { name: 'n', type: 'integer', default: 3 },
  { name: 'rate', type: 'number', default: 1.5 },
  { name: 'plan', type: 'string', default: "p'ro" },
  { name: 'on', type: 'boolean', default: true },
]
const input = (name: string) => screen.getByLabelText(name) as HTMLInputElement
const button = (name: string) => screen.getByRole('button', { name }) as HTMLButtonElement
const describedBy = (el: HTMLElement) => el.getAttribute('aria-describedby')!.split(' ').map((id) => document.getElementById(id)!.textContent)

const setDefaults = vi.fn()
function Harness({ params = PARAMS, blocked, query, hints }: { params?: SolParam[]; blocked?: string; query?: string; hints?: SolHints }) {
  const [drafts, setDrafts] = useState<ParamDrafts>({})
  const { values, invalid } = changedValues(drafts, params)
  return <ParametersPanel params={params} drafts={drafts} onDrafts={setDrafts} changed={Object.keys(values).length > 0} invalid={invalid}
    onSetDefaults={setDefaults} setDefaultsBlocked={blocked ?? null} query={query} hints={hints} />
}

describe('ParametersPanel', () => {
  it('is absent without parameters', () => {
    const { container } = render(<Harness params={[]} />)
    expect(container.innerHTML).toBe('')
  })

  it('lists the parameters in order, each labelled, with its default', () => {
    render(<Harness />)
    expect(screen.getByRole('group', { name: 'Parameters' })).toBeTruthy()
    expect([...document.querySelectorAll('input')].map((i) => [i.labels![0].textContent, i.type, i.type === 'checkbox' ? i.checked : i.value]))
      .toEqual([['cap', 'text', '5min'], ['n', 'text', '3'], ['rate', 'text', '1.5'], ['plan', 'text', "p'ro"], ['on', 'checkbox', true]])
    expect(['cap', 'n', 'rate', 'plan', 'on'].map((n) => describedBy(input(n))))
      .toEqual([['default 5min'], ['default 3'], ['default 1.5'], ["default 'p''ro'"], ['default true']])
    expect(button('Set as default').disabled).toBe(true)
    expect(button('Reset').disabled).toBe(true)
  })

  it('an invalid value has its problem tied to its input, and only Reset is offered', () => {
    render(<Harness />)
    fireEvent.change(input('cap'), { target: { value: 'abc' } })
    expect(input('cap').getAttribute('aria-invalid')).toBe('true')
    expect(describedBy(input('cap'))).toEqual(['default 5min', 'Use a duration like 2s, 5min, 1h'])
    expect(input('n').getAttribute('aria-invalid')).toBe('false')
    expect(screen.getByRole('status').textContent).toBe('The preview still shows the last valid values')
    expect(button('Set as default').disabled).toBe(true)
    fireEvent.click(button('Reset'))
    expect(input('cap').value).toBe('5min')
    expect(screen.getByRole('status').textContent).toBe('')
    expect(button('Reset').disabled).toBe(true)
  })

  it.each([['300s', true], ['5min', true], ['4min', false]])('cap %s: nothing changed %s', (value, same) => {
    render(<Harness />)
    fireEvent.change(input('cap'), { target: { value: '1h' } })
    fireEvent.change(input('cap'), { target: { value } })
    expect(input('cap').value).toBe(value)
    expect(button('Set as default').disabled).toBe(same)
    expect(button('Reset').disabled).toBe(same)
  })

  it('a value typed back to the default follows a new default again', () => {
    const { rerender } = render(<Harness />)
    fireEvent.change(input('cap'), { target: { value: '5mi' } })
    fireEvent.change(input('cap'), { target: { value: '5min' } })
    fireEvent.click(input('on'))
    expect(input('on').checked).toBe(false)
    fireEvent.click(input('on'))
    rerender(<Harness params={[{ ...PARAMS[0], default: '1h' }, { ...PARAMS[4], default: false }]} />)
    expect(input('cap').value).toBe('1h')
    expect(input('on').checked).toBe(false)
  })

  it('Set as default hands over the changed values, and says why when it cannot', () => {
    const { rerender } = render(<Harness />)
    fireEvent.change(input('cap'), { target: { value: '2 min' } })
    fireEvent.click(input('on'))
    fireEvent.change(input('n'), { target: { value: ' 3' } })
    fireEvent.click(button('Set as default'))
    expect(setDefaults).toHaveBeenCalledTimes(1)
    rerender(<Harness blocked="The query changed" />)
    expect(button('Set as default').disabled).toBe(true)
    expect(button('Set as default').title).toBe('The query changed')
  })
})

describe('ParametersPanel suggestions', () => {
  const params: SolParam[] = [{ name: 'plan', type: 'string', default: 'pro' }, { name: 'min', type: 'number', default: 1 }]
  const query = "param plan = 'pro'\nparam min = 1\nmatch A(paid)\nfilter A[0].plan = $plan and $min <= A[0].amount"
  const field = { indexed: false, present: 1 }
  const hints: SolHints = { sampledPerEvent: 200, eventsCut: false, events: [{ name: 'paid', sampled: 200, fields: [
    { ...field, name: 'plan', kind: 'text', distinct: 3, values: [{ value: 'pro', count: 140 }, { value: "O'Brien", count: 50 }, { value: 'free', count: 10 }] },
    { ...field, name: 'amount', kind: 'number', distinct: 180, values: [], example: '12.5', min: 0.5, max: 940 },
  ] }] }
  const options = () => screen.queryAllByRole('option').map((o) => o.textContent)
  const open = () => render(<Harness params={params} query={query} hints={hints} />)

  it("offers the field's values as plain text, all of them while the value is one of them", () => {
    open()
    expect(options()).toEqual([])
    fireEvent.focus(input('plan'))
    expect(options()).toEqual(['pro140 of 200', "O'Brien50 of 200", 'free10 of 200'])
    fireEvent.mouseDown(screen.getByRole('option', { name: /O'Brien/ }))
    expect(input('plan').value).toBe("O'Brien")
    expect(options()).toEqual([])
    setDefaults.mockClear()
    fireEvent.click(button('Set as default'))
    expect(setDefaults).toHaveBeenCalledTimes(1)
  })

  it('still takes any text, narrowing what is offered', () => {
    open()
    fireEvent.focus(input('plan'))
    fireEvent.change(input('plan'), { target: { value: 'R' } })
    expect(options()).toEqual(['pro140 of 200', "O'Brien50 of 200", 'free10 of 200'])
    fireEvent.change(input('plan'), { target: { value: 'fr' } })
    expect(options()).toEqual(['free10 of 200'])
    fireEvent.change(input('plan'), { target: { value: 'gold' } })
    expect(screen.queryByRole('listbox')).toBeNull()
    expect(input('plan').getAttribute('aria-expanded')).toBe('false')
    expect(input('plan').value).toBe('gold')
    fireEvent.keyDown(input('plan'), { key: 'Enter' })
    expect(input('plan').value).toBe('gold')
  })

  it('Enter keeps the typed text when the same values stay offered', () => {
    const plans = ['pro', 'premium'].map((value) => ({ value, count: 5 }))
    render(<Harness params={params} query={query}
      hints={{ ...hints, events: [{ name: 'paid', sampled: 200, fields: [{ ...field, name: 'plan', kind: 'text', distinct: 2, values: plans }] }] }} />)
    fireEvent.focus(input('plan'))
    fireEvent.keyDown(input('plan'), { key: 'ArrowDown' })
    fireEvent.change(input('plan'), { target: { value: 'pr' } })
    expect(options()).toHaveLength(2)
    fireEvent.keyDown(input('plan'), { key: 'Enter' })
    expect(input('plan').value).toBe('pr')
  })

  it('picks with the keyboard', () => {
    open()
    fireEvent.focus(input('plan'))
    fireEvent.keyDown(input('plan'), { key: 'ArrowDown' })
    fireEvent.keyDown(input('plan'), { key: 'ArrowDown' })
    fireEvent.keyDown(input('plan'), { key: 'Enter' })
    expect(input('plan').value).toBe("O'Brien")
  })

  it('shows a range tied to its input, before what is wrong with the value', () => {
    open()
    expect(input('min').getAttribute('role')).toBeNull()
    expect(describedBy(input('min'))).toEqual(['default 1', '0.5 to 940 in recent messages'])
    fireEvent.change(input('min'), { target: { value: 'x' } })
    expect(describedBy(input('min'))).toEqual(['default 1', '0.5 to 940 in recent messages', 'Use a number'])
  })

  it.each<[string, string | undefined, SolHints | undefined]>([
    ['hints', query, undefined], ['a query', undefined, hints], ['a compared field', 'match A(paid)', hints],
    ['events', query, { ...hints, events: [] }],
  ])('is a plain input without %s', (_, q, h) => {
    render(<Harness params={params} query={q} hints={h} />)
    fireEvent.focus(input('plan'))
    expect(options()).toEqual([])
    expect(input('plan').getAttributeNames().filter((n) => n === 'role' || (n.startsWith('aria-') && !['aria-label', 'aria-invalid', 'aria-describedby'].includes(n)))).toEqual([])
    expect(describedBy(input('min'))).toEqual(['default 1'])
  })

  it('keeps the input, its focus and text when hints arrive while typing', () => {
    const { rerender } = render(<Harness params={params} query={query} />)
    const el = input('plan')
    el.focus()
    fireEvent.change(el, { target: { value: 'fr' } })
    rerender(<Harness params={params} query={query} hints={hints} />)
    expect(input('plan')).toBe(el)
    expect(document.activeElement).toBe(el)
    expect(el.value).toBe('fr')
    expect(el.getAttribute('role')).toBe('combobox')
  })
})

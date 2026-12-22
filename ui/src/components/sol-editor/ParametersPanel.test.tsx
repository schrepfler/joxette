// @vitest-environment jsdom
import { useState } from 'react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { cleanup, fireEvent, render, screen } from '@testing-library/react'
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
function Harness({ params = PARAMS, blocked }: { params?: SolParam[]; blocked?: string }) {
  const [drafts, setDrafts] = useState<ParamDrafts>({})
  const { values, invalid } = changedValues(drafts, params)
  return <ParametersPanel params={params} drafts={drafts} onDrafts={setDrafts} changed={Object.keys(values).length > 0} invalid={invalid}
    onSetDefaults={setDefaults} setDefaultsBlocked={blocked ?? null} />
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

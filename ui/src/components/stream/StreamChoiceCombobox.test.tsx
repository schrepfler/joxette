// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from 'vitest'
import { cleanup, fireEvent, render, screen } from '@testing-library/react'
import { useState } from 'react'
import { ChoiceCombobox } from './StreamChoiceCombobox'

const TYPES = ['order', 'customer', 'order_line']

function Host({ onPick }: { onPick(v: string): void }) {
  const [v, setV] = useState('order')
  return (
    <>
      <ChoiceCombobox label="Entity type" value={v} choices={TYPES} onPick={x => { onPick(x); setV(x) }} />
      <button type="button" onClick={() => setV('customer')}>elsewhere</button>
    </>
  )
}

afterEach(cleanup)
const box = () => screen.getByRole('combobox', { name: 'Entity type' }) as HTMLInputElement
const listed = () => screen.queryAllByRole('option').map(o => o.textContent)
const type = (text: string) => {
  fireEvent.focus(box())
  fireEvent.change(box(), { target: { value: text } })
}

describe('ChoiceCombobox', () => {
  it('lists every choice on focus and filters by a case-insensitive contains', () => {
    render(<Host onPick={vi.fn()} />)
    expect(box().value).toBe('order')
    fireEvent.focus(box())
    expect(listed()).toEqual(TYPES)
    fireEvent.change(box(), { target: { value: 'ORD' } })
    expect(listed()).toEqual(['order', 'order_line'])
  })

  it.each([
    ['CUSTOMER', 'customer'],   // the exact name, any case
    ['line', 'order_line'],     // the only match
  ])('Enter on %j picks %j', (text, picked) => {
    const onPick = vi.fn()
    render(<Host onPick={onPick} />)
    type(text)
    fireEvent.keyDown(box(), { key: 'Enter' })
    expect(onPick).toHaveBeenCalledWith(picked)
    expect(box().value).toBe(picked)
  })

  it('picks an option with the mouse, and Enter on the chosen value changes nothing', () => {
    const onPick = vi.fn()
    render(<Host onPick={onPick} />)
    type('ORDER')
    fireEvent.keyDown(box(), { key: 'Enter' })
    expect(onPick).not.toHaveBeenCalled()
    fireEvent.focus(box())
    fireEvent.mouseDown(screen.getByRole('option', { name: 'customer' }))
    expect(onPick).toHaveBeenCalledWith('customer')
  })

  it.each(['ord', 'nope'])('marks %j invalid without taking it; leaving the box shows the chosen value', text => {
    const onPick = vi.fn()
    render(<Host onPick={onPick} />)
    type(text)
    fireEvent.keyDown(box(), { key: 'Enter' })
    expect(box().getAttribute('aria-invalid')).toBe('true')
    expect(onPick).not.toHaveBeenCalled()
    fireEvent.blur(box())
    expect(box().value).toBe('order')
    expect(box().getAttribute('aria-invalid')).toBeNull()
  })

  it.each([
    ['CUSTOMER', 'customer'], ['cust', 'customer'], ['line', 'order_line'],
  ])('leaving the box with %j picks %j, as Enter would', (text, picked) => {
    const onPick = vi.fn()
    render(<Host onPick={onPick} />)
    type(text)
    fireEvent.blur(box())
    expect(onPick).toHaveBeenCalledWith(picked)
    expect(box().value).toBe(picked)
  })

  it.each(['ord', 'nope'])('leaving the box with unresolvable %j shows the chosen value again', text => {
    const onPick = vi.fn()
    render(<Host onPick={onPick} />)
    type(text)
    fireEvent.blur(box())
    expect(onPick).not.toHaveBeenCalled()
    expect(box().value).toBe('order')
    expect(box().getAttribute('aria-invalid')).toBeNull()
  })

  it('follows a value changed elsewhere, dropping unfinished text', () => {
    render(<Host onPick={vi.fn()} />)
    type('cu')
    fireEvent.click(screen.getByRole('button', { name: 'elsewhere' }))
    expect(box().value).toBe('customer')
  })
})

describe('ChoiceCombobox pill clearing', () => {
  function Pilled() {
    const [v, setV] = useState('order')
    return <ChoiceCombobox label="Entity type" value={v} choices={TYPES} onPick={setV} onClear={() => setV('')} />
  }
  it('× moves focus to the search box', () => {
    render(<Pilled />)
    fireEvent.click(screen.getByRole('button', { name: 'Clear entity type' }))
    expect(document.activeElement).toBe(box())
  })
  it('Backspace on the empty search box moves focus to the search box', () => {
    render(<Pilled />)
    fireEvent.click(screen.getByRole('button', { name: 'Entity type: order' }))
    fireEvent.keyDown(box(), { key: 'Backspace' })
    expect(document.activeElement).toBe(box())
  })
})

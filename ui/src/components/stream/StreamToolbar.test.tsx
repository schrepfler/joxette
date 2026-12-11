// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { cassettesApi, entitiesApi, topicsApi } from '../../api/client'
import { DisplayValueProvider } from './matcherLabels'
import { splitFilterText, StreamToolbar, type StreamToolbarProps } from './StreamToolbar'

function renderToolbar(extra: Partial<StreamToolbarProps> = {}): StreamToolbarProps {
  const props: StreamToolbarProps = {
    source: { kind: 'topics', topics: ['orders'] }, lockSource: false, onSource: vi.fn(),
    lanesBy: 'topic', colourBy: null, onLanesBy: vi.fn(), onColourBy: vi.fn(),
    filters: [], onFilters: vi.fn(), hidden: [], onUnhide: vi.fn(),
    onFind: vi.fn(), findResults: null, findError: null, onPickFind: vi.fn(), onClearFind: vi.fn(), error: null,
    ...extra,
  }
  render(
    <QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}>
      <StreamToolbar {...props} />
    </QueryClientProvider>,
  )
  return props
}

/** The option texts of a combobox's open list. */
const listed = (label: string) =>
  within(screen.getByRole('listbox', { name: `${label} suggestions` })).getAllByRole('option').map(o => o.textContent)

/** A chosen entity type shows as a pill; its text. */
const pillText = (label: string) => screen.getByRole('button', { name: new RegExp(`^${label}: `) }).textContent
/** The type's search box: clicking the pill swaps it in. */
const openBox = (label: string) => {
  if (!screen.queryByRole('combobox', { name: label })) fireEvent.click(screen.getByRole('button', { name: new RegExp(`^${label}: `) }))
  return screen.getByRole('combobox', { name: label }) as HTMLInputElement
}

beforeEach(() => {
  vi.spyOn(topicsApi, 'list').mockResolvedValue([])
  vi.spyOn(entitiesApi, 'list').mockResolvedValue([{ entityType: 'order' }, { entityType: 'payment' }] as never)
})
afterEach(() => {
  cleanup()
  vi.restoreAllMocks()
})

describe('StreamToolbar entity type boxes', () => {
  it('the source picker lists a type in use even when the list lacks it, and a new type clears the entity id', async () => {
    renderToolbar({ source: { kind: 'entity', type: 'legacy', id: 'l-1' } })
    fireEvent.click(screen.getByTestId('stream-source'))
    expect(pillText('Entity type')).toBe('legacy')
    expect((screen.getByRole('combobox', { name: 'Entity id' }) as HTMLInputElement).value).toBe('l-1')
    const type = openBox('Entity type')
    await waitFor(() => expect(listed('Entity type')).toEqual(['order', 'payment', 'legacy']))
    fireEvent.change(type, { target: { value: 'PAY' } })
    fireEvent.keyDown(type, { key: 'Enter' })
    expect(pillText('Entity type')).toBe('payment')
    expect((screen.getByRole('combobox', { name: 'Entity id' }) as HTMLInputElement).value).toBe('')
  })

  it('the entity type timeline row filters its types and opens the picked one', async () => {
    const p = renderToolbar()
    fireEvent.click(screen.getByTestId('stream-source'))
    await waitFor(() => expect(pillText('Entity type timeline')).toBe('order'))
    const type = openBox('Entity type timeline')
    fireEvent.change(type, { target: { value: 'pa' } })
    expect(listed('Entity type timeline')).toEqual(['payment'])
    fireEvent.keyDown(type, { key: 'ArrowDown' })
    fireEvent.keyDown(type, { key: 'Enter' })
    fireEvent.click(screen.getByRole('button', { name: 'Open type' }))
    expect(p.onSource).toHaveBeenCalledWith({ kind: 'entityType', type: 'payment' })
  })

  it('Find\'s entity type is a combobox, and the entity id search follows the picked type', async () => {
    const search = vi.spyOn(cassettesApi, 'searchEntities').mockResolvedValue({ data: [], hasMore: false } as never)
    renderToolbar({ entityTypes: ['order', 'customer', 'payment'] })
    fireEvent.change(screen.getByRole('combobox', { name: 'Find by' }), { target: { value: 'entity' } })
    expect(pillText('Entity type for find')).toBe('order')
    const type = openBox('Entity type for find')
    fireEvent.change(type, { target: { value: 'CUS' } })
    expect(listed('Entity type for find')).toEqual(['customer'])
    fireEvent.keyDown(type, { key: 'ArrowDown' })
    fireEvent.keyDown(type, { key: 'Enter' })
    expect(pillText('Entity type for find')).toBe('customer')
    const find = screen.getByRole('combobox', { name: 'Find' })
    fireEvent.focus(find)
    fireEvent.change(find, { target: { value: 'c-1' } })
    await waitFor(() => expect(search).toHaveBeenCalledWith('customer', expect.objectContaining({ q: 'c-1' })))
  })
})

describe('StreamToolbar topic filter', () => {
  beforeEach(() => {
    vi.spyOn(topicsApi, 'list').mockResolvedValue([
      { topic: 'orders', mode: 'both', paused: false }, { topic: 'payments', mode: 'general', paused: false },
      { topic: 'refunds', mode: 'entity_only', paused: false }, { topic: 'order-audit', mode: 'general', paused: true },
    ] as never)
  })

  it('focuses a filter when the list opens and narrows the topics by a case-insensitive contains', async () => {
    renderToolbar()
    fireEvent.click(screen.getByTestId('stream-source'))
    const filter = screen.getByRole('textbox', { name: 'Filter topics' })
    expect(document.activeElement).toBe(filter)
    const list = screen.getByRole('list', { name: 'Recorded topics' })
    await waitFor(() => expect(within(list).getByRole('button', { name: /order-audit/ })).toBeTruthy())
    expect(within(list).queryByRole('button', { name: /refunds/ })).toBeNull()
    fireEvent.change(filter, { target: { value: 'ORD' } })
    expect(within(list).queryByRole('button', { name: /payments/ })).toBeNull()
    expect(within(list).getByRole('button', { name: 'orders' })).toBeTruthy()
    fireEvent.change(filter, { target: { value: 'zzz' } })
    expect(within(list).getByText('No topics match')).toBeTruthy()
  })

  it('↓ moves from the filter into the list, toggling still adds the topic, and reopening clears the filter', async () => {
    const p = renderToolbar()
    fireEvent.click(screen.getByTestId('stream-source'))
    const list = screen.getByRole('list', { name: 'Recorded topics' })
    await waitFor(() => expect(within(list).getByRole('button', { name: /order-audit/ })).toBeTruthy())
    const filter = screen.getByRole('textbox', { name: 'Filter topics' })
    fireEvent.change(filter, { target: { value: 'ord' } })
    fireEvent.keyDown(filter, { key: 'ArrowDown' })
    expect(document.activeElement).toBe(within(list).getByRole('button', { name: 'orders' }))
    fireEvent.click(within(list).getByRole('button', { name: /order-audit/ }))
    expect(p.onSource).toHaveBeenCalledWith({ kind: 'topics', topics: ['orders', 'order-audit'] })
    fireEvent.click(screen.getByTestId('stream-source'))
    fireEvent.click(screen.getByTestId('stream-source'))
    expect((screen.getByRole('textbox', { name: 'Filter topics' }) as HTMLInputElement).value).toBe('')
  })

  it('↑ on the first topic goes back to the filter, and ↑ in the filter stays there', async () => {
    renderToolbar()
    fireEvent.click(screen.getByTestId('stream-source'))
    const list = screen.getByRole('list', { name: 'Recorded topics' })
    await waitFor(() => expect(within(list).getByRole('button', { name: /order-audit/ })).toBeTruthy())
    const filter = screen.getByRole('textbox', { name: 'Filter topics' })
    fireEvent.keyDown(filter, { key: 'ArrowUp' })
    expect(document.activeElement).toBe(filter)
    fireEvent.keyDown(filter, { key: 'ArrowDown' })
    expect(document.activeElement).toBe(within(list).getByRole('button', { name: 'orders' }))
    fireEvent.keyDown(document.activeElement!, { key: 'ArrowUp' })
    expect(document.activeElement).toBe(filter)
  })

  it('Escape inside the source picker closes it and returns focus to its button', async () => {
    renderToolbar()
    const trigger = screen.getByTestId('stream-source')
    fireEvent.click(trigger)
    const filter = screen.getByRole('textbox', { name: 'Filter topics' })
    expect(document.activeElement).toBe(filter)
    fireEvent.keyDown(filter, { key: 'Escape' })
    expect(screen.queryByRole('list', { name: 'Recorded topics' })).toBeNull()
    expect(document.activeElement).toBe(trigger)
  })

  it('Escape with a resolvable entity type typed cancels it: the type and id are unchanged when reopened', async () => {
    const p = renderToolbar({ source: { kind: 'entity', type: 'order', id: 'o-1' } })
    const trigger = screen.getByTestId('stream-source')
    fireEvent.click(trigger)
    const type = openBox('Entity type')
    await waitFor(() => expect(listed('Entity type')).toEqual(['order', 'payment']))
    fireEvent.change(type, { target: { value: 'pay' } })
    fireEvent.keyDown(type, { key: 'Escape' })
    expect(screen.queryByRole('list', { name: 'Recorded topics' })).toBeNull()
    expect(document.activeElement).toBe(trigger)
    fireEvent.click(trigger)
    expect(pillText('Entity type')).toBe('order')
    expect((screen.getByRole('combobox', { name: 'Entity id' }) as HTMLInputElement).value).toBe('o-1')
    expect(p.onSource).not.toHaveBeenCalled()
  })

  it('a resolvable entity type typed and left (Tab) is taken before "Open entity"', async () => {
    const p = renderToolbar({ source: { kind: 'entity', type: 'order', id: 'o-1' } })
    fireEvent.click(screen.getByTestId('stream-source'))
    const type = openBox('Entity type')
    await waitFor(() => expect(listed('Entity type')).toEqual(['order', 'payment']))
    fireEvent.change(type, { target: { value: 'pay' } })
    fireEvent.blur(type)
    expect(pillText('Entity type')).toBe('payment')
    const id = screen.getByRole('combobox', { name: 'Entity id' })
    fireEvent.change(id, { target: { value: 'p-1' } })
    fireEvent.click(screen.getByRole('button', { name: 'Open entity' }))
    expect(p.onSource).toHaveBeenCalledWith({ kind: 'entity', type: 'payment', id: 'p-1' })
  })
})

describe('StreamToolbar entity type pills', () => {
  it('× on the source picker type clears the type and the entity id', () => {
    const p = renderToolbar({ source: { kind: 'entity', type: 'order', id: 'o-1' } })
    fireEvent.click(screen.getByTestId('stream-source'))
    expect(screen.getByRole('button', { name: 'Entity type: order' })).toBeTruthy()
    fireEvent.click(screen.getByRole('button', { name: 'Clear entity type' }))
    expect(screen.queryByRole('button', { name: /^Entity type: / })).toBeNull()
    expect((screen.getByRole('combobox', { name: 'Entity type' }) as HTMLInputElement).value).toBe('')
    expect((screen.getByRole('combobox', { name: 'Entity id' }) as HTMLInputElement).value).toBe('')
    expect(p.onSource).not.toHaveBeenCalled()
  })

  it('× on the type timeline and Find types clears them', async () => {
    renderToolbar({ entityTypes: ['order', 'customer'] })
    fireEvent.change(screen.getByRole('combobox', { name: 'Find by' }), { target: { value: 'entity' } })
    fireEvent.click(screen.getByRole('button', { name: 'Clear entity type for find' }))
    expect(screen.queryByRole('button', { name: /^Entity type for find: / })).toBeNull()
    fireEvent.click(screen.getByTestId('stream-source'))
    fireEvent.click(await screen.findByRole('button', { name: 'Clear entity type timeline' }))
    expect(screen.queryByRole('button', { name: /^Entity type timeline: / })).toBeNull()
    expect((screen.getByRole('button', { name: 'Open type' }) as HTMLButtonElement).disabled).toBe(true)
  })

  it('Escape from the opened search returns to the pill; Backspace on it empty clears', async () => {
    renderToolbar({ entityTypes: ['order', 'customer'] })
    fireEvent.change(screen.getByRole('combobox', { name: 'Find by' }), { target: { value: 'entity' } })
    const box = openBox('Entity type for find')
    expect(box.value).toBe('')
    expect(listed('Entity type for find')).toEqual(['order', 'customer'])
    fireEvent.keyDown(box, { key: 'Escape' })
    expect(pillText('Entity type for find')).toBe('order')
    fireEvent.keyDown(openBox('Entity type for find'), { key: 'Backspace' })
    expect(screen.queryByRole('button', { name: /^Entity type for find: / })).toBeNull()
  })
})

describe('StreamToolbar new filter mode', () => {
  it('is a dim / hide toggle of aria-pressed buttons, and the next added filter uses it', () => {
    const p = renderToolbar()
    const group = screen.getByRole('group', { name: 'New filter mode' })
    const dim = within(group).getByRole('button', { name: 'dim' })
    const hide = within(group).getByRole('button', { name: 'hide' })
    expect(dim.getAttribute('aria-pressed')).toBe('true')
    expect(hide.getAttribute('aria-pressed')).toBe('false')
    fireEvent.click(hide)
    expect(hide.getAttribute('aria-pressed')).toBe('true')
    expect(dim.getAttribute('aria-pressed')).toBe('false')
    const add = screen.getByRole('combobox', { name: 'Add filter' })
    fireEvent.change(add, { target: { value: 'messageType:OrderPaid' } })
    fireEvent.keyDown(add, { key: 'Enter' })
    expect(p.onFilters).toHaveBeenCalledWith([{ mode: 'hide', key: 'messageType', value: 'OrderPaid' }])
  })

  it('gives every mode a hover title', () => {
    renderToolbar()
    const group = screen.getByRole('group', { name: 'New filter mode' })
    expect(within(group).getAllByRole('button').map(b => b.title)).toEqual([
      'New filters dim: other events fade', 'New filters hide: matching events are removed', 'Show only matching events',
    ])
  })

  it('offers only as a third mode, and the next added filter is an only chip', () => {
    const p = renderToolbar()
    const group = screen.getByRole('group', { name: 'New filter mode' })
    expect(within(group).getAllByRole('button').map(b => b.textContent)).toEqual(['dim', 'hide', 'only'])
    fireEvent.click(within(group).getByRole('button', { name: 'only' }))
    const add = screen.getByRole('combobox', { name: 'Add filter' })
    fireEvent.change(add, { target: { value: 'messageType:OrderPaid' } })
    fireEvent.keyDown(add, { key: 'Enter' })
    expect(p.onFilters).toHaveBeenCalledWith([{ mode: 'only', key: 'messageType', value: 'OrderPaid' }])
  })

  it.each([
    ['dim', 'hide'], ['hide', 'only'], ['only', 'dim'],
  ] as const)('a %s chip shows its mode, keeps the editable value, and its mode button switches it to %s', (mode, next) => {
    const chip = { mode, key: 'messageType', value: 'OrderPaid' } as const
    const p = renderToolbar({ filters: [chip] })
    expect(screen.getByTestId('stream-chip').className).toContain(mode)
    expect(screen.getByRole('button', { name: 'Change value of messageType filter, now OrderPaid' })).toBeTruthy()
    const button = screen.getByRole('button', { name: `Switch messageType to ${next}` })
    expect(button.textContent).toBe(mode)
    fireEvent.click(button)
    expect(p.onFilters).toHaveBeenCalledWith([{ ...chip, mode: next }])
  })
})

describe('StreamToolbar matcher chips', () => {
  it('shows a matcher chip by its label, keeps the id in its names, and edits by id', () => {
    const display = (d: string, v: string) => (d === 'matcher:order' && v === '12' ? 'marketSet' : v)
    const props: StreamToolbarProps = {
      source: { kind: 'topics', topics: ['orders'] }, lockSource: false, onSource: vi.fn(),
      lanesBy: 'topic', colourBy: null, onLanesBy: vi.fn(), onColourBy: vi.fn(),
      filters: [{ mode: 'only', key: 'matcher:order', value: '12' }], onFilters: vi.fn(), hidden: [], onUnhide: vi.fn(),
      onFind: vi.fn(), findResults: null, findError: null, onPickFind: vi.fn(), onClearFind: vi.fn(), error: null,
    }
    render(
      <QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}>
        <DisplayValueProvider display={display}><StreamToolbar {...props} /></DisplayValueProvider>
      </QueryClientProvider>)
    expect(screen.getByTestId('stream-chip-value').textContent).toBe('marketSet')
    expect(screen.getByRole('button', { name: 'Remove matcher:order:12' })).toBeTruthy()
    fireEvent.click(screen.getByTestId('stream-chip-value'))
    expect((screen.getByRole('combobox', { name: 'New value for matcher:order filter' }) as HTMLInputElement).value).toBe('12')
  })

  it.each([
    ['matcher:order:12', { keyPart: 'matcher:order', key: 'matcher:order', rest: '12' }],
    ['matcher:order', null],
    ['matcher:Order:1', null],
  ])('splits the add-filter text %j', (text, expected) => expect(splitFilterText(text)).toEqual(expected))
})

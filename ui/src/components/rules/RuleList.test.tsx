// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from 'vitest'
import { act, cleanup, fireEvent, render, screen, within } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { useReducer } from 'react'
import { draftReducer, newDraft, type DraftRule } from '../../lib/ruleDraft'
import { entityMatcherKind } from '../../lib/ruleKinds'
import { moveTarget, RuleList } from './RuleList'

const dnd = vi.hoisted(() => ({
  targets: new Map<string, { onDrop: (a: unknown) => void }>(),
  handles: new Map<string, HTMLElement>(),
}))
vi.mock('@atlaskit/pragmatic-drag-and-drop/adapter/element-adapter', () => ({
  draggable: (cfg: { element: HTMLElement; dragHandle: HTMLElement }) => {
    dnd.handles.set(cfg.element.dataset.key!, cfg.dragHandle)
    return () => dnd.handles.delete(cfg.element.dataset.key!)
  },
  dropTargetForElements: (cfg: { element: HTMLElement; onDrop: (a: unknown) => void }) => {
    dnd.targets.set(cfg.element.dataset.key!, cfg)
    return () => dnd.targets.delete(cfg.element.dataset.key!)
  },
}))
vi.mock('@atlaskit/pragmatic-drag-and-drop-hitbox/closest-edge/extract-closest-edge', () => ({
  extractClosestEdge: (data: Record<string, unknown>) => data.edge ?? null,
}))
vi.mock('@atlaskit/pragmatic-drag-and-drop-hitbox/closest-edge/attach-closest-edge', () => ({
  attachClosestEdge: (data: Record<string, unknown>) => data,
}))

const kind = entityMatcherKind('fixture')
const stored = (id: number, name: string | null, expression: string): DraftRule =>
  ({ key: `id:${id}`, id, name, source: 'value', expression, origin: 'stored' })
const base = [stored(1, 'marketSet', '$.m'), stored(2, null, '$.r'), stored(3, 'fixture', '$.f')]

function Harness({ readOnly = false, focusKey = null, conflicts = new Map([['id:3', 2]]) }: {
  readOnly?: boolean; focusKey?: string | null; conflicts?: Map<string, number>
}) {
  const [draft, dispatch] = useReducer(draftReducer, newDraft('v1', base))
  return (
    <QueryClientProvider client={new QueryClient()}>
      <RuleList kind={kind} draft={draft} dispatch={dispatch} issues={kind.validate(draft.rules)} stats={new Map([['id:1', 'marketSet · 412 of 500 messages']])}
        conflicts={conflicts} readOnly={readOnly} focusKey={focusKey} emptyText="No matchers"
        form={{ valuePaths: ['$.coverage.fixtureId'], headerKeys: async () => [], scope: 'feed' }} />
    </QueryClientProvider>
  )
}

const row = (key: string) => screen.getAllByRole('listitem').find(li => li.dataset.key === key)!
const rowNames = () => screen.getAllByRole('listitem').filter(li => li.dataset.key).map(li => li.getAttribute('aria-label'))

afterEach(() => { cleanup(); dnd.targets.clear(); dnd.handles.clear() })

describe('RuleList', () => {
  it.each([
    [['a', 'b', 'c'], 'a', 'c', 'bottom', 2],
    [['a', 'b', 'c'], 'c', 'a', 'top', 0],
    [['a', 'b', 'c'], 'a', 'b', 'top', null],
    [['a', 'b', 'c'], 'a', 'a', 'top', null],
  ] as const)('moveTarget(%j, %s onto %s %s) = %s', (keys, moved, target, edge, to) => {
    expect(moveTarget([...keys], moved, target, edge)).toBe(to)
  })

  it('shows rows with their position, stat line and conflict badge', () => {
    render(<Harness />)
    expect(rowNames()).toEqual(['Matcher 1, marketSet', 'Matcher 2, #2', 'Matcher 3, fixture'])
    expect(screen.getByText('marketSet · 412 of 500 messages')).toBeTruthy()
    expect(screen.getByText('2 conflicts')).toBeTruthy()
    expect(screen.getByRole('button', { name: 'Reorder matcher 2, #2' })).toBeTruthy()
  })

  it('Alt+ArrowUp moves the focused row, keeps focus and announces it', () => {
    render(<Harness />)
    const row = screen.getAllByRole('listitem').find(li => li.dataset.key === 'id:3')!
    expect(row.getAttribute('aria-keyshortcuts')).toBe('Alt+ArrowUp Alt+ArrowDown')
    row.focus()
    fireEvent.keyDown(row, { key: 'ArrowUp', altKey: true })
    expect(rowNames()).toEqual(['Matcher 1, marketSet', 'Matcher 2, fixture', 'Matcher 3, #3'])
    expect(screen.getByText('Matcher 3 moved to position 2')).toBeTruthy()
    expect(document.activeElement?.getAttribute('data-key')).toBe('id:3')
  })

  it('Move up / Move down in the overflow menu', () => {
    render(<Harness />)
    fireEvent.click(screen.getByRole('button', { name: 'More actions for matcher marketSet' }))
    fireEvent.click(screen.getByRole('menuitem', { name: 'Move down' }))
    expect(rowNames()[1]).toBe('Matcher 2, marketSet')
  })

  it('a drop reorders through pragmatic-drag-and-drop', () => {
    render(<Harness />)
    act(() => dnd.targets.get('id:3')!.onDrop({ source: { data: { key: 'id:1' } }, self: { data: { edge: 'bottom' } } }))
    expect(rowNames()).toEqual(['Matcher 1, #1', 'Matcher 2, fixture', 'Matcher 3, marketSet'])
  })

  it('edits inline: Enter applies, Escape cancels', () => {
    render(<Harness />)
    fireEvent.click(screen.getByRole('button', { name: 'Edit matcher #2' }))
    const name = screen.getByLabelText('Name')
    fireEvent.change(name, { target: { value: 'resultSet' } })
    fireEvent.keyDown(name, { key: 'Enter' })
    expect(rowNames()[1]).toBe('Matcher 2, resultSet')
    expect(screen.getAllByText('edited').length).toBe(1)
    fireEvent.click(screen.getByRole('button', { name: 'Edit matcher resultSet' }))
    fireEvent.change(screen.getByLabelText('Name'), { target: { value: 'nope' } })
    fireEvent.keyDown(screen.getByLabelText('Name'), { key: 'Escape' })
    expect(rowNames()[1]).toBe('Matcher 2, resultSet')
  })

  it('a deleted stored rule is listed with Undo, which keeps its id', () => {
    render(<Harness />)
    fireEvent.click(screen.getByRole('button', { name: 'Delete matcher #2' }))
    const removed = screen.getByText(/Removed: #2/)
    expect(screen.getByText(/re-adding creates a new matcher id/)).toBeTruthy()
    fireEvent.click(within(removed.closest('li')!).getByRole('button', { name: 'Undo' }))
    expect(rowNames()).toEqual(['Matcher 1, marketSet', 'Matcher 2, #2', 'Matcher 3, fixture'])
  })

  it('adds a rule from the add row', () => {
    render(<Harness />)
    fireEvent.change(screen.getByLabelText('New matcher source'), { target: { value: 'key' } })
    fireEvent.click(screen.getByRole('button', { name: 'Add' }))
    expect(rowNames()[3]).toBe('Matcher 4, #4')
    expect(screen.getAllByText('added').length).toBe(1)
  })

  it('marks a duplicate as never reached', () => {
    render(<Harness />)
    fireEvent.change(screen.getByLabelText('New matcher expression'), { target: { value: '$.m' } })
    fireEvent.keyDown(screen.getByLabelText('New matcher expression'), { key: 'Enter' })
    expect(screen.getByText('never reached: same as #1')).toBeTruthy()
  })

  it('the drag handle is registered again after an inline edit closes', () => {
    render(<Harness />)
    fireEvent.click(screen.getByRole('button', { name: 'Edit matcher #2' }))
    fireEvent.keyDown(screen.getByLabelText('Name'), { key: 'Escape' })
    const handle = screen.getByRole('button', { name: 'Reorder matcher 2, #2' })
    expect(dnd.handles.get('id:2')).toBe(handle)
  })

  it('Edit focuses the first field; Escape returns focus to the row', () => {
    render(<Harness />)
    fireEvent.click(screen.getByRole('button', { name: 'Edit matcher #2' }))
    expect(document.activeElement).toBe(screen.getByLabelText('Name'))
    fireEvent.keyDown(screen.getByLabelText('Name'), { key: 'Escape' })
    expect(document.activeElement).toBe(row('id:2'))
  })

  it('Alt+ArrowDown on the handle moves the row and keeps focus on its handle', () => {
    render(<Harness />)
    const handle = screen.getByRole('button', { name: 'Reorder matcher 1, marketSet' })
    expect(handle.getAttribute('aria-keyshortcuts')).toBe('Alt+ArrowUp Alt+ArrowDown')
    handle.focus()
    fireEvent.keyDown(handle, { key: 'ArrowDown', altKey: true })
    expect(rowNames()[1]).toBe('Matcher 2, marketSet')
    expect(document.activeElement).toBe(screen.getByRole('button', { name: 'Reorder matcher 2, marketSet' }))
  })

  it('a focusKey row is focused once, not again on later draft changes', () => {
    render(<Harness focusKey="id:3" />)
    expect(document.activeElement).toBe(row('id:3'))
    fireEvent.click(screen.getByRole('button', { name: 'Add' }))
    expect(rowNames()).toHaveLength(4)
    expect(document.activeElement).not.toBe(row('id:3'))
  })

  it('delete focuses the next row and announces; Undo focuses the restored row', () => {
    render(<Harness />)
    fireEvent.click(screen.getByRole('button', { name: 'Delete matcher #2' }))
    expect(document.activeElement).toBe(row('id:3'))
    expect(screen.getByText('Matcher #2 removed; Undo is below the list')).toBeTruthy()
    expect(screen.getByText(/Removed: #2/).textContent).not.toContain('#2 #2')
    fireEvent.click(screen.getByRole('button', { name: 'Undo' }))
    expect(document.activeElement).toBe(row('id:2'))
    expect(screen.getByText('Matcher 2, #2 restored')).toBeTruthy()
  })

  it('Add keeps focus in the add row and announces; a half-typed add row survives a delete', () => {
    render(<Harness />)
    fireEvent.change(screen.getByLabelText('New matcher expression'), { target: { value: '$.half' } })
    fireEvent.click(screen.getByRole('button', { name: 'Delete matcher #2' }))
    expect((screen.getByLabelText('New matcher expression') as HTMLInputElement).value).toBe('$.half')
    fireEvent.click(screen.getByRole('button', { name: 'Add' }))
    expect(screen.getByText('Matcher 3, #3 added')).toBeTruthy()
    expect((screen.getByLabelText('New matcher expression') as HTMLInputElement).value).toBe('')
    expect(document.activeElement).toBe(screen.getByLabelText('New matcher name'))
  })

  it('the overflow menu focuses its first enabled item; Escape closes it and refocuses the trigger', () => {
    render(<Harness />)
    const trigger = screen.getByRole('button', { name: 'More actions for matcher marketSet' })
    fireEvent.click(trigger)
    expect(document.activeElement).toBe(screen.getByRole('menuitem', { name: 'Move down' }))
    fireEvent.keyDown(screen.getByRole('menuitem', { name: 'Move down' }), { key: 'Escape' })
    expect(screen.queryByRole('menu')).toBeNull()
    expect(document.activeElement).toBe(trigger)
  })

  it('a pointer press outside the overflow menu closes it', () => {
    render(<Harness />)
    fireEvent.click(screen.getByRole('button', { name: 'More actions for matcher marketSet' }))
    fireEvent.pointerDown(document.body)
    expect(screen.queryByRole('menu')).toBeNull()
  })

  it('a single conflict is singular', () => {
    render(<Harness conflicts={new Map([['id:2', 1]])} />)
    expect(screen.getByText('1 conflict')).toBeTruthy()
  })

  it('read-only hides the add row and disables the handles', () => {
    render(<Harness readOnly />)
    expect(screen.queryByRole('button', { name: 'Add' })).toBeNull()
    expect((screen.getByRole('button', { name: 'Reorder matcher 1, marketSet' }) as HTMLButtonElement).disabled).toBe(true)
  })
})

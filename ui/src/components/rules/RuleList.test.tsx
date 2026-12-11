// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from 'vitest'
import { act, cleanup, fireEvent, render, screen, within } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { useReducer } from 'react'
import { draftReducer, newDraft, type DraftRule } from '../../lib/ruleDraft'
import { entityMatcherKind, type RuleKind } from '../../lib/ruleKinds'
import { RuleForm } from './RuleForm'
import { moveTarget, RuleList } from './RuleList'

const dnd = vi.hoisted(() => ({
  targets: new Map<string, { onDrop: (a: unknown) => void; canDrop: (a: unknown) => boolean }>(),
  handles: new Map<string, HTMLElement>(),
}))
vi.mock('@atlaskit/pragmatic-drag-and-drop/adapter/element-adapter', () => ({
  draggable: (cfg: { element: HTMLElement; dragHandle: HTMLElement }) => {
    dnd.handles.set(cfg.element.dataset.key!, cfg.dragHandle)
    return () => dnd.handles.delete(cfg.element.dataset.key!)
  },
  dropTargetForElements: (cfg: { element: HTMLElement; onDrop: (a: unknown) => void; canDrop: (a: unknown) => boolean }) => {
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

function Harness({ readOnly = false, focusKey = null, conflicts = new Map([['id:3', 2]]), extraIssues = [], colours }: {
  readOnly?: boolean; focusKey?: string | null; conflicts?: Map<string, number>; extraIssues?: ReturnType<RuleKind['validate']>
  colours?: Map<string, string>
}) {
  const [draft, dispatch] = useReducer(draftReducer, newDraft('v1', base))
  return (
    <QueryClientProvider client={new QueryClient()}>
      <RuleList kind={kind} draft={draft} dispatch={dispatch} issues={[...kind.validate(draft.rules), ...extraIssues]} stats={new Map([['id:1', 'marketSet · 412 of 500 messages']])}
        conflicts={conflicts} readOnly={readOnly} focusKey={focusKey} emptyText="No matchers" colours={colours}
        form={{ valuePaths: ['$.coverage.fixtureId'], headerKeys: async () => [], scope: 'feed' }} />
    </QueryClientProvider>
  )
}

const row = (key: string) => screen.getAllByRole('listitem').find(li => li.dataset.key === key)!
const rowNames = () => screen.getAllByRole('listitem').filter(li => li.dataset.key).map(li => li.getAttribute('aria-label'))

afterEach(() => { cleanup(); dnd.targets.clear(); dnd.handles.clear() })

describe('RuleList', () => {
  it('draws a matcher name in its legend colour, only where a colour is given', () => {
    render(<Harness colours={new Map([['id:1', 'rgb(1, 2, 3)']])} />)
    const name = row('id:1').querySelector<HTMLElement>('.rl-name')!
    expect(name.textContent).toBe('marketSet')
    expect(name.style.getPropertyValue('--rl-colour')).toBe('rgb(1, 2, 3)')
    expect(row('id:1').querySelector('.rl-stat')!.textContent).toBe('marketSet · 412 of 500 messages')
    expect(row('id:2').querySelector('.rl-name')).toBeNull()
  })

  it.each([
    [['a', 'b', 'c'], 'a', 'c', 'bottom', 2],
    [['a', 'b', 'c'], 'c', 'a', 'top', 0],
    [['a', 'b', 'c'], 'a', 'b', 'top', null],
    [['a', 'b', 'c'], 'a', 'a', 'top', null],
    [['a', 'b', 'c'], 'a', 'c', null, null],
    [['a', 'b', 'c'], 'a', 'z', 'top', null],
    [['a', 'b', 'c'], 'c', 'b', 'bottom', null],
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
    fireEvent.click(screen.getByRole('button', { name: 'More actions for matcher 1, marketSet' }))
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
    fireEvent.click(screen.getByRole('button', { name: 'Edit matcher 2, #2' }))
    const name = screen.getByLabelText('Name')
    fireEvent.change(name, { target: { value: 'resultSet' } })
    fireEvent.keyDown(name, { key: 'Enter' })
    expect(rowNames()[1]).toBe('Matcher 2, resultSet')
    expect(screen.getAllByText('edited').length).toBe(1)
    fireEvent.click(screen.getByRole('button', { name: 'Edit matcher 2, resultSet' }))
    fireEvent.change(screen.getByLabelText('Name'), { target: { value: 'nope' } })
    fireEvent.keyDown(screen.getByLabelText('Name'), { key: 'Escape' })
    expect(rowNames()[1]).toBe('Matcher 2, resultSet')
  })

  it('a deleted stored rule is listed with Undo, which keeps its id', () => {
    render(<Harness />)
    fireEvent.click(screen.getByRole('button', { name: 'Delete matcher 2, #2' }))
    const removed = screen.getByText(/Removed: #2/)
    expect(screen.getByText(/re-adding creates a new matcher id/)).toBeTruthy()
    fireEvent.click(within(removed.closest('li')!).getByRole('button', { name: 'Undo removal of #2' }))
    expect(rowNames()).toEqual(['Matcher 1, marketSet', 'Matcher 2, #2', 'Matcher 3, fixture'])
  })

  it('adds a rule from the add row', () => {
    render(<Harness />)
    fireEvent.change(screen.getByLabelText('New matcher source'), { target: { value: 'key' } })
    fireEvent.click(screen.getByRole('button', { name: 'Add' }))
    expect(rowNames()[3]).toBe('Matcher 4, #4')
    expect(screen.getAllByText('added').length).toBe(1)
  })

  it.each([['click'], ['keyboard']])('the add row: picking a suggestion (%s) only fills the expression', how => {
    render(<Harness />)
    const box = screen.getByLabelText('New matcher expression')
    fireEvent.change(box, { target: { value: '$.cov' } })
    if (how === 'click') fireEvent.mouseDown(screen.getByRole('option', { name: '$.coverage.fixtureId' }))
    else {
      fireEvent.keyDown(box, { key: 'ArrowDown' })
      fireEvent.keyDown(box, { key: 'Enter' })
    }
    expect(rowNames()).toHaveLength(3)
    expect((screen.getByLabelText('New matcher expression') as HTMLInputElement).value).toBe('$.coverage.fixtureId')
    fireEvent.keyDown(screen.getByLabelText('New matcher expression'), { key: 'Enter' })
    expect(rowNames()).toHaveLength(4)
    expect(screen.getByRole('listitem', { name: 'Matcher 4, #4' })).toBeTruthy()
  })

  it.each([['click'], ['keyboard']])('the inline editor: picking a suggestion (%s) only fills the expression; Enter applies', how => {
    render(<Harness />)
    fireEvent.click(screen.getByRole('button', { name: 'Edit matcher 2, #2' }))
    const expr = screen.getByLabelText('Expression')
    fireEvent.change(expr, { target: { value: '$.cov' } })
    if (how === 'click') fireEvent.mouseDown(screen.getByRole('option', { name: '$.coverage.fixtureId' }))
    else {
      fireEvent.keyDown(expr, { key: 'ArrowDown' })
      fireEvent.keyDown(expr, { key: 'Enter' })
    }
    expect((screen.getByLabelText('Expression') as HTMLInputElement).value).toBe('$.coverage.fixtureId')
    expect(screen.queryByText('edited')).toBeNull()
    fireEvent.keyDown(screen.getByLabelText('Expression'), { key: 'Enter' })
    expect(screen.queryByLabelText('Expression')).toBeNull()
    expect(within(row('id:2')).getByText('$.coverage.fixtureId')).toBeTruthy()
    expect(screen.getAllByText('edited').length).toBe(1)
  })

  it('the add row: Enter on typed text adds the rule', () => {
    render(<Harness />)
    fireEvent.change(screen.getByLabelText('New matcher expression'), { target: { value: '$.typed' } })
    fireEvent.keyDown(screen.getByLabelText('New matcher expression'), { key: 'Enter' })
    expect(rowNames()[3]).toBe('Matcher 4, #4')
    expect(screen.getByText('$.typed')).toBeTruthy()
  })

  it('marks a duplicate as never reached', () => {
    render(<Harness />)
    fireEvent.change(screen.getByLabelText('New matcher expression'), { target: { value: '$.m' } })
    fireEvent.keyDown(screen.getByLabelText('New matcher expression'), { key: 'Enter' })
    expect(screen.getByText('never reached: same as #1')).toBeTruthy()
  })

  it('the drag handle is registered again after an inline edit closes', () => {
    render(<Harness />)
    fireEvent.click(screen.getByRole('button', { name: 'Edit matcher 2, #2' }))
    fireEvent.keyDown(screen.getByLabelText('Name'), { key: 'Escape' })
    const handle = screen.getByRole('button', { name: 'Reorder matcher 2, #2' })
    expect(dnd.handles.get('id:2')).toBe(handle)
  })

  it('Edit focuses the first field; Escape returns focus to the row', () => {
    render(<Harness />)
    fireEvent.click(screen.getByRole('button', { name: 'Edit matcher 2, #2' }))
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
    fireEvent.click(screen.getByRole('button', { name: 'Delete matcher 2, #2' }))
    expect(document.activeElement).toBe(row('id:3'))
    expect(screen.getByText('Matcher #2 removed; Undo is below the list')).toBeTruthy()
    expect(screen.getByText(/Removed: #2/).textContent).not.toContain('#2 #2')
    fireEvent.click(screen.getByRole('button', { name: 'Undo removal of #2' }))
    expect(document.activeElement).toBe(row('id:2'))
    expect(screen.getByText('Matcher 2, #2 restored')).toBeTruthy()
  })

  it('Add keeps focus in the add row and announces; a half-typed add row survives a delete', () => {
    render(<Harness />)
    fireEvent.change(screen.getByLabelText('New matcher expression'), { target: { value: '$.half' } })
    fireEvent.click(screen.getByRole('button', { name: 'Delete matcher 2, #2' }))
    expect((screen.getByLabelText('New matcher expression') as HTMLInputElement).value).toBe('$.half')
    fireEvent.click(screen.getByRole('button', { name: 'Add' }))
    expect(screen.getByText('Matcher 3, #3 added')).toBeTruthy()
    expect((screen.getByLabelText('New matcher expression') as HTMLInputElement).value).toBe('')
    expect(document.activeElement).toBe(screen.getByLabelText('New matcher name'))
  })

  it('the overflow menu focuses its first enabled item; Escape closes it and refocuses the trigger', () => {
    render(<Harness />)
    const trigger = screen.getByRole('button', { name: 'More actions for matcher 1, marketSet' })
    fireEvent.click(trigger)
    expect(document.activeElement).toBe(screen.getByRole('menuitem', { name: 'Move down' }))
    fireEvent.keyDown(screen.getByRole('menuitem', { name: 'Move down' }), { key: 'Escape' })
    expect(screen.queryByRole('menu')).toBeNull()
    expect(document.activeElement).toBe(trigger)
  })

  it('a pointer press outside the overflow menu closes it', () => {
    render(<Harness />)
    fireEvent.click(screen.getByRole('button', { name: 'More actions for matcher 1, marketSet' }))
    fireEvent.pointerDown(document.body)
    expect(screen.queryByRole('menu')).toBeNull()
  })

  it('a single conflict is singular', () => {
    render(<Harness conflicts={new Map([['id:2', 1]])} />)
    expect(screen.getByText('1 conflict')).toBeTruthy()
  })

  it('read-only: Alt+Arrow does nothing and nothing is draggable', () => {
    render(<Harness readOnly />)
    fireEvent.keyDown(row('id:2'), { key: 'ArrowUp', altKey: true })
    expect(rowNames()[1]).toBe('Matcher 2, #2')
    expect(dnd.handles.size).toBe(0)
    expect(dnd.targets.size).toBe(0)
  })

  it.each([['id:1', 'ArrowUp'], ['id:3', 'ArrowDown']])('Alt+%s at the end of the list (%s) is a no-op without an announcement', (key, arrow) => {
    render(<Harness />)
    fireEvent.keyDown(row(key), { key: arrow, altKey: true })
    expect(rowNames()).toEqual(['Matcher 1, marketSet', 'Matcher 2, #2', 'Matcher 3, fixture'])
    expect(document.querySelector('[aria-live]')!.textContent).toBe('')
  })

  it('a drop target only accepts rows of this list', () => {
    render(<Harness />)
    const t = dnd.targets.get('id:1')!
    expect(t.canDrop({ source: { data: { 'joxette:rule-row': true, key: 'id:3' } } })).toBe(true)
    expect(t.canDrop({ source: { data: { 'joxette:rule-row': true, key: 'id:99' } } })).toBe(false)
  })

  it('the inline editor: the first Escape only closes the suggestions, the second cancels', () => {
    render(<Harness />)
    fireEvent.click(screen.getByRole('button', { name: 'Edit matcher 2, #2' }))
    const expr = screen.getByLabelText('Expression')
    fireEvent.change(expr, { target: { value: '$.cov' } })
    expect(screen.getByRole('option', { name: '$.coverage.fixtureId' })).toBeTruthy()
    fireEvent.keyDown(expr, { key: 'Escape' })
    expect(screen.queryByRole('listbox')).toBeNull()
    expect(screen.getByLabelText('Expression')).toBeTruthy()
    fireEvent.keyDown(screen.getByLabelText('Expression'), { key: 'Escape' })
    expect(screen.queryByLabelText('Expression')).toBeNull()
  })

  it('issues show in edit mode too, mark their field invalid and describe the row', () => {
    render(<Harness extraIssues={[{ key: 'id:2', field: 'name', message: 'bad name', severity: 'error' }]} />)
    const desc = row('id:2').getAttribute('aria-describedby')!.split(' ').map(i => document.getElementById(i)!.textContent)
    expect(desc).toEqual(['#2 · not in the preview yet', 'bad name'])
    fireEvent.click(screen.getByRole('button', { name: 'Edit matcher 2, #2' }))
    expect(screen.getByText('bad name')).toBeTruthy()
    expect(screen.getByLabelText('Name').getAttribute('aria-invalid')).toBe('true')
    expect(screen.getByLabelText('Expression').getAttribute('aria-invalid')).toBeNull()
  })

  it("each field in the inline editor is described by its own issue lines", () => {
    render(<Harness extraIssues={[
      { key: 'id:2', field: 'name', message: 'bad name', severity: 'error' },
      { key: 'id:2', field: 'expression', message: 'odd path', severity: 'warning' },
    ]} />)
    fireEvent.click(screen.getByRole('button', { name: 'Edit matcher 2, #2' }))
    const describedBy = (label: string) => (screen.getByLabelText(label).getAttribute('aria-describedby') ?? '')
      .split(' ').filter(Boolean).map(i => document.getElementById(i)?.textContent)
    expect(describedBy('Name')).toEqual(['bad name'])
    expect(describedBy('Expression')).toEqual(['odd path'])
    expect(describedBy('Source')).toEqual([])
  })

  it('while one row is being edited, the other rows\' Edit waits', () => {
    render(<Harness />)
    fireEvent.click(screen.getByRole('button', { name: 'Edit matcher 2, #2' }))
    expect((screen.getByRole('button', { name: 'Edit matcher 1, marketSet' }) as HTMLButtonElement).disabled).toBe(true)
    fireEvent.keyDown(screen.getByLabelText('Name'), { key: 'Escape' })
    expect((screen.getByRole('button', { name: 'Edit matcher 1, marketSet' }) as HTMLButtonElement).disabled).toBe(false)
  })

  it('turning read-only closes an open edit', () => {
    const { rerender } = render(<Harness />)
    fireEvent.click(screen.getByRole('button', { name: 'Edit matcher 2, #2' }))
    rerender(<Harness readOnly />)
    expect(screen.queryByLabelText('Name')).toBeNull()
    rerender(<Harness />)
    expect(screen.queryByLabelText('Name')).toBeNull()
  })

  it('overflow menu: Escape on the trigger closes it; ↑ with nothing focused goes to the last item', () => {
    render(<Harness />)
    const trigger = screen.getByRole('button', { name: 'More actions for matcher 2, #2' })
    fireEvent.click(trigger)
    trigger.focus()
    fireEvent.keyDown(trigger, { key: 'Escape' })
    expect(screen.queryByRole('menu')).toBeNull()
    fireEvent.click(trigger)
    trigger.focus()
    fireEvent.keyDown(screen.getByRole('menu'), { key: 'ArrowUp' })
    expect(document.activeElement).toBe(screen.getByRole('menuitem', { name: 'Move down' }))
  })

  it('a single rule has no overflow menu to open', () => {
    render(<Harness />)
    fireEvent.click(screen.getByRole('button', { name: 'Delete matcher 2, #2' }))
    fireEvent.click(screen.getByRole('button', { name: 'Delete matcher 2, fixture' }))
    expect((screen.getByRole('button', { name: 'More actions for matcher 1, marketSet' }) as HTMLButtonElement).disabled).toBe(true)
  })

  it('removed rows have unique Undo names', () => {
    render(<Harness />)
    fireEvent.click(screen.getByRole('button', { name: 'Delete matcher 1, marketSet' }))
    fireEvent.click(screen.getByRole('button', { name: 'Delete matcher 1, #1' }))
    expect(screen.getByRole('button', { name: 'Undo removal of #1 marketSet' })).toBeTruthy()
    expect(screen.getByRole('button', { name: 'Undo removal of #2' })).toBeTruthy()
  })

  it('an indexed field submits the type its select shows', () => {
    const fieldsKind: RuleKind = { ...kind, id: 'fields', noun: 'field', nounPlural: 'fields' }
    const onSubmit = vi.fn()
    render(<QueryClientProvider client={new QueryClient()}>
      <RuleForm kind={fieldsKind} initial={{ name: 'status', source: 'value', expression: '$.s' }} submitLabel="Add"
        options={{ valuePaths: [], headerKeys: async () => [], scope: 'feed' }} idPrefix="new" onSubmit={onSubmit} />
    </QueryClientProvider>)
    expect((screen.getByLabelText('New field type') as HTMLSelectElement).value).toBe('string')
    fireEvent.click(screen.getByRole('button', { name: 'Add' }))
    expect(onSubmit).toHaveBeenCalledWith(expect.objectContaining({ type: 'string' }))
  })

  it('read-only hides the add row and disables the handles', () => {
    render(<Harness readOnly />)
    expect(screen.queryByRole('button', { name: 'Add' })).toBeNull()
    expect((screen.getByRole('button', { name: 'Reorder matcher 1, marketSet' }) as HTMLButtonElement).disabled).toBe(true)
  })
})

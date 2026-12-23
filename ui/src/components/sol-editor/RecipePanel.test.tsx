// @vitest-environment jsdom
import { act, cleanup, fireEvent, render, screen } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { cassettesApi, type SolGroupsBody, type SolGroupsResult, type SolHints, type SolRecipe } from '../../api/client'
import { DURATION_HINT } from './solParams'
import { RecipePanel, type RecipePanelProps } from './RecipePanel'
import { patternsOf, type ElementRef, type SolEdit } from './solEdits'
import type { RecipeClick } from './menuShared'
import { builtInRecipes, groupsResult, savedRecipe } from './testFixtures'
import { PREVIEW_DEBOUNCE_MS } from './useStreamPreview'

const hints: SolHints = {
  sampledPerEvent: 200, eventsCut: false, events: [
    { name: 'a', sampled: 200, fields: [
      { name: 'plan', kind: 'text', indexed: false, present: 1, distinct: 2, values: [{ value: 'pro', count: 3 }] },
      { name: 'amount', kind: 'number', indexed: false, present: 0.5, distinct: 2, values: [{ value: 12, count: 1 }] },
      { name: 'content-type', kind: 'text', indexed: false, present: 1, distinct: 1, values: [] },
    ] },
    { name: 'b', sampled: 200, fields: [
      { name: 'colour', kind: 'text', indexed: false, present: 1, distinct: 1, values: [{ value: 'red', count: 1 }] },
    ] },
  ],
}

const QUERY = 'match A(a) >> * >> B(b) >> C(c)'
function ref(query: string, text: string): ElementRef {
  const pe = patternsOf(query).flat().find((e) => e.text === text)!
  return { kind: 'tag', label: null, sourceStart: pe.start, sourceEnd: pe.end }
}
const builtIn = (id: string) => builtInRecipes().find((r) => r.id === `builtin-${id}`)!

let bodies: SolGroupsBody[]
let answer: { resolve: (r: SolGroupsResult) => void; reject: (e: unknown) => void }
beforeEach(() => {
  vi.useFakeTimers()
  bodies = []
  vi.spyOn(cassettesApi, 'solGroups').mockImplementation((_t, body) =>
    new Promise<SolGroupsResult>((resolve, reject) => { bodies.push(body); answer = { resolve, reject } }))
})
afterEach(() => { cleanup(); vi.useRealTimers(); vi.restoreAllMocks() })

const advance = () => act(async () => { await vi.advanceTimersByTimeAsync(PREVIEW_DEBOUNCE_MS) })

function open(recipe: SolRecipe, step = 'A(a)', over: Partial<RecipePanelProps> = {}, query = QUERY) {
  const onAdd = vi.fn<(edit: SolEdit) => void>()
  const onCancel = vi.fn()
  const click: RecipeClick = { place: 'tag', target: ref(query, step), event: null }
  const props: RecipePanelProps = {
    recipe, click, query, hints, scan: { entityType: 'order', speed: 1 }, onAdd, onCancel, ...over,
  }
  const view = render(<RecipePanel {...props} />)
  return { onAdd, onCancel, props, ...view }
}

const input = (label: string) => screen.getByLabelText(label) as HTMLInputElement
const type = (label: string, value: string) => fireEvent.change(input(label), { target: { value } })
const add = () => screen.getByRole('button', { name: 'Add' }) as HTMLButtonElement
const line = () => screen.queryByTestId('recipe-line')?.textContent ?? null
const suggestions = (label: string) => [...(input(label).list?.options ?? [])].map((o) => o.value)
const applied = (query: string, edit: SolEdit) => [...edit.changes].sort((a, b) => b.from - a.from)
  .reduce((t, c) => t.slice(0, c.from) + c.insert + t.slice(c.to), query)

describe('RecipePanel', () => {
  it('has one labelled control per blank in template order, the first one focused', () => {
    open(builtIn('keep-where'))
    const dialog = screen.getByRole('dialog', { name: 'Keep only entities where' })
    expect([...dialog.querySelectorAll('label')].map((l) => l.firstChild!.textContent)).toEqual(['field', 'is', 'value'])
    expect(document.activeElement).toBe(input('field'))
    expect(input('is').value).toBe('=')
    expect([...(screen.getByLabelText('is') as HTMLSelectElement).options].map((o) => o.value))
      .toEqual(['=', '!=', '>', '>=', '<', '<='])
  })

  it('offers the steps before the clicked one, starting at the first, and > before a duration', () => {
    open(builtIn('duration'), 'C(c)')
    const from = screen.getByLabelText('from') as HTMLSelectElement
    expect([...from.options].map((o) => o.text)).toEqual(['A', 'B'])
    expect(from.selectedIndex).toBe(0)
    expect(input('is').value).toBe('>')
    type('limit', '5 s')
    expect(line()).toBe('filter duration(A, C) > 5s')
    fireEvent.change(from, { target: { value: from.options[1].value } })
    expect(line()).toBe('filter duration(B, C) > 5s')
  })

  it('suggests the step\'s writable fields, and the values of the field typed', () => {
    open(builtIn('keep-where'))
    expect(suggestions('field')).toEqual(['plan', 'amount'])
    expect(suggestions('value')).toEqual([])
    type('field', 'plan')
    expect(suggestions('value')).toEqual(['pro'])
    type('field', 'amount')
    expect(suggestions('value')).toEqual(['12'])
  })

  it.each([
    ['plan', '12', "filter A[0].plan = '12'"],
    ['amount', '12', 'filter A[0].amount = 12'],
    ['address.city', "St. John's in", "filter A[0].address.city = 'St. John''s in'"],
    ['items[0].sku', 'filter', "filter A[0].items[0].sku = 'filter'"],
  ])('shows the line for %s = %s and adds it', (field, value, expected) => {
    const { onAdd } = open(builtIn('keep-where'))
    type('field', field)
    type('value', value)
    expect(line()).toBe(expected)
    fireEvent.click(add())
    expect(applied(QUERY, onAdd.mock.calls[0][0])).toBe(`${QUERY}\n${expected}`)
  })

  it('asks whether a number is one when the field\'s type isn\'t known, starting with a number', () => {
    const { onAdd } = open(builtIn('keep-where'))
    type('field', 'address.number')
    type('value', '12')
    expect((screen.getByRole('radio', { name: 'Number' }) as HTMLInputElement).checked).toBe(true)
    expect(line()).toBe('filter A[0].address.number = 12')
    fireEvent.click(screen.getByRole('radio', { name: 'Text' }))
    expect(line()).toBe("filter A[0].address.number = '12'")
    type('value', '13')
    expect(line()).toBe("filter A[0].address.number = '13'")
    fireEvent.keyDown(screen.getByRole('radio', { name: 'Text' }), { key: 'Enter' })
    expect(applied(QUERY, onAdd.mock.calls[0][0])).toBe(`${QUERY}\nfilter A[0].address.number = '13'`)
  })

  it.each([
    ['plan', '12', "filter A[0].plan = '12'"],
    ['amount', '12', 'filter A[0].amount = 12'],
    ['address.number', '12a', "filter A[0].address.number = '12a'"],
    ['address.number', '007', "filter A[0].address.number = '007'"],
  ])('has no Number or Text choice for %s = %s', (field, value, expected) => {
    open(builtIn('keep-where'))
    type('field', field)
    type('value', value)
    expect(screen.queryByRole('radio')).toBeNull()
    expect(line()).toBe(expected)
  })

  it.each([
    ['keep-where', 'A(a)', {}, 'Use a field name such as address.city'],
    ['keep-where', 'A(a)', { field: 'content-type', value: 'x' }, 'Use a field name such as address.city'],
    ['keep-where', 'A(a)', { field: 'a b', value: 'x' }, 'Use a field name such as address.city'],
    ['keep-where', 'A(a)', { field: '$x', value: 'x' }, 'Use a field name such as address.city'],
    ['keep-where', 'A(a)', { field: 'a.', value: 'x' }, 'Use a field name such as address.city'],
    ['keep-where', 'A(a)', { field: 'plan' }, 'Fill in value'],
    ['duration', 'C(c)', {}, DURATION_HINT],
    ['duration', 'C(c)', { limit: '-5s' }, DURATION_HINT],
    ['duration', 'C(c)', { limit: '5' }, DURATION_HINT],
  ])('%s at %s with %j: Add is off, %s', async (id, step, typed, reason) => {
    const { onAdd } = open(builtIn(id), step)
    for (const [label, value] of Object.entries(typed)) type(label, value as string)
    expect(add().disabled).toBe(true)
    expect(screen.getByTestId('recipe-problem').textContent).toBe(reason)
    fireEvent.keyDown(screen.getByRole('dialog').querySelector('input')!, { key: 'Enter' })
    expect(onAdd).not.toHaveBeenCalled()
    await advance()
    expect(bodies).toHaveLength(0)
  })

  it.each([
    ['number', 'x', 'Use a number'],
    ['number', '99999999999999999999', `Use a number up to ${Number.MAX_SAFE_INTEGER}`],
  ])('checks a %s blank: %s', (kind, typed, reason) => {
    open({ ...savedRecipe('r', 'R', 'filter length(SEQ) > {{n:number}}'), placeholders: [{ name: 'n', type: kind as 'number' }] })
    type('n', typed)
    expect(screen.getByTestId('recipe-problem').textContent).toBe(reason)
  })

  it.each([
    ['.5', '0.5'], ['+3', '3'], ['1e3', '1000'],
  ])('writes the number %s as SOL reads it: %s', (typed, written) => {
    open(savedRecipe('r', 'R', 'filter length(SEQ) > {{n:number}}'))
    type('n', typed)
    expect(line()).toBe(`filter length(SEQ) > ${written}`)
  })

  it('writes a string blank as a text', () => {
    open(savedRecipe('r', 'R', 'filter {{s:string}} in SEQ.name'))
    type('s', "it's")
    expect(line()).toBe("filter 'it''s' in SEQ.name")
  })

  it('takes the field of a saved recipe from the step and the path its template writes', () => {
    open(savedRecipe('r', 'R', 'filter {{from:tag}}[0].amount > {{v:value}}'), 'B(b)')
    expect(suggestions('v')).toEqual(['12'])
    type('v', '3')
    expect(line()).toBe('filter A[0].amount > 3')
  })

  it('refuses a step whose name another has, and asks for no count', async () => {
    const query = 'match A(a) >> * >> A(b) >> C(c)'
    open(builtIn('duration'), 'C(c)', {}, query)
    type('limit', '5s')
    expect(add().disabled).toBe(true)
    expect(screen.getByTestId('recipe-problem').textContent).toBe('Another step is also named A; rename one first')
    await advance()
    expect(bodies).toHaveLength(0)
  })

  it('adds on Enter, and cancels on Escape and Cancel without adding', () => {
    const { onAdd, onCancel } = open(builtIn('keep-where'))
    fireEvent.click(screen.getByRole('button', { name: 'Cancel' }))
    fireEvent.keyDown(input('field'), { key: 'Escape' })
    expect(onCancel).toHaveBeenCalledTimes(2)
    expect(onAdd).not.toHaveBeenCalled()
    type('field', 'plan')
    type('value', 'pro')
    fireEvent.keyDown(input('value'), { key: 'Enter' })
    expect(onAdd).toHaveBeenCalledTimes(1)
  })

  it.each([
    [{ remaining: 53, scanned: 100, hasMore: true }, '53 of the first 100 entities stay'],
    [{ remaining: 53, scanned: 80, hasMore: false }, '53 of 80 entities stay'],
    [{ remaining: 0, scanned: 100, hasMore: true }, '0 of the first 100 entities stay'],
    [{ remaining: 0, scanned: 0, hasMore: false }, ''],
    ['failed', "Couldn't count the entities"],
  ])('counts %j: %s', async (counted, expected) => {
    const { onAdd } = open(builtIn('keep-where'))
    type('field', 'plan')
    type('value', 'pro')
    const effect = () => screen.getByTestId('recipe-effect').textContent
    expect(effect()).toBe('Counting…')
    expect(add().disabled).toBe(false)
    await advance()
    expect(bodies[0].query).toBe(`${QUERY}\nfilter A[0].plan = 'pro'`)
    await act(async () => {
      if (counted === 'failed') answer.reject(new Error('down'))
      else answer.resolve(groupsResult(counted as Partial<SolGroupsResult>))
    })
    expect(effect()).toBe(expected)
    fireEvent.click(add())
    expect(onAdd).toHaveBeenCalledTimes(1)
  })

  it('while the preview is behind the text it adds and counts nothing', async () => {
    const { onAdd, onCancel } = open(builtIn('keep-where'), 'A(a)', { stale: true })
    type('field', 'plan')
    type('value', 'pro')
    expect(add().disabled).toBe(true)
    expect(screen.getByTestId('recipe-problem').textContent).toContain('wait for it to refresh')
    await advance()
    expect(bodies).toHaveLength(0)
    expect(onAdd).not.toHaveBeenCalled()
    expect(onCancel).not.toHaveBeenCalled()
  })

  it.each([
    ['keep-where', `${QUERY}\ncombine n = 1`, 'A later combine removes this step'],
    ['keep-where', `match split ${QUERY.slice('match '.length)}`, 'match split leaves no steps to use'],
    ['keep-where', `${QUERY}\nmatch D(d)`, 'A later match removes this step'],
    ['duration', `${QUERY}\ncombine n = 1`, 'A later combine removes this step'],
    ['duration', `${QUERY}\nmatch split D()`, 'A later match split removes this step'],
    ['duration', `${QUERY}\nmatch D(d)`, 'A later match removes this step'],
  ])('%s: adds and counts nothing once an edit loses the step: %j', async (id, edited, reason) => {
    const { props, onAdd, rerender } = open(builtIn(id), 'B(b)')
    if (id === 'duration') type('limit', '5s')
    else {
      type('field', 'plan')
      type('value', 'pro')
    }
    expect(add().disabled).toBe(false)
    rerender(<RecipePanel {...props} query={edited} click={{ ...props.click, target: ref(edited, 'B(b)') }} />)
    expect(add().disabled).toBe(true)
    expect(screen.getByTestId('recipe-problem').textContent).toBe(reason)
    expect(line()).toBeNull()
    await advance()
    expect(bodies).toHaveLength(0)
    fireEvent.keyDown(screen.getByRole('dialog').querySelector('input')!, { key: 'Enter' })
    expect(onAdd).not.toHaveBeenCalled()
  })

  it.each([
    ['field', { field: 'content-type', value: 'x' }],
    ['value', { field: 'plan' }],
  ])('marks %s as the input that is wrong, and announces why politely', (label, typed) => {
    open(builtIn('keep-where'))
    for (const [name, value] of Object.entries(typed)) type(name, value as string)
    const message = screen.getByTestId('recipe-problem')
    expect(message.getAttribute('aria-live')).toBe('polite')
    for (const name of ['field', 'value']) {
      expect(input(name).getAttribute('aria-invalid')).toBe(name === label ? 'true' : null)
      expect(input(name).getAttribute('aria-describedby')).toBe(name === label ? message.id : null)
    }
  })

  it('says what is missing in a neutral colour until something is typed', () => {
    open(builtIn('keep-where'))
    const message = () => screen.getByTestId('recipe-problem')
    expect(message().style.color).toBe('var(--ink-secondary)')
    expect(input('field').getAttribute('aria-invalid')).toBeNull()
    type('field', 'a b')
    expect(message().style.color).toBe('var(--signal-error-ink)')
  })

  it('follows a chosen step when the text above it changes, and closes when it is gone', () => {
    const { props, onCancel, rerender } = open(builtIn('duration'), 'C(c)')
    const from = () => screen.getByLabelText('from') as HTMLSelectElement
    fireEvent.change(from(), { target: { value: from().options[1].value } })
    type('limit', '5s')
    const at = (query: string): RecipePanelProps =>
      ({ ...props, query, click: { ...props.click, target: ref(query, 'C(c)') } })
    rerender(<RecipePanel {...at(`// note\n${QUERY}`)} />)
    expect(line()).toBe('filter duration(B, C) > 5s')
    expect(input('limit').value).toBe('5s')
    expect(onCancel).not.toHaveBeenCalled()
    rerender(<RecipePanel {...at('match A(a) >> * >> C(c)')} />)
    expect(onCancel).toHaveBeenCalled()
  })
})

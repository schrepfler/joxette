// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { act, cleanup, fireEvent, render, screen } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { solRecipesApi } from '../../api/client'
import { ApiProblem } from '../../api/problem'
import { draftOf } from './recipeDraft'
import { appendLine } from './solEdits'
import { SaveRecipeDialog } from './SaveRecipeDialog'
import { savedRecipe } from './testFixtures'

const QUERY = 'match a'
const draft = () => draftOf(QUERY, { changes: [appendLine(QUERY, "filter a[0].plan = 'pro'")] },
  { place: 'tag', target: { kind: 'tag', label: 'a', sourceStart: 6, sourceEnd: 7 }, event: null })!

let onClose: ReturnType<typeof vi.fn<() => void>>
beforeEach(() => {
  onClose = vi.fn<() => void>()
  vi.spyOn(solRecipesApi, 'create').mockImplementation(async (body) => savedRecipe(body.id, body.name, body.template))
})
afterEach(() => {
  cleanup()
  vi.restoreAllMocks()
})

function open(taken: string[] = []) {
  const qc = new QueryClient()
  const invalidate = vi.spyOn(qc, 'invalidateQueries')
  render(
    <QueryClientProvider client={qc}>
      <SaveRecipeDialog draft={draft()} taken={new Set(taken)} onClose={onClose} />
    </QueryClientProvider>)
  return invalidate
}
const name = () => screen.getByLabelText('Name') as HTMLInputElement
const save = () => screen.getByRole('button', { name: 'Save' }) as HTMLButtonElement
const template = () => screen.getByTestId('recipe-template').textContent
const submit = () => act(async () => { fireEvent.click(save()) })

describe('SaveRecipeDialog', () => {
  it('asks for a name, shows the template and says who sees it', () => {
    open()
    expect(screen.getByRole('dialog', { name: 'Save as recipe' })).toBeTruthy()
    expect(document.activeElement).toBe(name())
    expect(name().required).toBe(true)
    expect(screen.getByText('Saved recipes are shared by everyone who uses this installation')).toBeTruthy()
    expect(template()).toBe("filter {{target:tag}}[0].plan = 'pro'")
  })

  it.each(['', '   '])('cannot save the name %j', (typed) => {
    open()
    fireEvent.change(name(), { target: { value: typed } })
    expect(save().disabled).toBe(true)
  })

  it('posts the chosen blanks under an id from the name, reloads the list and closes', async () => {
    const invalidate = open(['keep-pro'])
    fireEvent.change(name(), { target: { value: ' Keep pro ' } })
    fireEvent.click(screen.getByRole('checkbox', { name: "value 'pro'" }))
    expect(template()).toBe('filter {{target:tag}}[0].plan = {{value:value}}')
    await submit()
    expect(solRecipesApi.create).toHaveBeenCalledWith({
      id: 'keep-pro-2', name: 'Keep pro', template: 'filter {{target:tag}}[0].plan = {{value:value}}', appliesTo: ['tag'],
    })
    expect(invalidate).toHaveBeenCalledWith({ queryKey: ['sol-recipes'] })
    expect(onClose).toHaveBeenCalled()
  })

  it.each([
    [401, { detail: 'Missing or invalid API key' }, 'Missing or invalid API key'],
    [409, { detail: 'Recipe already exists: keep' }, 'Recipe already exists: keep'],
    [400, { detail: 'Validation failed', errors: [{ field: 'template', message: 'must not be blank' }] }, 'must not be blank'],
  ])('shows the server\'s text of a %i and keeps what was typed', async (status, body, shown) => {
    vi.mocked(solRecipesApi.create).mockRejectedValue(new ApiProblem(status, body))
    open()
    fireEvent.change(name(), { target: { value: 'Keep' } })
    fireEvent.click(screen.getByRole('checkbox', { name: 'field plan' }))
    await submit()
    expect((await screen.findByRole('alert')).textContent).toBe(shown)
    expect(name().value).toBe('Keep')
    expect((screen.getByRole('checkbox', { name: 'field plan' }) as HTMLInputElement).checked).toBe(true)
    expect(onClose).not.toHaveBeenCalled()
    expect(save().disabled).toBe(false)
  })
})

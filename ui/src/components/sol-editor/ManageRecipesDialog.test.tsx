// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { act, cleanup, fireEvent, render, screen, within } from '@testing-library/react'
import { QueryClient, QueryClientProvider, useQuery } from '@tanstack/react-query'
import { solRecipesApi, type SolRecipe } from '../../api/client'
import { ApiProblem } from '../../api/problem'
import { ManageRecipesDialog } from './ManageRecipesDialog'
import { builtInRecipes, savedRecipe } from './testFixtures'

const BETA = savedRecipe('beta', 'Beta', 'replace {{target:tag}} with null', ['tag', 'row'])
const ALPHA = savedRecipe('alpha', 'Alpha', 'filter MATCHED', ['gap'])

let stored: SolRecipe[]
let onClose: ReturnType<typeof vi.fn<() => void>>
beforeEach(() => {
  stored = [...builtInRecipes(), BETA, ALPHA]
  onClose = vi.fn<() => void>()
  vi.spyOn(solRecipesApi, 'list').mockImplementation(async () => stored)
  vi.spyOn(solRecipesApi, 'update').mockImplementation(async (id, body) => {
    const next = { ...stored.find((r) => r.id === id)!, ...body }
    stored = stored.map((r) => r.id === id ? next : r)
    return next
  })
  vi.spyOn(solRecipesApi, 'remove').mockImplementation(async (id) => { stored = stored.filter((r) => r.id !== id) })
})
afterEach(() => {
  cleanup()
  vi.restoreAllMocks()
})

function Harness() {
  const { data } = useQuery({ queryKey: ['sol-recipes'], queryFn: solRecipesApi.list })
  return data ? <ManageRecipesDialog recipes={data} onClose={onClose} /> : null
}
async function open() {
  render(<QueryClientProvider client={new QueryClient()}><Harness /></QueryClientProvider>)
  await screen.findByRole('dialog', { name: 'Manage recipes' })
}
const rows = () => screen.queryAllByRole('listitem')
const names = () => rows().map((r) => r.querySelector('[data-name]')?.textContent)
const row = (i: number) => within(rows()[i])
const click = (el: HTMLElement) => act(async () => { fireEvent.click(el) })

describe('ManageRecipesDialog', () => {
  it('lists the saved recipes by name, and says who sees them', async () => {
    await open()
    expect(names()).toEqual(['Alpha', 'Beta'])
    expect(screen.getByText('Saved recipes are shared by everyone who uses this installation')).toBeTruthy()
  })

  it('renames, sending the template and where it applies unchanged', async () => {
    await open()
    await click(row(1).getByRole('button', { name: 'Rename Beta' }))
    const input = row(1).getByLabelText('New name') as HTMLInputElement
    expect(document.activeElement).toBe(input)
    expect(input.value).toBe('Beta')
    fireEvent.change(input, { target: { value: ' Gamma ' } })
    await click(row(1).getByRole('button', { name: 'Save' }))
    expect(solRecipesApi.update).toHaveBeenCalledWith('beta',
      { name: 'Gamma', template: BETA.template, appliesTo: ['tag', 'row'] })
    await vi.waitFor(() => expect(names()).toEqual(['Alpha', 'Gamma']))
    expect(document.activeElement).toBe(row(1).getByRole('button', { name: 'Rename Gamma' }))
  })

  it('asks before deleting, and deletes on the second click', async () => {
    await open()
    await click(row(0).getByRole('button', { name: 'Delete Alpha' }))
    expect(row(0).getByText('Delete "Alpha"? This can\'t be undone.')).toBeTruthy()
    // the question alone: the name is in it
    expect(row(0).queryByText('Alpha')).toBeNull()
    expect(solRecipesApi.remove).not.toHaveBeenCalled()
    await click(row(0).getByRole('button', { name: 'Delete' }))
    expect(solRecipesApi.remove).toHaveBeenCalledWith('alpha')
    await vi.waitFor(() => expect(names()).toEqual(['Beta']))
    // the row and its button are gone: focus stays in the dialog
    expect(document.activeElement).toBe(screen.getByRole('button', { name: 'Close' }))
  })

  it.each([
    ['Rename Alpha', 'Cancel'], ['Delete Alpha', 'Cancel'], ['Rename Alpha', 'Escape'], ['Delete Alpha', 'Escape'],
  ])('leaves it alone on %s then %s, and stays open', async (start, leave) => {
    await open()
    await click(row(0).getByRole('button', { name: start }))
    if (leave === 'Cancel') await click(row(0).getByRole('button', { name: 'Cancel' }))
    else await act(async () => { fireEvent.keyDown(document.activeElement!, { key: 'Escape' }) })
    expect(onClose).not.toHaveBeenCalled()
    expect(names()).toEqual(['Alpha', 'Beta'])
    expect(document.activeElement).toBe(row(0).getByRole('button', { name: start }))
    expect(solRecipesApi.update).not.toHaveBeenCalled()
    expect(solRecipesApi.remove).not.toHaveBeenCalled()
  })

  it.each([
    ['Rename Alpha', 'Save', 'update'], ['Delete Alpha', 'Delete', 'remove'],
  ] as const)('shows the error of %s beside the row', async (start, confirm, method) => {
    vi.mocked(solRecipesApi[method]).mockRejectedValue(new ApiProblem(401, { detail: 'Missing or invalid API key' }))
    await open()
    await click(row(0).getByRole('button', { name: start }))
    await click(row(0).getByRole('button', { name: confirm }))
    expect((await row(0).findByRole('alert')).textContent).toBe('Missing or invalid API key')
    expect(row(1).queryByRole('alert')).toBeNull()
    expect(rows()).toHaveLength(2)
    expect((row(0).getByRole('button', { name: confirm }) as HTMLButtonElement).disabled).toBe(false)
  })

  it.each([
    ['Rename Alpha', 'Save', 'update'], ['Delete Alpha', 'Delete', 'remove'],
  ] as const)('drops a recipe another person deleted (%s)', async (start, confirm, method) => {
    vi.mocked(solRecipesApi[method]).mockImplementation(async () => {
      stored = stored.filter((r) => r.id !== 'alpha')
      throw new ApiProblem(404, { detail: 'Recipe not found: alpha' })
    })
    await open()
    await click(row(0).getByRole('button', { name: start }))
    await click(row(0).getByRole('button', { name: confirm }))
    await vi.waitFor(() => expect(names()).toEqual(['Beta']))
    expect(screen.queryByRole('alert')).toBeNull()
    expect(document.activeElement).toBe(screen.getByRole('button', { name: 'Close' }))
  })

  it.each([
    ['Rename Alpha', 'Save', 'update'], ['Delete Alpha', 'Delete', 'remove'],
  ] as const)('keeps the row of %s as it is while the request runs, and shows its late error', async (begin, confirm, method) => {
    let reject!: (e: Error) => void
    vi.mocked(solRecipesApi[method]).mockImplementation(() => new Promise<never>((_, r) => { reject = r }))
    await open()
    await click(row(0).getByRole('button', { name: begin }))
    await click(row(0).getByRole('button', { name: confirm }))
    const cancel = () => row(0).getByRole('button', { name: 'Cancel' }) as HTMLButtonElement
    await vi.waitFor(() => expect(cancel().disabled).toBe(true))
    await click(cancel())
    await act(async () => { fireEvent.keyDown(cancel(), { key: 'Escape' }) })
    for (const other of ['Rename Beta', 'Delete Beta']) {
      expect((row(1).getByRole('button', { name: other }) as HTMLButtonElement).disabled).toBe(true)
      await click(row(1).getByRole('button', { name: other }))
    }
    expect(cancel()).toBeTruthy()
    expect(onClose).not.toHaveBeenCalled()
    await act(async () => { reject(new ApiProblem(401, { detail: 'Missing or invalid API key' })) })
    expect((await row(0).findByRole('alert')).textContent).toBe('Missing or invalid API key')
  })

  it('ties the delete question to the buttons that answer it', async () => {
    await open()
    await click(row(0).getByRole('button', { name: 'Delete Alpha' }))
    const question = row(0).getByText('Delete "Alpha"? This can\'t be undone.')
    for (const name of ['Cancel', 'Delete']) {
      expect(row(0).getByRole('button', { name }).getAttribute('aria-describedby')).toBe(question.id)
    }
    expect(question.id).not.toBe('')
  })

  it('says when there is none, and closes', async () => {
    stored = builtInRecipes()
    await open()
    expect(screen.getByText('No saved recipes')).toBeTruthy()
    await click(screen.getByRole('button', { name: 'Close' }))
    expect(onClose).toHaveBeenCalled()
  })
})

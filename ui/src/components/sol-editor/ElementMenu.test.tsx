// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from 'vitest'
import { act, cleanup, fireEvent, render, screen } from '@testing-library/react'
import { ElementMenu } from './ElementMenu'
import type { MenuItem } from './elementMenus'

afterEach(cleanup)

const items: MenuItem[] = [
  { id: 'open-entity', label: 'Open entity', group: 'view', action: { type: 'open-entity', entityId: 'e-1' } },
  { id: 'rename', label: 'Rename tag', group: 'sol', disabledReason: 'Name the element first', action: { type: 'edit', edit: { changes: [] } } },
]

describe('ElementMenu', () => {
  it('keeps a disabled item focusable, says why, and does nothing on select', async () => {
    const onPick = vi.fn()
    const onClose = vi.fn()
    render(<ElementMenu items={items} anchor={new DOMRect(0, 0, 1, 1)} onPick={onPick} onClose={onClose} />)
    await act(async () => {})
    const item = screen.getByRole('menuitem', { name: /Rename tag/ })
    expect(item.getAttribute('aria-disabled')).toBe('true')
    expect(item.hasAttribute('data-disabled')).toBe(false)
    const describedBy = item.getAttribute('aria-describedby')
    expect(describedBy).toBeTruthy()
    expect(document.getElementById(describedBy!)?.textContent).toBe('Name the element first')
    item.focus()
    expect(document.activeElement).toBe(item)
    fireEvent.click(item)
    expect(onPick).not.toHaveBeenCalled()
    expect(onClose).not.toHaveBeenCalled()
  })

  it('shows a reason that is the label once', async () => {
    render(<ElementMenu items={[{ id: 'recipes-failed', label: "Recipes couldn't be loaded", group: 'recipe',
      disabledReason: "Recipes couldn't be loaded", action: { type: 'manage-recipes' } }]}
      anchor={new DOMRect(0, 0, 1, 1)} onPick={vi.fn()} onClose={vi.fn()} />)
    await act(async () => {})
    const item = screen.getByRole('menuitem')
    expect(item.textContent).toBe("Recipes couldn't be loaded")
    expect(item.getAttribute('aria-disabled')).toBe('true')
    expect(item.hasAttribute('aria-describedby')).toBe(false)
  })

  it('shows a Recipes group after SOL, with "saved" beside saved recipes', async () => {
    render(<ElementMenu items={[...items,
      { id: 'recipe-a', label: 'Start at B', group: 'recipe', action: { type: 'manage-recipes' } },
      { id: 'recipe-b', label: 'Mine', group: 'recipe', saved: true, preview: 'collapse x', action: { type: 'manage-recipes' } },
    ]} anchor={new DOMRect(0, 0, 1, 1)} onPick={vi.fn()} onClose={vi.fn()} />)
    await act(async () => {})
    const groups = screen.getAllByRole('group')
    expect(groups.map((g) => g.querySelector(':scope > :not([role])')!.textContent)).toEqual(['View', 'SOL', 'Recipes'])
    expect(screen.getByRole('menuitem', { name: /Mine/ }).textContent).toContain('saved')
    expect(screen.getByRole('menuitem', { name: /Start at B/ }).textContent).not.toContain('saved')
  })
})

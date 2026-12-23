// The saved recipes of the installation: rename and delete. Built-ins are read-only and not listed.
import { useEffect, useId, useRef, useState, type FormEvent, type KeyboardEvent } from 'react'
import { useMutation, useQueryClient } from '@tanstack/react-query'
import { solRecipesApi, type SolRecipe } from '../../api/client'
import { isProblem, problemText } from '../../api/problem'
import { ModalDialog } from '../ModalDialog'
import { Button } from '../../design/primitives'
import { SHARED_NOTE } from './SaveRecipeDialog'

type Change = { recipe: SolRecipe } & ({ type: 'rename'; name: string } | { type: 'delete' })

export function ManageRecipesDialog({ recipes, onClose }: { recipes: SolRecipe[]; onClose(): void }) {
  const qc = useQueryClient()
  const saved = recipes.filter((r) => !r.builtIn).sort((a, b) => a.name.localeCompare(b.name))
  /** The row being renamed or asked about. */
  const [open, setOpen] = useState<Change | null>(null)
  const rootRef = useRef<HTMLDivElement>(null)
  const questionId = useId()
  /** Where focus goes after the next render: the control it was on is gone. */
  const focusNext = useRef<string | null>(null)
  useEffect(() => {
    const key = focusNext.current
    if (key === null) return
    focusNext.current = null
    const found = [...rootRef.current!.querySelectorAll<HTMLElement>('[data-focus]')].find((el) => el.dataset.focus === key)
    found?.focus()
  })

  const change = useMutation({
    mutationFn: async (c: Change) => {
      const { id, template, appliesTo } = c.recipe
      if (c.type === 'delete') await solRecipesApi.remove(id)
      else await solRecipesApi.update(id, { name: c.name.trim(), template, appliesTo })
    },
    // a 404 is a recipe somebody else deleted: the reloaded list is without it
    onSettled: async (_, error, c) => {
      if (error && !isProblem(error, 404)) return
      await qc.invalidateQueries({ queryKey: ['sol-recipes'] })
      setOpen(null)
      focusNext.current = c.type === 'delete' || error ? 'close' : `rename-${c.recipe.id}`
    },
  })
  const failed = change.error && !isProblem(change.error, 404) ? change.variables!.recipe.id : null

  const start = (c: Change) => {
    change.reset()
    setOpen(c)
    focusNext.current = c.type === 'rename' ? 'name' : 'cancel'
  }
  const cancel = (c: Change) => {
    change.reset()
    setOpen(null)
    focusNext.current = `${c.type}-${c.recipe.id}`
  }
  const onKeyDown = (e: KeyboardEvent) => {
    // Escape leaves the row, not the dialog; not while its request runs, whose answer belongs to the row
    if (e.key === 'Escape' && open) {
      e.stopPropagation()
      if (!change.isPending) cancel(open)
    }
  }
  const rename = (e: FormEvent) => {
    e.preventDefault()
    if (open?.type === 'rename' && open.name.trim() !== '' && !change.isPending) change.mutate(open)
  }

  const row = (r: SolRecipe) => {
    const active = open?.recipe.id === r.id ? open : null
    const describedBy = active?.type === 'delete' ? questionId : undefined
    const cancelButton = active && (
      <Button type="button" size="sm" data-focus="cancel" aria-describedby={describedBy} disabled={change.isPending}
        onClick={() => cancel(active)}>Cancel</Button>
    )
    if (active?.type === 'rename') {
      return (
        <form onSubmit={rename} style={{ display: 'flex', gap: 6, alignItems: 'center' }}>
          <input className="jx-input-box" aria-label="New name" data-focus="name" value={active.name} style={{ flex: 1 }}
            onChange={(e) => setOpen({ ...active, name: e.target.value })} />
          {cancelButton}
          <Button type="submit" size="sm" variant="primary" disabled={active.name.trim() === '' || change.isPending}>Save</Button>
        </form>
      )
    }
    return (
      <div style={{ display: 'flex', gap: 6, alignItems: 'center', flexWrap: 'wrap' }}>
        {active ? (
          <>
            {/* in the name's place: the question names the recipe */}
            <span id={questionId} style={{ flex: 1, overflowWrap: 'anywhere' }}>{`Delete "${r.name}"? This can't be undone.`}</span>
            {cancelButton}
            <Button type="button" size="sm" variant="danger" aria-describedby={describedBy} disabled={change.isPending}
              onClick={() => change.mutate(active)}>Delete</Button>
          </>
        ) : (
          <>
            <span data-name style={{ flex: 1, overflowWrap: 'anywhere' }}>{r.name}</span>
            <Button type="button" size="sm" variant="ghost" data-focus={`rename-${r.id}`} aria-label={`Rename ${r.name}`}
              disabled={change.isPending}
              onClick={() => start({ type: 'rename', recipe: r, name: r.name })}>Rename</Button>
            <Button type="button" size="sm" variant="ghost" data-focus={`delete-${r.id}`} aria-label={`Delete ${r.name}`}
              disabled={change.isPending}
              onClick={() => start({ type: 'delete', recipe: r })}>Delete</Button>
          </>
        )}
      </div>
    )
  }

  return (
    <ModalDialog className="jx-modal sol-dialog" title="Manage recipes" onClose={onClose} style={{ width: 'min(520px, 100%)' }}>
      <div ref={rootRef} onKeyDown={onKeyDown} style={{ display: 'grid', gap: 10 }}>
        {saved.length === 0 ? <p style={{ margin: 0 }}>No saved recipes</p> : (
          <ul style={{ listStyle: 'none', margin: 0, padding: 0, display: 'grid', gap: 8, maxHeight: '50vh', overflow: 'auto' }}>
            {saved.map((r) => (
              <li key={r.id} style={{ display: 'grid', gap: 4 }}>
                {row(r)}
                {failed === r.id && (
                  <p role="alert" style={{ margin: 0, fontSize: 12, color: 'var(--signal-error-ink)' }}>{problemText(change.error!)}</p>
                )}
              </li>
            ))}
          </ul>
        )}
        <p style={{ margin: 0, fontSize: 12, color: 'var(--ink-secondary)' }}>{SHARED_NOTE}</p>
        <div style={{ display: 'flex', justifyContent: 'flex-end' }}>
          <Button type="button" size="sm" data-focus="close" onClick={onClose}>Close</Button>
        </div>
      </div>
    </ModalDialog>
  )
}

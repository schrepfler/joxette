// Saving an edit as a recipe: its name, which of its literals become blanks, and the template that results.
import { useState, type FormEvent } from 'react'
import { useMutation, useQueryClient } from '@tanstack/react-query'
import { solRecipesApi } from '../../api/client'
import { isProblem, problemText } from '../../api/problem'
import { ModalDialog } from '../ModalDialog'
import { btn } from './buttonStyles'
import { recipeId, type RecipeDraft } from './recipeDraft'

export const SHARED_NOTE = 'Saved recipes are shared by everyone who uses this installation'

export function SaveRecipeDialog({ draft, taken, onClose }: {
  draft: RecipeDraft
  /** The ids in use. */
  taken: ReadonlySet<string>
  onClose(): void
}) {
  const qc = useQueryClient()
  const [name, setName] = useState('')
  const [on, setOn] = useState<ReadonlySet<string>>(() => new Set(draft.options.filter((o) => o.on).map((o) => o.key)))
  const { template, appliesTo } = draft.build(on)
  const reload = () => qc.invalidateQueries({ queryKey: ['sol-recipes'] })
  /** Ids the server refused as taken, which the list may not show yet. */
  const [refused, setRefused] = useState<readonly string[]>([])
  const save = useMutation({
    mutationFn: (id: string) => solRecipesApi.create({ id, name: name.trim(), template, appliesTo }),
    onSuccess: () => { void reload() },
    // somebody else took the id
    onError: (e, id) => {
      if (!isProblem(e, 409)) return
      setRefused((ids) => [...ids, id])
      void reload()
    },
  })
  const ready = name.trim() !== '' && !save.isPending
  const submit = (e: FormEvent) => {
    e.preventDefault()
    // closing goes with this call: not made when the answer comes after the dialog is gone
    if (ready) save.mutate(recipeId(name, new Set([...taken, ...refused])), { onSuccess: onClose })
  }
  const toggle = (key: string) => setOn((prev) => {
    const next = new Set(prev)
    if (!next.delete(key)) next.add(key)
    return next
  })

  return (
    <ModalDialog title="Save as recipe" onClose={onClose}>
      <form onSubmit={submit} style={{ display: 'grid', gap: 10 }}>
        <label style={{ display: 'grid', gap: 4 }}>
          <span>Name</span>
          <input className="jx-input-box" value={name} required onChange={(e) => setName(e.target.value)} />
        </label>
        {draft.options.length > 0 && (
          <fieldset style={{ border: 0, margin: 0, padding: 0, display: 'grid', gap: 4 }}>
            <legend style={{ padding: 0 }}>Blanks to fill when it is used</legend>
            {draft.options.map((o) => (
              <label key={o.key} style={{ display: 'flex', gap: 6, alignItems: 'center' }}>
                <input type="checkbox" checked={o.locked || on.has(o.key)} disabled={o.locked} onChange={() => toggle(o.key)} />
                <span>{o.type} <code style={{ fontFamily: 'var(--font-mono)' }}>{o.text}</code></span>
              </label>
            ))}
          </fieldset>
        )}
        <code data-testid="recipe-template"
          style={{ fontFamily: 'var(--font-mono)', whiteSpace: 'pre-wrap', overflowWrap: 'anywhere' }}>{template}</code>
        <p style={{ margin: 0, fontSize: 12, color: 'var(--ink-secondary)' }}>{SHARED_NOTE}</p>
        {save.error && (
          <p role="alert" style={{ margin: 0, fontSize: 12, color: 'var(--signal-error-ink)' }}>
            {problemText(save.error)}{isProblem(save.error, 409) && ' — saving again uses another id'}
          </p>
        )}
        <div style={{ display: 'flex', gap: 8, justifyContent: 'flex-end' }}>
          <button type="button" style={btn} onClick={onClose}>Cancel</button>
          <button type="submit" style={btn} disabled={!ready}>Save</button>
        </div>
      </form>
    </ModalDialog>
  )
}

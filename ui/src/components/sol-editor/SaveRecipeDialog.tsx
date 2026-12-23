// Saving an edit as a recipe: its name, which of its literals become blanks, and the template that results.
import { useState, type FormEvent } from 'react'
import { useMutation, useQueryClient } from '@tanstack/react-query'
import { solRecipesApi } from '../../api/client'
import { isProblem, problemText } from '../../api/problem'
import { ModalDialog } from '../ModalDialog'
import { Button } from '../../design/primitives'
import { recipeId, type RecipeDraft } from './recipeDraft'

export const SHARED_NOTE = 'Saved recipes are shared by everyone who uses this installation'

// one grid cell for every copy
const templateText = {
  gridArea: '1 / 1', fontFamily: 'var(--font-mono)', whiteSpace: 'pre-wrap', overflowWrap: 'anywhere',
} as const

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
  // laid out unseen behind the template, so that ticking a box doesn't move the buttons
  const extremes = [new Set<string>(), new Set(draft.options.map((o) => o.key))].map((keys) => draft.build(keys).template)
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
    <ModalDialog className="jx-modal sol-dialog" title="Save as recipe" onClose={onClose} style={{ width: 'min(520px, 100%)' }}>
      <form onSubmit={submit} style={{ display: 'grid', gap: 10, gridTemplateColumns: 'minmax(0, 1fr)' }}>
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
        <div style={{ display: 'grid', gridTemplateColumns: 'minmax(0, 1fr)' }}>
          {extremes.map((t, i) => <code key={i} aria-hidden="true" style={{ ...templateText, visibility: 'hidden' }}>{t}</code>)}
          <code data-testid="recipe-template" style={templateText}>{template}</code>
        </div>
        <p style={{ margin: 0, fontSize: 12, color: 'var(--ink-secondary)' }}>{SHARED_NOTE}</p>
        {save.error && (
          <p role="alert" style={{ margin: 0, fontSize: 12, color: 'var(--signal-error-ink)' }}>
            {problemText(save.error)}{isProblem(save.error, 409) && ' — saving again uses another id'}
          </p>
        )}
        <div style={{ display: 'flex', gap: 8, justifyContent: 'flex-end' }}>
          <Button type="button" size="sm" onClick={onClose}>Cancel</Button>
          <Button type="submit" size="sm" variant="primary" disabled={!ready}>Save</Button>
        </div>
      </form>
    </ModalDialog>
  )
}

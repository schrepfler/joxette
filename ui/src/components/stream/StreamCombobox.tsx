import { Fragment, useEffect, useId, useState, type KeyboardEvent } from 'react'
import { useQuery } from '@tanstack/react-query'
import { StreamUnavailableError } from '../../api/streamTimeline'
import { useDebounce } from '../../hooks/useDebounce'
import type { ComboOption } from './streamSuggest'

export const SUGGEST_DEBOUNCE_MS = 200

export interface StreamComboboxProps {
  label: string
  value: string
  onChange(text: string): void
  /** Enter on the text, or a picked option (its value). */
  onCommit(value: string): void
  /** Escape with no suggestions showing (the list closed, or only a status line in it). */
  onCancel?(): void
  onBlur?(): void
  suggest(text: string, signal: AbortSignal): Promise<ComboOption[]>
  /** Cache key for the suggestions; the debounced text is appended. */
  suggestKey: readonly unknown[]
  placeholder?: string
  size?: number
  autoFocus?: boolean
  /** Select the text when the box gains focus (an in-place editor). */
  selectOnFocus?: boolean
  invalid?: boolean
  className?: string
  testId?: string
}

/** ARIA 1.2 combobox: a text box with a listbox of suggestions; free text always commits. */
export function StreamCombobox(p: StreamComboboxProps) {
  const id = useId()
  const listId = `${id}-list`
  const [open, setOpen] = useState(false)
  const [active, setActive] = useState(-1)
  const text = useDebounce(p.value, SUGGEST_DEBOUNCE_MS)
  const q = useQuery({
    queryKey: [...p.suggestKey, text],
    queryFn: ({ signal }) => p.suggest(text, signal),
    enabled: open,
    staleTime: 30_000,
    retry: false,
  })
  // Suggestions for older text are not offered while the debounce catches up: a pick would undo the typing.
  const settled = text === p.value
  const options = settled ? q.data ?? [] : []
  const loading = !settled || q.isFetching
  useEffect(() => setActive(-1), [text, open])

  const pick = (o: ComboOption) => {
    setOpen(false)
    p.onChange(o.value)
    p.onCommit(o.value)
  }
  const onKeyDown = (e: KeyboardEvent<HTMLInputElement>) => {
    if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
      if (e.altKey || e.ctrlKey || e.metaKey) return
      e.preventDefault()
      e.stopPropagation()   // the page's ↑ ↓ change lanes
      setOpen(true)
      if (options.length === 0) return
      setActive(a => (e.key === 'ArrowDown' ? Math.min(options.length - 1, a + 1) : Math.max(-1, a - 1)))
    } else if (e.key === 'Enter') {
      e.preventDefault()
      if (open && active >= 0 && options[active]) pick(options[active])
      else {
        setOpen(false)
        p.onCommit(p.value)
      }
    } else if (e.key === 'Escape') {
      e.preventDefault()
      e.stopPropagation()
      // The first Escape closes a list of suggestions; with none showing it cancels.
      const closesList = open && options.length > 0
      setOpen(false)
      if (!closesList) p.onCancel?.()
    }
  }

  return (
    <span className={`sv-combo${p.className ? ` ${p.className}` : ''}`}>
      <input
        role="combobox" aria-label={p.label} aria-expanded={open} aria-controls={listId} aria-autocomplete="list"
        aria-activedescendant={open && active >= 0 ? `${id}-o${active}` : undefined} aria-invalid={p.invalid || undefined}
        data-testid={p.testId} value={p.value} placeholder={p.placeholder} size={p.size} autoFocus={p.autoFocus}
        autoComplete="off" spellCheck={false}
        onFocus={e => { if (p.selectOnFocus) e.currentTarget.select(); setOpen(true) }}
        onChange={e => { p.onChange(e.target.value); setOpen(true) }}
        onKeyDown={onKeyDown}
        onBlur={() => { setOpen(false); p.onBlur?.() }}
      />
      {open && (
        <ul id={listId} role="listbox" aria-label={`${p.label} suggestions`} className="sv-suggest sv-combo-list">
          {q.isError && (
            <li role="presentation" className="hint">
              {q.error instanceof StreamUnavailableError ? 'Suggestions unavailable' : 'Could not load suggestions'}
            </li>
          )}
          {!q.isError && loading && options.length === 0 && <li role="presentation" className="hint">Loading…</li>}
          {!q.isError && !loading && options.length === 0 && <li role="presentation" className="hint">No suggestions</li>}
          {options.map((o, i) => (
            <Fragment key={o.value}>
              {o.group && o.group !== options[i - 1]?.group && <li role="presentation" className="sv-combo-group">{o.group}</li>}
              <li id={`${id}-o${i}`} role="option" aria-selected={i === active} className="sv-option"
                onMouseDown={e => { e.preventDefault(); pick(o) }}>
                {o.label ?? o.value}
                {o.mark && <span className="sv-combo-mark">{o.mark}</span>}
                {o.hint && <span className="hint">{o.hint}</span>}
              </li>
            </Fragment>
          ))}
        </ul>
      )}
    </span>
  )
}

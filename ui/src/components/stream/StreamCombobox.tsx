import { Fragment, useEffect, useId, useState, type InputHTMLAttributes, type KeyboardEvent } from 'react'
import { hashKey, useQuery } from '@tanstack/react-query'
import { StreamUnavailableError } from '../../api/streamTimeline'
import { useDebounce } from '../../hooks/useDebounce'
import type { ComboOption } from './streamSuggest'

export const SUGGEST_DEBOUNCE_MS = 200

interface ComboboxCommon {
  label: string
  value: string
  onChange(text: string): void
  /** Enter on the text, or a picked option (its value) when there is no `onPick`. */
  onCommit(value: string): void
  /** A picked option (click, or Enter on the active one), after `onChange`; defaults to `onCommit`. */
  onPick?(value: string): void
  /** Escape with no suggestions showing (the list closed, or only a status line in it). */
  onCancel?(): void
  onBlur?(): void
  /** Backspace in an empty box (a pill stood here: clear it). */
  onBackspaceEmpty?(): void
  /** Escape always calls `onCancel`, even when it only closes the list. */
  cancelOnEscape?: boolean
  placeholder?: string
  size?: number
  autoFocus?: boolean
  /** Select the text when the box gains focus (an in-place editor). */
  selectOnFocus?: boolean
  invalid?: boolean
  /** `aria-describedby` of the input (e.g. the ids of issue lines about this field). */
  describedBy?: string
  className?: string
  testId?: string
  /**
   * The suggestions are only a help: without one no list (and no "No suggestions") shows, and Escape is then left to
   * what is around the box (a dialog closes).
   */
  quiet?: boolean
  /** Just the text input for now: the same element, so one being typed in keeps its focus when suggestions come or go. */
  plain?: boolean
  /** More attributes of the input. */
  inputProps?: InputHTMLAttributes<HTMLInputElement>
}

/**
 * Suggestions from a request (debounced, cached under `suggestKey`), computed at once from data in hand, or both:
 * the local options are listed first and the requested ones follow once the typed text has settled.
 */
export type StreamComboboxProps = ComboboxCommon & (
  | {
    suggest(text: string, signal: AbortSignal): Promise<ComboOption[]>
    /** Cache key for the suggestions, scoped to what they depend on; the debounced (normalised) text is appended. */
    suggestKey: readonly unknown[]
    /**
     * The search for the typed text, given to `suggest` and used in the cache key, so texts meaning the same search
     * share one answer; null sends no request. Defaults to the text itself.
     */
    suggestText?(text: string): string | null
    /**
     * The part of `suggestKey` the answer really depends on: while it and the search are unchanged, the last answer
     * stays shown while a new key (e.g. a moved window) loads. Without it, nothing is carried across keys.
     */
    suggestKeepKey?: readonly unknown[]
    localOptions?(text: string): ComboOption[]
  }
  | { localOptions(text: string): ComboOption[]; suggest?: never; suggestKey?: never; suggestText?: never; suggestKeepKey?: never }
)

type Status = 'idle' | 'loading' | 'unavailable' | 'failed'
const NO_OPTIONS: ComboOption[] = []

/** ARIA 1.2 combobox: a text box with a listbox of suggestions; free text always commits. */
export function StreamCombobox(p: StreamComboboxProps) {
  return p.suggest
    ? <QueryCombobox {...p} suggest={p.suggest} suggestKey={p.suggestKey} suggestText={p.suggestText} suggestKeepKey={p.suggestKeepKey} />
    : <LocalCombobox {...p} localOptions={p.localOptions} />
}

function LocalCombobox(p: ComboboxCommon & { localOptions(text: string): ComboOption[] }) {
  const [open, setOpen] = useState(false)
  const options = open ? p.localOptions(p.value) : NO_OPTIONS
  return <ComboboxView p={p} open={open} setOpen={setOpen} options={options} status="idle" />
}

function QueryCombobox(p: ComboboxCommon & {
  suggest(text: string, signal: AbortSignal): Promise<ComboOption[]>; suggestKey: readonly unknown[]
  suggestText?(text: string): string | null; suggestKeepKey?: readonly unknown[]
  localOptions?(text: string): ComboOption[]
}) {
  const [open, setOpen] = useState(false)
  const text = useDebounce(p.value, SUGGEST_DEBOUNCE_MS)
  const search = p.suggestText ? p.suggestText(text) : text
  const keep = p.suggestKeepKey ? hashKey([...p.suggestKeepKey, search]) : null
  const q = useQuery({
    queryKey: [...p.suggestKey, search],
    queryFn: ({ signal }) => p.suggest(search ?? '', signal),
    enabled: open && search !== null,
    staleTime: 30_000,
    retry: false,
    meta: { keep },
    // Only the same search with the same keep key: never another source's or another text's answer.
    placeholderData: (prev, prevQuery) => (keep !== null && search !== null && prevQuery?.meta?.keep === keep ? prev : undefined),
  })
  // Suggestions for older text are not offered while the debounce catches up: a pick would undo the typing.
  const settled = text === p.value
  const remote = settled ? q.data ?? NO_OPTIONS : NO_OPTIONS
  const local = open && p.localOptions ? p.localOptions(p.value) : NO_OPTIONS
  const options = local.length === 0 ? remote : [...local, ...remote]
  const status: Status = q.isError ? (q.error instanceof StreamUnavailableError ? 'unavailable' : 'failed')
    : !settled || q.isFetching ? 'loading' : 'idle'
  return <ComboboxView p={p} open={open} setOpen={setOpen} options={options} status={status} />
}

function ComboboxView({ p, open, setOpen, options, status }: {
  p: ComboboxCommon; open: boolean; setOpen(o: boolean): void; options: ComboOption[]; status: Status
}) {
  const id = useId()
  const listId = `${id}-list`
  const [rawActive, setActive] = useState(-1)
  // New options start with none active, and an index past the end is never announced.
  const optionsKey = options.map(o => o.value).join('\n')
  useEffect(() => setActive(-1), [optionsKey, open])
  const active = rawActive < options.length ? rawActive : -1

  const listed = open && !p.plain && !(p.quiet && options.length === 0)

  const pick = (o: ComboOption) => {
    setOpen(false)
    p.onChange(o.value)
    ;(p.onPick ?? p.onCommit)(o.value)
  }
  const onKeyDown = (e: KeyboardEvent<HTMLInputElement>) => {
    if (p.plain) return
    if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
      if (e.altKey || e.ctrlKey || e.metaKey) return
      e.preventDefault()
      e.stopPropagation()   // the page's ↑ ↓ change lanes
      setOpen(true)
      if (options.length === 0) return
      setActive(a => {
        const cur = a < options.length ? a : -1
        return e.key === 'ArrowDown' ? Math.min(options.length - 1, cur + 1) : Math.max(-1, cur - 1)
      })
    } else if (e.key === 'Enter') {
      e.preventDefault()
      if (open && active >= 0 && options[active]) pick(options[active])
      else {
        setOpen(false)
        p.onCommit(p.value)
      }
    } else if (e.key === 'Backspace' && p.value === '' && p.onBackspaceEmpty) {
      e.preventDefault()
      p.onBackspaceEmpty()
    } else if (e.key === 'Escape') {
      if (p.quiet && !listed) return
      e.preventDefault()
      e.stopPropagation()
      // The first Escape closes a list of suggestions; with none showing it cancels.
      const closesList = open && options.length > 0
      setOpen(false)
      if (!closesList || p.cancelOnEscape) p.onCancel?.()
    }
  }

  return (
    <span className={`sv-combo${p.className ? ` ${p.className}` : ''}`}>
      <input
        {...(p.plain ? {} : { role: 'combobox', 'aria-expanded': listed, 'aria-controls': listId, 'aria-autocomplete': 'list' as const })}
        aria-label={p.label}
        aria-activedescendant={listed && active >= 0 ? `${id}-o${active}` : undefined} aria-invalid={p.invalid || undefined} aria-describedby={p.describedBy}
        data-testid={p.testId} value={p.value} placeholder={p.placeholder} size={p.size} autoFocus={p.autoFocus}
        autoComplete="off" spellCheck={false}
        onFocus={e => { if (p.selectOnFocus) e.currentTarget.select(); setOpen(true) }}
        // the box keeps focus after a pick, so a click must open the list again
        onClick={() => { if (p.quiet) setOpen(true) }}
        // typing leaves the highlighted option: Enter then takes the text, also when the options stay the same
        onChange={e => { p.onChange(e.target.value); setActive(-1); setOpen(true) }}
        onKeyDown={onKeyDown}
        onBlur={() => { setOpen(false); p.onBlur?.() }}
        {...p.inputProps}
      />
      {listed && (
        <ul id={listId} role="listbox" aria-label={`${p.label} suggestions`} className="sv-suggest sv-combo-list">
          {status === 'unavailable' && <li role="presentation" className="hint">Suggestions unavailable</li>}
          {status === 'failed' && <li role="presentation" className="hint">Could not load suggestions</li>}
          {status === 'loading' && options.length === 0 && <li role="presentation" className="hint">Loading…</li>}
          {status === 'idle' && options.length === 0 && <li role="presentation" className="hint">No suggestions</li>}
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

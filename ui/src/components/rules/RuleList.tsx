import { useEffect, useId, useRef, useState, type CSSProperties } from 'react'
import { draggable, dropTargetForElements } from '@atlaskit/pragmatic-drag-and-drop/adapter/element-adapter'
import { attachClosestEdge } from '@atlaskit/pragmatic-drag-and-drop-hitbox/closest-edge/attach-closest-edge'
import { extractClosestEdge } from '@atlaskit/pragmatic-drag-and-drop-hitbox/closest-edge/extract-closest-edge'
import type { Edge } from '@atlaskit/pragmatic-drag-and-drop-hitbox/types'
import { removedRules, rowMarker, type Draft, type DraftAction, type DraftRule, type NewRule } from '../../lib/ruleDraft'
import { issuesFor, type RuleIssue, type RuleKind } from '../../lib/ruleKinds'
import { EMPTY_RULE, RuleForm, type RuleFormOptions } from './RuleForm'
import './rules.css'
import { Button } from '../../design/primitives'

const RULE_DND = 'joxette:rule-row'
const cap = (s: string) => s.charAt(0).toUpperCase() + s.slice(1)

/** The index `moved` lands at when dropped on `target`'s edge (in the list without it); null when nothing changes. */
export function moveTarget(keys: string[], moved: string, target: string, edge: Edge | null): number | null {
  if (moved === target || (edge !== 'top' && edge !== 'bottom')) return null
  const rest = keys.filter(k => k !== moved)
  const t = rest.indexOf(target)
  if (t < 0) return null
  const to = edge === 'top' ? t : t + 1
  return to === keys.indexOf(moved) ? null : to
}

export interface RuleListProps {
  kind: RuleKind
  draft: Draft
  dispatch(a: DraftAction): void
  /** Client and server issues per rule key ("list" issues have key ''). */
  issues: RuleIssue[]
  /** Per rule key, the stat line of the last preview. */
  stats: Map<string, string>
  /** Per rule key, conflicts in which it is the later, disagreeing rule. */
  conflicts: Map<string, number>
  readOnly: boolean
  form: RuleFormOptions
  /** A row to focus and scroll into view (a rule just added by a pick or a suggestion). */
  focusKey: string | null
  emptyText: string
  /** Indexed fields: keys of the stored fields whose type is locked (`lockedFieldTypes`). */
  lockedTypes?: Set<string>
  /** A rule to put in the add row (a suggestion's Edit). */
  addSeed?: NewRule | null
  /** Per rule key, the colour the preview lanes and legend give it (entity matchers): shown as a swatch on its name. */
  colours?: Map<string, string>
}

/** Where focus goes once the draft has changed: a row (or its drag handle), or the add row's first field. */
type Refocus = { key: string; handle?: boolean } | 'add' | null

const firstField = (el: HTMLElement | null | undefined) => el?.querySelector<HTMLElement>('input, select, textarea')

/** Spec 5.3 / 13: the ordered rule list. */
/** The row's stat line; with a colour, its leading name is drawn like a legend entry (swatch, name in that colour). */
function StatLine({ text, label, colour }: { text: string; label: string; colour: string | undefined }) {
  if (!colour || !text.startsWith(label)) return <>{text}</>
  return (
    <>
      <span className="rl-name" style={{ '--rl-colour': colour } as CSSProperties}>
        <span className="rl-swatch" aria-hidden="true" />{label}
      </span>{text.slice(label.length)}
    </>
  )
}

export function RuleList(p: RuleListProps) {
  const [editing, setEditing] = useState<string | null>(null)
  const [menu, setMenu] = useState<string | null>(null)
  const [announce, setAnnounce] = useState('')
  const [addNonce, setAddNonce] = useState(0)
  const rows = useRef(new Map<string, HTMLLIElement>())
  const addRow = useRef<HTMLDivElement | null>(null)
  const refocus = useRef<Refocus>(null)
  const keys = p.draft.rules.map(r => r.key)
  const keysRef = useRef(keys)
  keysRef.current = keys
  const noun = cap(p.kind.noun)

  // After a move, delete, undo or add: focus where the action left the user (never the page body).
  useEffect(() => {
    const target = refocus.current
    refocus.current = null
    if (target === 'add') firstField(addRow.current)?.focus()
    else if (target) {
      const el = rows.current.get(target.key)
      const handle = target.handle ? el?.querySelector<HTMLElement>('.rl-handle') : null
      ;(handle ?? el)?.focus()
    }
  }, [p.draft])

  // A row added by a pick or a suggestion: focused and scrolled into view once, not on every later draft change.
  useEffect(() => {
    if (!p.focusKey) return
    const el = rows.current.get(p.focusKey)
    el?.focus()
    el?.scrollIntoView?.({ block: 'nearest' })
  }, [p.focusKey])

  // Turning read-only closes an open edit (its changes are dropped) and an open menu.
  useEffect(() => {
    if (p.readOnly) { setEditing(null); setMenu(null) }
  }, [p.readOnly])

  const move = (key: string, to: number, focusHandle = false) => {
    const from = keysRef.current.indexOf(key)
    if (from < 0 || to < 0 || to >= keysRef.current.length || to === from) return
    refocus.current = { key, handle: focusHandle }
    setMenu(null)
    p.dispatch({ type: 'move', key, to })
    setAnnounce(`${noun} ${from + 1} moved to position ${to + 1}`)
  }

  const remove = (rule: DraftRule, index: number) => {
    const next = keysRef.current[index + 1] ?? keysRef.current[index - 1]
    refocus.current = next ? { key: next } : 'add'
    if (editing === rule.key) setEditing(null)
    if (menu === rule.key) setMenu(null)
    p.dispatch({ type: 'delete', key: rule.key })
    const stored = p.draft.base.some(b => b.key === rule.key)
    setAnnounce(`${noun} ${p.kind.label(rule, index)} removed${stored ? '; Undo is below the list' : ''}`)
  }

  const undo = (rule: DraftRule) => {
    const at = Math.min(p.draft.base.findIndex(b => b.key === rule.key), p.draft.rules.length)
    refocus.current = { key: rule.key }
    p.dispatch({ type: 'undoDelete', key: rule.key })
    setAnnounce(`${noun} ${at + 1}, ${p.kind.label(rule, at)} restored`)
  }

  const add = (rule: NewRule) => {
    const at = p.draft.rules.length
    refocus.current = 'add'
    setAddNonce(n => n + 1)
    p.dispatch({ type: 'add', rule })
    setAnnounce(`${noun} ${at + 1}, ${p.kind.label({ ...rule, key: '', origin: 'added' }, at)} added`)
  }

  const listIssues = p.issues.filter(i => i.key === '')
  const removed = removedRules(p.draft)
  return (
    <div className="rl">
      {listIssues.map(i => <div key={i.message} className={`rl-issue ${i.severity}`} role="alert">{i.message}</div>)}
      <ol role="list" className="rl-list" aria-label={`${cap(p.kind.nounPlural)} in evaluation order`}>
        {p.draft.rules.length === 0 && <li className="rl-empty">{p.emptyText}</li>}
        {p.draft.rules.map((r, i) => (
          <RuleRow key={r.key} rule={r} index={i} props={p} keysRef={keysRef} editing={!p.readOnly && editing === r.key}
            otherEditing={editing != null && editing !== r.key}
            menuOpen={!p.readOnly && menu === r.key} onEdit={on => setEditing(on ? r.key : null)} onMenu={on => setMenu(on ? r.key : null)}
            onMove={move} onDelete={() => remove(r, i)}
            register={el => { if (el) rows.current.set(r.key, el); else rows.current.delete(r.key) }} />
        ))}
      </ol>
      {removed.length > 0 && (
        <ul className="rl-removed" aria-label="Removed rules">
          {removed.map(r => {
            const position = p.draft.base.findIndex(b => b.key === r.key)
            const label = p.kind.label(r, position)
            return (
              <li key={r.key}>
                Removed: #{position + 1}{label === `#${position + 1}` ? '' : ` ${label}`}{' '}
                <Button variant="ghost" size="sm" disabled={p.readOnly} onClick={() => undo(r)}
                  aria-label={`Undo removal of #${position + 1}${label === `#${position + 1}` ? '' : ` ${label}`}`}>Undo</Button>
                {r.id != null && <span> (re-adding creates a new {p.kind.noun} id; use Undo to keep the old one)</span>}
              </li>
            )
          })}
        </ul>
      )}
      {!p.readOnly && (
        <div ref={addRow} className="rl-add">
          <div className="re-section-label" aria-hidden="true">Add {p.kind.noun}</div>
          <RuleForm key={`add-${addNonce}-${p.addSeed ? JSON.stringify(p.addSeed) : ''}`} kind={p.kind}
            initial={p.addSeed ?? EMPTY_RULE} submitLabel="Add" options={p.form} idPrefix="new" onSubmit={add} />
        </div>
      )}
      <div className="rl-sr-only" aria-live="polite">{announce}</div>
    </div>
  )
}

function RuleRow({ rule, index, props: p, keysRef, editing, otherEditing, menuOpen, onEdit, onMenu, onMove, onDelete, register }: {
  rule: DraftRule
  index: number
  props: RuleListProps
  keysRef: React.RefObject<string[]>
  editing: boolean
  /** Another row's inline editor is open: this row's Edit waits until it is applied or cancelled. */
  otherEditing: boolean
  menuOpen: boolean
  onEdit(on: boolean): void
  onMenu(on: boolean): void
  onMove(key: string, to: number, focusHandle?: boolean): void
  onDelete(): void
  register(el: HTMLLIElement | null): void
}) {
  const ref = useRef<HTMLLIElement | null>(null)
  const handle = useRef<HTMLButtonElement | null>(null)
  const more = useRef<HTMLButtonElement | null>(null)
  const [edge, setEdge] = useState<Edge | null>(null)
  const onMoveRef = useRef(onMove)
  onMoveRef.current = onMove
  const label = p.kind.label(rule, index)
  const noun = p.kind.noun
  const id = useId()
  const named = `${noun} ${index + 1}, ${label}`

  // Re-run when the inline editor closes: the handle is a new element then.
  useEffect(() => {
    const el = ref.current
    const h = handle.current
    if (!el || !h || p.readOnly || editing) return
    const stopDrag = draggable({ element: el, dragHandle: h, getInitialData: () => ({ [RULE_DND]: true, key: rule.key }) })
    const stopDrop = dropTargetForElements({
      element: el,
      canDrop: ({ source }) => source.data[RULE_DND] === true && (keysRef.current ?? []).includes(source.data.key as string),
      getData: ({ input }) => attachClosestEdge({ [RULE_DND]: true, key: rule.key }, { element: el, input, allowedEdges: ['top', 'bottom'] }),
      onDrag: ({ self, source }) => setEdge(source.data.key === rule.key ? null : extractClosestEdge(self.data)),
      onDragLeave: () => setEdge(null),
      onDrop: ({ self, source }) => {
        setEdge(null)
        const moved = source.data.key
        if (typeof moved !== 'string') return
        const to = moveTarget(keysRef.current ?? [], moved, rule.key, extractClosestEdge(self.data))
        if (to != null) onMoveRef.current(moved, to)
      },
    })
    return () => { stopDrag(); stopDrop() }
  }, [rule.key, p.readOnly, keysRef, editing])

  useEffect(() => {
    if (editing) firstField(ref.current)?.focus()
  }, [editing])

  const altMove = (e: React.KeyboardEvent, focusHandle: boolean) => {
    if (!e.altKey || p.readOnly || (e.key !== 'ArrowUp' && e.key !== 'ArrowDown')) return
    e.preventDefault()
    e.stopPropagation()
    onMove(rule.key, index + (e.key === 'ArrowUp' ? -1 : 1), focusHandle)
  }

  const marker = rowMarker(p.draft, rule)
  const conflicts = p.conflicts.get(rule.key) ?? 0
  const rowIssues = issuesFor(p.issues, rule.key)
  const last = (keysRef.current?.length ?? 0) - 1
  const issueLines = rowIssues.map((issue, i) => (
    <div key={`${i}-${issue.field}`} id={`${id}-issue-${i}`} className={`rl-issue ${issue.severity}`}>{issue.message}</div>
  ))
  const describedBy = [...(editing ? [] : [`${id}-stat`]), ...rowIssues.map((_, i) => `${id}-issue-${i}`)].join(' ')
  return (
    <li ref={el => { ref.current = el; register(el) }} tabIndex={0} data-key={rule.key}
      className={`rl-row${edge ? ` drop-${edge}` : ''}`} aria-label={`${cap(noun)} ${index + 1}, ${label}`}
      aria-keyshortcuts="Alt+ArrowUp Alt+ArrowDown" aria-describedby={describedBy || undefined}
      onKeyDown={e => { if (e.target === e.currentTarget) altMove(e, false) }}>
      {editing ? (
        <RuleForm kind={p.kind} initial={{ name: rule.name, labelFrom: rule.labelFrom, source: rule.source, expression: rule.expression, type: rule.type }}
          submitLabel="Apply" options={p.form} idPrefix={rule.key} lockedType={p.lockedTypes?.has(rule.key) ?? false}
          onCancel={() => { onEdit(false); ref.current?.focus() }}
          onSubmit={patch => { p.dispatch({ type: 'edit', key: rule.key, patch }); onEdit(false); ref.current?.focus() }}
          issues={rowIssues.map((issue, i) => ({ ...issue, lineId: `${id}-issue-${i}` }))} />
      ) : null}
      {editing && issueLines}
      {!editing && (
        <>
          <button ref={handle} type="button" className="rl-handle" aria-label={`Reorder ${noun} ${index + 1}, ${label}`}
            aria-keyshortcuts="Alt+ArrowUp Alt+ArrowDown" disabled={p.readOnly} onKeyDown={e => altMove(e, true)}>⠿</button>
          <span className="rl-pos">{index + 1}</span>
          <span className="rl-source">{rule.source}</span>
          <code className="rl-expr">{rule.source === 'key' ? '(the key)' : rule.labelFrom === 'firstKey' ? 'first object key' : rule.expression}</code>
          <span className="rl-marker">{marker ?? ''}</span>
          {conflicts > 0 ? <span className="rl-badge">{conflicts} {conflicts === 1 ? 'conflict' : 'conflicts'}</span> : <span />}
          <button type="button" className="rl-icon" aria-label={`Edit ${named}`} disabled={p.readOnly || otherEditing}
            title={otherEditing ? 'Apply or cancel the open edit first' : 'Edit'} onClick={() => onEdit(true)}>✎</button>
          <button type="button" className="rl-icon rl-icon-danger" aria-label={`Delete ${named}`} title="Delete" disabled={p.readOnly} onClick={onDelete}>×</button>
          <button ref={more} type="button" className="rl-icon" title="More actions" aria-label={`More actions for ${named}`} aria-haspopup="menu" aria-expanded={menuOpen}
            disabled={p.readOnly || last < 1} onClick={() => onMenu(!menuOpen)}
            onKeyDown={e => { if (e.key === 'Escape' && menuOpen) { e.preventDefault(); e.stopPropagation(); onMenu(false) } }}>⋯</button>
          <div id={`${id}-stat`} className="rl-stat">
            <StatLine text={p.stats.get(rule.key) ?? `${label} · not in the preview yet`} label={label} colour={p.colours?.get(rule.key)} />
          </div>
          {issueLines}
          {menuOpen && (
            <RowMenu label={`Actions for ${named}`} trigger={more} onClose={() => onMenu(false)} items={[
              { label: 'Move up', disabled: index === 0, run: () => onMove(rule.key, index - 1) },
              { label: 'Move down', disabled: index === last, run: () => onMove(rule.key, index + 1) },
            ]} />
          )}
        </>
      )}
    </li>
  )
}

/** ARIA menu button popup: focus moves to the first enabled item; ↑/↓ cycle, Escape closes back to the trigger, Tab or a click elsewhere closes. */
export function RowMenu({ label, items, trigger, onClose }: {
  label: string
  items: { label: string; disabled: boolean; run(): void }[]
  trigger: React.RefObject<HTMLButtonElement | null>
  onClose(): void
}) {
  const ref = useRef<HTMLDivElement | null>(null)
  const enabled = () => [...(ref.current?.querySelectorAll<HTMLButtonElement>('[role="menuitem"]:not(:disabled)') ?? [])]
  const closeRef = useRef(onClose)
  closeRef.current = onClose
  useEffect(() => { enabled()[0]?.focus() }, [])
  useEffect(() => {
    const outside = (e: PointerEvent) => {
      const t = e.target as Node | null
      if (t && !ref.current?.contains(t) && !trigger.current?.contains(t)) closeRef.current()
    }
    document.addEventListener('pointerdown', outside)
    return () => document.removeEventListener('pointerdown', outside)
  }, [trigger])
  return (
    <div ref={ref} role="menu" className="rl-menu" aria-label={label}
      onKeyDown={e => {
        if (e.key === 'Escape') {
          e.preventDefault()
          e.stopPropagation()
          onClose()
          trigger.current?.focus()
        } else if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
          e.preventDefault()
          e.stopPropagation()
          const list = enabled()
          const at = list.indexOf(document.activeElement as HTMLButtonElement)
          const next = at < 0 ? (e.key === 'ArrowDown' ? 0 : list.length - 1)
            : (at + (e.key === 'ArrowDown' ? 1 : list.length - 1)) % list.length
          list[next]?.focus()
        } else if (e.key === 'Tab') onClose()
      }}
      onBlur={e => {
        const to = e.relatedTarget as Node | null
        if (to && (ref.current?.contains(to) || to === trigger.current)) return
        if (to) onClose()
      }}>
      {items.map(it => (
        <button key={it.label} type="button" className="rl-menuitem" role="menuitem" tabIndex={-1} disabled={it.disabled} onClick={it.run}>{it.label}</button>
      ))}
    </div>
  )
}

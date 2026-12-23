import { useId, useMemo, useRef } from 'react'
import type { SolHints } from '../../api/client'
import { paramHint, usableHints, type ParamHint } from '../sol-hints'
import { StreamCombobox } from '../stream/StreamCombobox'
import { Button } from '../../design/primitives'
import { solString } from './solEdits'
import { parseParam, type ParamDrafts, type SolParam } from './solParams'

export const NOT_CURRENT = 'The preview still shows the last valid values'
const secondary = { fontSize: 12, color: 'var(--ink-secondary)' } as const

export interface ParameterInputsProps {
  params: SolParam[]
  drafts: ParamDrafts
  onDrafts(drafts: ParamDrafts): void
  disabled?: boolean
  /** The query the parameters are of, and its type's hints: a parameter compared with a field is offered that field's values. */
  query?: string
  hints?: SolHints
}

/** The values to offer for `text`: those containing it, or all when it is one of them or the default. */
function optionsFor(hint: ParamHint, text: string, byDefault: string) {
  const all = text === byDefault || hint.values.some((v) => v.text === text)
  return hint.values.filter((v) => all || v.text.toLowerCase().includes(text.toLowerCase()))
    .map((v) => ({ value: v.text, hint: `${v.count} of ${hint.of}` }))
}

/** One labelled input per parameter, with its default, what its field holds and what is wrong with the typed value. */
export function ParameterInputs({ params, drafts, onDrafts, disabled = false, query, hints }: ParameterInputsProps) {
  const id = useId()
  const known = useMemo(() => {
    const usable = usableHints(hints)
    return new Map(usable && query ? params.map((p) => [p.name, paramHint(usable, query, p)]) : [])
  }, [params, query, hints])
  const change = (p: SolParam, text: string) => {
    const { [p.name]: _, ...others } = drafts
    // back at the default: it follows the query's default again
    onDrafts(text === String(p.default) ? others : { ...drafts, [p.name]: { type: p.type, text } })
  }

  return (
    <div style={{ display: 'grid', gridTemplateColumns: 'auto minmax(80px, 160px) minmax(0, 1fr)', gap: '6px 10px', alignItems: 'center' }}>
      {params.map((p) => {
        const draft = drafts[p.name]?.type === p.type ? drafts[p.name] : undefined
        const text = draft?.text ?? String(p.default)
        const parsed = draft ? parseParam(p, text) : null
        const problem = parsed && 'problem' in parsed ? parsed.problem : null
        const inputId = `${id}-${p.name}`
        const hint = known.get(p.name) ?? null
        const describedBy = [`${inputId}-default`, ...(hint?.range ? [`${inputId}-range`] : []), ...(problem ? [`${inputId}-problem`] : [])]
        const common = { id: inputId, disabled, 'aria-invalid': problem !== null, 'aria-describedby': describedBy.join(' ') }
        return (
          <div key={p.name} style={{ display: 'contents' }}>
            <label htmlFor={inputId} style={{ fontFamily: 'var(--font-mono)', fontSize: 13, overflowWrap: 'anywhere' }}>{p.name}</label>
            {p.type === 'boolean'
              ? <input {...common} type="checkbox" checked={text === 'true'} style={{ justifySelf: 'start' }}
                  onChange={(e) => change(p, String(e.target.checked))} />
              : <StreamCombobox quiet plain={!hint?.values.length} label={p.name} value={text}
                  onChange={(t) => change(p, t)} onCommit={() => {}}
                  localOptions={(t) => (hint ? optionsFor(hint, t, String(p.default)) : [])}
                  inputProps={{ ...common, type: 'text', className: 'jx-input-box', style: { fontFamily: 'var(--font-mono)', padding: '4px 8px' } }} />}
            <span id={`${inputId}-default`} style={{ ...secondary, overflowWrap: 'anywhere' }}>
              {`default ${p.type === 'string' ? solString(String(p.default)) : p.default}`}
            </span>
            {hint?.range && (
              <span id={`${inputId}-range`} style={{ ...secondary, gridColumn: '2 / -1' }}>{`${hint.range} in recent messages`}</span>
            )}
            {problem && (
              <span id={`${inputId}-problem`} style={{ ...secondary, color: 'var(--signal-error-ink)', gridColumn: '2 / -1' }}>{problem}</span>
            )}
          </div>
        )
      })}
    </div>
  )
}

export interface ParametersPanelProps {
  /** In the order declared, with the defaults the query text has now. */
  params: SolParam[]
  drafts: ParamDrafts
  onDrafts(drafts: ParamDrafts): void
  /** Some value differs from its default. */
  changed: boolean
  /** Some value can't be read: nothing is asked meanwhile. */
  invalid: boolean
  onSetDefaults(): void
  /** Why the changed values can't be written into the query. */
  setDefaultsBlocked: string | null
  query?: string
  hints?: SolHints
}

/** Values for the query's parameters, tried without changing its text. */
export function ParametersPanel({ params, drafts, onDrafts, changed, invalid, onSetDefaults, setDefaultsBlocked, query, hints }: ParametersPanelProps) {
  const id = useId()
  const root = useRef<HTMLDivElement>(null)
  if (params.length === 0) return null

  // The clicked button gets disabled, which would drop the keyboard focus.
  const act = (action: () => void) => () => { action(); root.current?.focus() }

  return (
    <div ref={root} role="group" aria-labelledby={`${id}-title`} tabIndex={-1}
      style={{ border: '1px solid var(--rule)', padding: '8px 12px', display: 'grid', gap: 8, outline: 'none', flex: 'none' }}>
      <div id={`${id}-title`} style={{ fontSize: 13, fontWeight: 600 }}>Parameters</div>
      <ParameterInputs params={params} drafts={drafts} onDrafts={onDrafts} query={query} hints={hints} />
      <div style={{ display: 'flex', flexWrap: 'wrap', gap: 8, alignItems: 'center' }}>
        <Button type="button" size="sm" disabled={!changed || invalid || setDefaultsBlocked !== null}
          title={changed && !invalid ? setDefaultsBlocked ?? undefined : undefined} onClick={act(onSetDefaults)}>Set as default</Button>
        <Button type="button" size="sm" disabled={!changed && !invalid} onClick={act(() => onDrafts({}))}>Reset</Button>
        {/* Always there, so a screen reader hears it appear. */}
        <span role="status" style={secondary}>{invalid ? NOT_CURRENT : ''}</span>
      </div>
    </div>
  )
}

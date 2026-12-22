import { useId, useRef } from 'react'
import { btn } from './buttonStyles'
import { solString } from './solEdits'
import { parseParam, type ParamDrafts, type SolParam } from './solParams'

export const NOT_CURRENT = 'The preview still shows the last valid values'
const secondary = { fontSize: 12, color: 'var(--ink-secondary)' } as const

export interface ParameterInputsProps {
  params: SolParam[]
  drafts: ParamDrafts
  onDrafts(drafts: ParamDrafts): void
  disabled?: boolean
}

/** One labelled input per parameter, with its default and what is wrong with the typed value. */
export function ParameterInputs({ params, drafts, onDrafts, disabled = false }: ParameterInputsProps) {
  const id = useId()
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
        const common = {
          id: inputId, disabled, 'aria-invalid': problem !== null,
          'aria-describedby': problem ? `${inputId}-default ${inputId}-problem` : `${inputId}-default`,
        }
        return (
          <div key={p.name} style={{ display: 'contents' }}>
            <label htmlFor={inputId} style={{ fontFamily: 'var(--font-mono)', fontSize: 13, overflowWrap: 'anywhere' }}>{p.name}</label>
            {p.type === 'boolean'
              ? <input {...common} type="checkbox" checked={text === 'true'} style={{ justifySelf: 'start' }}
                  onChange={(e) => change(p, String(e.target.checked))} />
              : <input {...common} type="text" className="jx-input-box" value={text} autoComplete="off" spellCheck={false}
                  style={{ fontFamily: 'var(--font-mono)', padding: '4px 8px' }} onChange={(e) => change(p, e.target.value)} />}
            <span id={`${inputId}-default`} style={{ ...secondary, overflowWrap: 'anywhere' }}>
              {`default ${p.type === 'string' ? solString(String(p.default)) : p.default}`}
            </span>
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
}

/** Values for the query's parameters, tried without changing its text. */
export function ParametersPanel({ params, drafts, onDrafts, changed, invalid, onSetDefaults, setDefaultsBlocked }: ParametersPanelProps) {
  const id = useId()
  const root = useRef<HTMLDivElement>(null)
  if (params.length === 0) return null

  // The clicked button gets disabled, which would drop the keyboard focus.
  const act = (action: () => void) => () => { action(); root.current?.focus() }

  return (
    <div ref={root} role="group" aria-labelledby={`${id}-title`} tabIndex={-1}
      style={{ border: '1px solid var(--rule)', padding: '8px 12px', display: 'grid', gap: 8, outline: 'none', flex: 'none' }}>
      <div id={`${id}-title`} style={{ fontSize: 13, fontWeight: 600 }}>Parameters</div>
      <ParameterInputs params={params} drafts={drafts} onDrafts={onDrafts} />
      <div style={{ display: 'flex', flexWrap: 'wrap', gap: 8, alignItems: 'center' }}>
        <button type="button" style={btn} disabled={!changed || invalid || setDefaultsBlocked !== null}
          title={changed && !invalid ? setDefaultsBlocked ?? undefined : undefined} onClick={act(onSetDefaults)}>Set as default</button>
        <button type="button" style={btn} disabled={!changed && !invalid} onClick={act(() => onDrafts({}))}>Reset</button>
        {/* Always there, so a screen reader hears it appear. */}
        <span role="status" style={secondary}>{invalid ? NOT_CURRENT : ''}</span>
      </div>
    </div>
  )
}

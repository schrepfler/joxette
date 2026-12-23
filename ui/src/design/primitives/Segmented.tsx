import type { ReactNode } from 'react'

export interface SegmentedOption<T extends string> {
  value: T
  label: ReactNode
  disabled?: boolean
}

/**
 * <Segmented> — one choice out of a few, shown side by side in one frame (a mode, a view, a grouping). Each option is
 * a toggle button with `aria-pressed`, inside a labelled group; the pressed one is filled. Not for navigation (use
 * tabs) and not for more than about five options (use a Select).
 */
export function Segmented<T extends string>({ label, options, value, onChange, showLabel = false, title }: {
  /** The group's accessible name ("Preview data"); shown in front of the options when `showLabel`. */
  label: string
  options: SegmentedOption<T>[]
  value: T
  onChange(value: T): void
  showLabel?: boolean
  /** On the group and every option: why they are disabled. */
  title?: string
}) {
  return (
    <div className="jx-seg" role="group" aria-label={label} title={title}>
      {showLabel && <span className="jx-seg-label" aria-hidden="true">{label}</span>}
      <span className="jx-seg-frame">
        {options.map(o => (
          <button key={o.value} type="button" className="jx-seg-option" aria-pressed={o.value === value} disabled={o.disabled} title={title}
            onClick={() => { if (o.value !== value) onChange(o.value) }}>
            {o.label}
          </button>
        ))}
      </span>
    </div>
  )
}

import ReactJson, { type OnSelectProps } from '@microlink/react-json-view'

interface JsonViewProps {
  src: object
  /** Collapse depth — default 2 */
  collapsed?: number | boolean
  /** Called with the path (keys / indices) and value of a clicked entry. */
  onSelect?: (path: (string | number)[], value: unknown) => void
  /** Use the design tokens (follows dark mode) instead of the fixed light theme. */
  themed?: boolean
}

// Custom base16 theme for a light background.
// Slot→role mapping discovered from the source:
//   base00 → background
//   base02 → object borders, datatype badge bg
//   base04 → objectSize count
//   base07 → OBJECT KEYS + braces  ← must be dark on light bg
//   base08 → NaN
//   base09 → STRINGS + ellipsis
//   base0A → null / regexp
//   base0B → floats
//   base0C → ARRAY indices
//   base0D → expand/collapse icons, dates, functions
//   base0E → booleans + collapse icon
//   base0F → INTEGERS + clipboard icon
const JOXETTE_THEME = {
  base00: '#f3f4f6', // background — surface-sunken
  base01: '#e5e7eb', // slightly elevated surface
  base02: '#d1d5db', // borders / badge backgrounds
  base03: '#9ca3af', // muted text — ink-tertiary
  base04: '#6b7280', // objectSize count — ink-secondary
  base05: '#374151', // default text
  base06: '#1f2937', // light foreground
  base07: '#111827', // KEYS + braces — ink-primary (dark, must contrast light bg)
  base08: '#dc2626', // NaN — signal-error
  base09: '#0369a1', // STRINGS — dark blue, readable on light
  base0A: '#6d28d9', // null / regexp — purple
  base0B: '#15803d', // floats — dark green
  base0C: '#6b7280', // array indices — muted ink
  base0D: '#166DF8', // icons, dates, functions — accent
  base0E: '#7c3aed', // booleans — violet
  base0F: '#0f766e', // INTEGERS — dark teal
}

/** The same slots on design tokens, so the viewer follows dark mode (inline styles accept var()). */
const TOKEN_THEME = {
  base00: 'var(--surface-sunken)',
  base01: 'var(--surface-raised)',
  base02: 'var(--rule-strong)',
  base03: 'var(--ink-tertiary)',
  base04: 'var(--ink-secondary)',
  base05: 'var(--ink-secondary)',
  base06: 'var(--ink-primary)',
  base07: 'var(--ink-primary)',
  base08: 'var(--signal-error)',
  base09: 'var(--chart-cat-1)',
  base0A: 'var(--chart-cat-5)',
  base0B: 'var(--chart-cat-2)',
  base0C: 'var(--ink-tertiary)',
  base0D: 'var(--accent)',
  base0E: 'var(--chart-cat-5)',
  base0F: 'var(--chart-cat-9)',
}

/** Array indices as numbers, object keys as strings (an object key "3" stays a string). */
function typedPath(src: unknown, raw: (string | number)[]): (string | number)[] {
  let node: unknown = src
  return raw.map(seg => {
    const isIndex = Array.isArray(node) && /^\d+$/.test(String(seg))
    const step = isIndex ? Number(seg) : String(seg)
    node = node !== null && typeof node === 'object' ? (node as Record<string | number, unknown>)[step] : undefined
    return step
  })
}

export function JsonView({ src, collapsed = 2, onSelect, themed = false }: JsonViewProps) {
  const handleSelect = onSelect
    ? (s: OnSelectProps) => {
        // The root's own name is already shifted off `namespace`. Segments arrive as strings (sometimes
        // numbers) for arrays and objects alike, so walk `src`: only an index into an array becomes a number.
        const raw = ([...(s.namespace ?? []), s.name] as unknown[])
          .filter((p): p is string | number => (typeof p === 'string' && p !== '') || typeof p === 'number')
        onSelect(typedPath(src, raw), s.value)
      }
    : false
  return (
    <div style={wrap}>
      <ReactJson
        src={src}
        name={null}
        collapsed={collapsed}
        indentWidth={2}
        displayDataTypes={false}
        displayObjectSize={false}
        enableClipboard
        theme={themed ? TOKEN_THEME : JOXETTE_THEME}
        style={{ ...style, background: themed ? 'var(--surface-sunken)' : '#f3f4f6' }}
        onSelect={handleSelect}
      />
    </div>
  )
}

const wrap: React.CSSProperties = {
  borderRadius: 'var(--radius-sm)',
  overflow: 'hidden',
  border: '1px solid var(--rule-strong)',
}

const style: React.CSSProperties = {
  fontFamily: 'var(--font-mono)',
  fontSize: 'var(--type-mono-size)',
  lineHeight: 1.5,
  letterSpacing: 'normal',
  wordSpacing: 'normal',
  fontFeatureSettings: 'normal',
  textRendering: 'auto',
  WebkitFontSmoothing: 'auto',
  padding: '8px 12px',
}

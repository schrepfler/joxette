/**
 * Shared colour assignment for SOL tags — used by the editor token decorations,
 * the examples pane span overlays, and the sequence model panel, so a tag is
 * the same colour everywhere (Motif-style: `home_page` blue in the query is
 * blue in the results).
 */

import { interpolateRgb } from 'd3-interpolate'
import { patternLabels, patternTags } from './sol-editor/solEdits'

export interface SolTagColor {
  /** Saturated colour: span label background, editor underline. */
  strong: string
  /** Light wash: covered chip background, editor token background. For a light page: draw {@link washOn} or {@link washCss}. */
  wash: string
}

/** Palette assigned to user tags in pattern order. */
export const SOL_TAG_PALETTE: SolTagColor[] = [
  { strong: '#3f6fa8', wash: '#dde8f4' },   // blue
  { strong: '#c25151', wash: '#f6dede' },   // red
  { strong: '#8a5ba6', wash: '#ebe0f2' },   // purple
  { strong: '#2e8b74', wash: '#d8efe8' },   // teal
  { strong: '#c08a2d', wash: '#f5e9d4' },   // amber
  { strong: '#b5497e', wash: '#f3dcea' },   // pink
  { strong: '#587b2e', wash: '#e4eed6' },   // olive
  { strong: '#3d8ca6', wash: '#dcedf3' },   // cyan
]

/** Neutral colour for implicit regions: Prefix, Suffix, unnamed gaps. */
export const SOL_NEUTRAL: SolTagColor = { strong: '#9a938b', wash: '#ece9e5' }
/** Suffix events (after a tag) in the paths charts: lighter than prefix events, darker than gaps. */
export const SOL_SUFFIX_GREY = '#c9c3bc'

/** `--surface-paper` in the dark theme. */
const DARK_PAPER = '#111827'
const darkMixes = new Map<string, string>()
/** `share` of the colour over dark paper; kept, since the canvases ask for every chip they draw. */
function onDark(colour: string, share: number): string {
  const key = `${colour}|${share}`
  let mix = darkMixes.get(key)
  if (mix === undefined) darkMixes.set(key, mix = interpolateRgb(DARK_PAPER, colour)(share))
  return mix
}

/** The wash for a canvas on a light or dark page: as quiet against dark paper as the light one is against white. */
export const washOn = (c: SolTagColor, dark: boolean): string => dark ? onDark(c.strong, 0.35) : c.wash
/** The wash as CSS, which follows the theme's `color-scheme`. */
export const washCss = (c: SolTagColor): string => `light-dark(${c.wash}, ${washOn(c, true)})`

/** {@link SOL_SUFFIX_GREY} for the page: between a prefix event and a gap in both themes. */
export const suffixGrey = (dark: boolean): string => dark ? onDark(SOL_NEUTRAL.strong, 0.65) : SOL_SUFFIX_GREY
export const SUFFIX_GREY_CSS = `light-dark(${SOL_SUFFIX_GREY}, ${suffixGrey(true)})`

const IMPLICIT = new Set(['PREFIX', 'SUFFIX', 'SEQ', 'MATCHED'])

/**
 * Assigns palette colours to user tags in the given order; implicit tags get
 * the neutral colour. Order should be pattern order (backend model order, or
 * {@link extractPatternTags} before a result exists).
 */
export function buildTagColors(orderedTags: string[]): Record<string, SolTagColor> {
  const colors: Record<string, SolTagColor> = {}
  let i = 0
  for (const tag of orderedTags) {
    if (colors[tag]) continue
    colors[tag] = IMPLICIT.has(tag) ? SOL_NEUTRAL : SOL_TAG_PALETTE[i++ % SOL_TAG_PALETTE.length]
  }
  colors['PREFIX'] ??= SOL_NEUTRAL
  colors['SUFFIX'] ??= SOL_NEUTRAL
  return colors
}

/**
 * Resolves the tag order to feed {@link buildTagColors}: prefers the
 * authoritative order from an already-executed result's own tag names, so a
 * displayed result's colours stay correct even if the query text is edited
 * afterward without re-running. Falls back to a client-side parse of the
 * query text when there is no result yet (or the result has no user tags).
 */
export function resolveTagOrder(query: string, resultTagNames: string[] | undefined): string[] {
  if (resultTagNames && resultTagNames.length > 0) return resultTagNames
  return extractPatternTags(query)
}

/**
 * Client-side extraction of the taggable element names from the main MATCH
 * clause, in pattern order, then the tags of every other one — used to colour
 * editor tokens before the first run.
 * `Tag(event)` yields the tag name; a bare event name yields itself, without its
 * quotes (the engine auto-tags bare single-event elements); wildcards and untagged
 * alternations yield nothing.
 */
export function extractPatternTags(query: string): string[] {
  return [...new Set([...patternLabels(query), ...patternTags(query)])]
}

import type { SolGroupRow, SolGroupsResult, SolPlaceholderType, SolRecipe, SolRecordedEvent, SolSequenceExample, SolSunburstNode } from '../../api/client'

import { PLACEHOLDER } from './solRecipes'

/** The recorded/source/offset/field fields every example literal needs; all empty. Wrap the literal in `withWholePiece`. */
export const EXAMPLE_EXTRAS: Pick<
  SolSequenceExample,
  'recorded' | 'recordedTruncated' | 'sources' | 'offsetsMs' | 'pathNodes' | 'recordedPathNodes' | 'recordedKept'
  | 'fields' | 'piecesCut' | 'occurrences'
> = {
  recorded: [], recordedTruncated: false, sources: [], offsetsMs: [], pathNodes: [], recordedPathNodes: [],
  recordedKept: [], fields: {}, piecesCut: 0, occurrences: [],
}

/** `example` with `pieces` defaulting to one piece over its final `events` (an unsplit example). */
export function withWholePiece(
  example: Omit<SolSequenceExample, 'pieces'> & Partial<Pick<SolSequenceExample, 'pieces'>>,
): SolSequenceExample {
  return { ...example, pieces: example.pieces ?? [{ from: 0, to: example.events.length, fields: {} }] }
}

export function recordedOf(names: string[], t0 = '2026-01-01T00:00:00Z', stepMs = 1000): SolRecordedEvent[] {
  const base = Date.parse(t0)
  return names.map((event, i) => ({
    event, ts: new Date(base + i * stepMs).toISOString(), topic: 't', partition: 0, offset: i,
  }))
}

export function sunburstNode(partial: Partial<SolSunburstNode> = {}): SolSunburstNode {
  return {
    id: 0, name: '', kind: 'root', element: null, count: 0, originalMsSum: 0, replayedMsSum: null,
    reaches: {}, children: [], ...partial,
  }
}

export const EMPTY_SUNBURST: { replayed: SolSunburstNode; recorded: SolSunburstNode } = {
  replayed: sunburstNode({ replayedMsSum: 0 }),
  recorded: sunburstNode(),
}

export function groupRow(value: SolGroupRow['value'], units: number, over: Partial<SolGroupRow> = {}): SolGroupRow {
  return {
    value, units, matched: 0, medianOriginalMs: 0, medianReplayedMs: 0, measureCount: 0, sum: null, average: null, ...over,
  }
}

/** A `sol-groups` answer of 500 of 12,340 sequences grouped by `plan`. */
export function groupsResult(over: Partial<SolGroupsResult> = {}): SolGroupsResult {
  return {
    unit: 'sequence', hasMatch: true, matchedFilterSkipped: false, restored: 0, unitLimitReached: false, scanned: 500, entityTotal: 12340, empty: 0, remaining: 500, hasMore: true,
    fields: [{ name: 'plan', kind: 'text' }, { name: 'amount', kind: 'number' }], groupBy: 'plan', measure: null,
    all: groupRow(null, 500, { matched: 210, medianOriginalMs: 7_800_000, medianReplayedMs: 185_000 }),
    groups: [
      groupRow('pro', 310, { matched: 170, medianOriginalMs: 6_480_000, medianReplayedMs: 171_000 }),
      groupRow('free', 170, { matched: 36, medianOriginalMs: 10_920_000, medianReplayedMs: 250_000 }),
      groupRow(null, 20, { medianOriginalMs: 12_000, medianReplayedMs: 12_000 }),
    ],
    other: null, otherValues: 0, ...over,
  }
}

/**
 * Stubs the 2D context and records the texts of each canvas's last draw with the alpha they were drawn at, in order.
 * Needs a DOM; `vi.restoreAllMocks()` does not undo it, so call `restore`.
 */
export function recordCanvasText(): { texts(): [string, number][]; restore(): void } {
  const logs = new Map<HTMLCanvasElement, [string, number][]>()
  const contexts = new Map<HTMLCanvasElement, unknown>()
  const original = HTMLCanvasElement.prototype.getContext
  HTMLCanvasElement.prototype.getContext = function (this: HTMLCanvasElement) {
    if (!contexts.has(this)) {
      const log: [string, number][] = []
      logs.set(this, log)
      const state: Record<string, unknown> = {
        globalAlpha: 1,
        measureText: () => ({ width: 0 }),
        fillText: (text: string) => { log.push([text, state.globalAlpha as number]) },
        // each draw starts by clearing or filling from the origin
        clearRect: () => { log.length = 0 },
        fillRect: (x: number, y: number) => { if (x === 0 && y === 0) log.length = 0 },
      }
      contexts.set(this, new Proxy(state, { get: (t, k) => (k in t ? t[k as string] : () => {}) }))
    }
    return contexts.get(this)
  } as unknown as HTMLCanvasElement['getContext']
  return {
    texts: () => [...logs].filter(([c]) => c.isConnected).flatMap(([, log]) => log),
    restore: () => { HTMLCanvasElement.prototype.getContext = original },
  }
}

/** A recipe as the server lists it: its placeholders parsed from the template. */
export function recipe(id: string, name: string, template: string, appliesTo: string[], builtIn = false): SolRecipe {
  const found = new Map<string, SolPlaceholderType>()
  for (const [, blank, type] of template.matchAll(PLACEHOLDER)) if (!found.has(blank)) found.set(blank, type as SolPlaceholderType)
  return { id, name, template, appliesTo, placeholders: [...found].map(([n, type]) => ({ name: n, type })), builtIn }
}

export const savedRecipe = (id: string, name: string, template: string, appliesTo: string[] = ['tag']): SolRecipe =>
  recipe(id, name, template, appliesTo)

/** The server's built-ins (BuiltInRecipes.java). */
export const builtInRecipes = (): SolRecipe[] => [
  recipe('builtin-keep-where', 'Keep only entities where…',
    'filter {{target:tag}}[0].{{field:field}} {{is:operator}} {{value:value}}', ['tag'], true),
  recipe('builtin-start-at', 'Start at this step', 'replace before({{target:tag}}) with null', ['tag'], true),
  recipe('builtin-stop-after', 'Stop after this step', 'replace after({{target:tag}}) with null', ['tag'], true),
  recipe('builtin-duration', 'Keep only slow or fast matches…',
    'filter duration({{from:tag}}, {{target:tag}}) {{is:operator}} {{limit:duration}}', ['tag'], true),
  recipe('builtin-remove-repeats', 'Remove repeats of this event', 'collapse {{event:event}}', ['chip'], true),
]

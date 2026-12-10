import type { PreviewRequestBody, SuppliedMessage } from '../api/ruleEditor'

/** Spec 7.1 data modes. */
export type PreviewMode =
  | { data: 'latest' }
  | { data: 'window'; from: number; to: number }
  | { data: 'message'; message: SuppliedMessage }

export const LATEST_SAMPLE = 500
export const WINDOW_SAMPLE = 2000
export const PREVIEW_DEBOUNCE_MS = 400

/** What a sample depends on: a new spec samples again; the same spec reuses its `sampleId`. */
export function sampleSpec(mode: PreviewMode): string {
  switch (mode.data) {
    case 'latest': return `latest:${LATEST_SAMPLE}`
    case 'window': return `window:${mode.from}:${mode.to}:${WINDOW_SAMPLE}`
    case 'message': return `message:${JSON.stringify(mode.message)}`
  }
}

/**
 * The preview body for one draft. `sampleId` is exclusive with `from`/`to`/`sample`/`spread` and `messages` (the server
 * answers 400 otherwise): a known sample is re-evaluated by id; a supplied message ignores it and compares nothing.
 */
export function buildPreviewRequest(candidate: Partial<PreviewRequestBody>, mode: PreviewMode, sampleId: string | null,
  suggest?: PreviewRequestBody['suggest']): PreviewRequestBody {
  const withSuggest = suggest ? { suggest } : {}
  if (mode.data === 'message') return { ...candidate, ...withSuggest, messages: [mode.message] }
  const base: PreviewRequestBody = { ...candidate, compare: true, ...withSuggest }
  if (sampleId) return { ...base, sampleId }
  if (mode.data === 'latest') return { ...base, sample: LATEST_SAMPLE, spread: 'newest' }
  return { ...base, from: new Date(mode.from).toISOString(), to: new Date(mode.to).toISOString(), sample: WINDOW_SAMPLE, spread: 'even' }
}

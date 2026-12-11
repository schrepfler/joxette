import type { PreviewRequestBody, SuppliedMessage } from '../api/ruleEditor'

/** Spec 7.1 data modes. */
export type PreviewMode =
  | { data: 'latest' }
  | { data: 'window'; from: number; to: number }
  | { data: 'message'; message: SuppliedMessage }

export const LATEST_SAMPLE = 500
export const WINDOW_SAMPLE = 2000
export const PREVIEW_DEBOUNCE_MS = 400

/** Spec of a supplied message by object identity: a message of up to 1 MiB isn't stringified and hashed every render. */
const messageSpecs = new WeakMap<SuppliedMessage, string>()

/** What a sample depends on: a new spec samples again; the same spec reuses its `sampleId`. */
export function sampleSpec(mode: PreviewMode): string {
  switch (mode.data) {
    case 'latest': return `latest:${LATEST_SAMPLE}`
    case 'window': return `window:${mode.from}:${mode.to}:${WINDOW_SAMPLE}`
    case 'message': {
      let spec = messageSpecs.get(mode.message)
      if (spec === undefined) {
        spec = `message:${hash53(JSON.stringify(mode.message))}`
        messageSpecs.set(mode.message, spec)
      }
      return spec
    }
  }
}

/** cyrb53: a 53-bit string hash, so a supplied message (up to 1 MiB) doesn't become part of every query key. */
function hash53(text: string): string {
  let h1 = 0xdeadbeef
  let h2 = 0x41c6ce57
  for (let i = 0; i < text.length; i++) {
    const c = text.charCodeAt(i)
    h1 = Math.imul(h1 ^ c, 2654435761)
    h2 = Math.imul(h2 ^ c, 1597334677)
  }
  h1 = Math.imul(h1 ^ (h1 >>> 16), 2246822507) ^ Math.imul(h2 ^ (h2 >>> 13), 3266489909)
  h2 = Math.imul(h2 ^ (h2 >>> 16), 2246822507) ^ Math.imul(h1 ^ (h1 >>> 13), 3266489909)
  return (4294967296 * (2097151 & h2) + (h1 >>> 0)).toString(36)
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

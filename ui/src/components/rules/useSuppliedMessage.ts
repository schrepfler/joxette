import { useMemo } from 'react'
import { useRouterState } from '@tanstack/react-router'
import type { PeekMessage } from '../../api/client'
import type { SuppliedMessage } from '../../api/ruleEditor'
import { decodePeekedValue } from '../../lib/rulePaths'

/** Router state key of a message handed over from the broker page (namespaced: the router keeps its own keys there). */
export const HANDOVER_STATE_KEY = 'joxetteMessage'

/** The preview's cap on a supplied message's value (`IndexPreviewService.MAX_VALUE_CHARS`, UTF-16 units on both sides). */
export const MAX_SUPPLIED_VALUE_CHARS = 1 << 20

interface HandedOver { key?: string | null; value?: string; valueEncoding?: 'utf8' | 'base64'; headers?: { key: string; value: string }[] }

/**
 * The peeked message as router state: history state only, never the URL (message contents must not end up in links,
 * logs or the history's URLs). A reload keeps the URL's `data=message` but the state may be gone.
 */
export function handoverState(m: PeekMessage): Record<string, HandedOver> {
  return { [HANDOVER_STATE_KEY]: { key: m.key, value: m.value, valueEncoding: m.valueEncoding, headers: m.headers } }
}

/** Whether the value the preview would receive exceeds its supplied-message cap (a binary value is sent without one). */
export function handoverTooLarge(m: PeekMessage): boolean {
  const v = decodePeekedValue(m.value, m.valueEncoding).value
  return v != null && v.length > MAX_SUPPLIED_VALUE_CHARS
}

/** Spec 3.3: a peeked message as the preview's supplied message (base64 decoded when UTF-8; binary values omitted). */
export function suppliedFromState(state: unknown): { message: SuppliedMessage | null; binary: boolean } {
  const s = state && typeof state === 'object' ? (state as Record<string, unknown>)[HANDOVER_STATE_KEY] as HandedOver | undefined : undefined
  if (!s || typeof s !== 'object') return { message: null, binary: false }
  const decoded = s.value == null ? { value: null, binary: false } : decodePeekedValue(s.value, s.valueEncoding ?? 'utf8')
  return {
    message: { key: s.key ?? null, value: decoded.value, headers: (s.headers ?? []).map(h => ({ key: h.key, value: h.value })) },
    binary: decoded.binary,
  }
}

/**
 * The message handed over to this editor page, if the router state still has it. Memoised on the handed-over object, not
 * the whole state: in-place URL writes give the state new router keys but keep that object (decoded once, and the
 * preview's spec of it is cached by identity).
 */
export function useSuppliedMessage(): { message: SuppliedMessage | null; binary: boolean } {
  const handed = useRouterState({
    select: s => (s.location.state as unknown as Record<string, unknown> | undefined)?.[HANDOVER_STATE_KEY],
  })
  return useMemo(() => suppliedFromState(handed === undefined ? undefined : { [HANDOVER_STATE_KEY]: handed }), [handed])
}

/**
 * Where the retired playground URL sends its visitor (spec 3.3): the topic's tagging editor, passing a handed-over
 * message on. History entries made before P2 hold the playground's un-namespaced `{key, value, valueEncoding,
 * headers}`; their `key` is the router's own history key (it overwrites the message's), so it is dropped.
 */
export function playgroundRedirect(topic: string, state: unknown): { href: string; state: Record<string, HandedOver> } {
  const s = (state && typeof state === 'object' ? state : {}) as Record<string, unknown>
  const legacy = typeof s.value === 'string'
    ? { key: null, value: s.value, valueEncoding: s.valueEncoding === 'base64' ? 'base64' as const : 'utf8' as const,
        headers: Array.isArray(s.headers) ? s.headers as { key: string; value: string }[] : [] }
    : undefined
  const handed = (s[HANDOVER_STATE_KEY] as HandedOver | undefined) ?? legacy
  const href = `/topics/${encodeURIComponent(topic)}/tagging`
  return handed ? { href: `${href}?data=message`, state: { [HANDOVER_STATE_KEY]: handed } } : { href, state: {} }
}

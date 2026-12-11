import type { useRouter } from '@tanstack/react-router'

type AppRouter = ReturnType<typeof useRouter>

/**
 * Replaces the current history entry with `href` without the router's scroll reset. A bare
 * `router.history.replace` is treated as a navigation and scrolls the page to the top, which jumps the
 * page away from an inline timeline mid-gesture.
 *
 * `router.navigate({ href, resetScroll: false })` would do it publicly, but it re-parses and re-serialises
 * the search string (JSON-normalising repeated and number-like params), and these writers own the raw
 * string byte-for-byte. So the raw history write stays, and the router's own one-shot "reset scroll on the
 * next render" flag (what `resetScroll: false` sets in commitLocation) is cleared just before it; the
 * router sets it back after that render.
 *
 * The entry keeps its history state: it is the same page, and state can carry what must not be in the URL (a message
 * handed over to a rule editor, spec 3.3). The history assigns the entry a fresh key and keeps its index.
 */
export function replaceUrlInPlace(router: AppRouter, href: string): void {
  // Only for a write onto a page that is already shown: a write that lands while a real navigation is still
  // loading (the window sync stamping ?from=&to= onto the new page) must leave that navigation's reset alone.
  const settled = router.state.status === 'idle' && router.state.resolvedLocation?.pathname === router.history.location.pathname
  if (settled) router._scroll.n = false
  router.history.replace(href, router.history.location.state)
}

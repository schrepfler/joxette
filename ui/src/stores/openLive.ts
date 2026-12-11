import { DEFAULT_SPAN_MS, goLive, parseWindowSearch, URL_SPAN_BOUNDS } from './timeWindow'

/**
 * A route's `beforeLoad`: entering the page (e.g. opening a topic) without `?from=&to=` in the link starts it live on the
 * default span, instead of inheriting whatever window an earlier page left pinned. A window in the link (shared,
 * bookmarked, Back) wins; staying on the page (search changes, panning) and preloads change nothing.
 *
 * It has to be decided here, on the location as navigated: once the page renders, TimeWindowUrlSync has already
 * stamped the pinned window onto the new URL.
 */
export function openLive({ cause, location }: { cause: 'preload' | 'enter' | 'stay'; location: { searchStr: string } }): void {
  if (cause !== 'enter' || parseWindowSearch(location.searchStr)) return
  goLive(DEFAULT_SPAN_MS, URL_SPAN_BOUNDS)
}

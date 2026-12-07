import { Store } from '@tanstack/store'
import { useSyncExternalStore } from 'react'
import type { View } from '../components/stream/streamLayout'

/** The timeline's Back history, shared by every panel on the page (they share one window). */
export const streamViewHistory = new Store<{ views: View[] }>({ views: [] })

export const pushView = (v: View) => streamViewHistory.setState(s => ({ views: [...s.views.slice(-49), v] }))

export function popView(): View | undefined {
  const last = streamViewHistory.state.views.at(-1)
  if (last) streamViewHistory.setState(s => ({ views: s.views.slice(0, -1) }))
  return last
}

export const clearViewHistory = () => streamViewHistory.setState(() => ({ views: [] }))

export function useCanGoBack(): boolean {
  return useSyncExternalStore(
    cb => streamViewHistory.subscribe(cb).unsubscribe,
    () => streamViewHistory.state.views.length > 0,
  )
}

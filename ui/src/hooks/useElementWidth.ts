import { useLayoutEffect, useState, type RefObject } from 'react'

/**
 * Content width of an element in px, tracked with a ResizeObserver. Null until it has been measured:
 * the first read happens in a layout effect, before paint, so callers can hold off work (requests sized
 * by the width) until then instead of starting it at a placeholder width.
 */
export function useElementWidth(ref: RefObject<HTMLElement | null>): number | null {
  const [width, setWidth] = useState<number | null>(null)
  useLayoutEffect(() => {
    const el = ref.current
    if (!el) return
    setWidth(el.clientWidth)
    const ro = new ResizeObserver(entries => setWidth(Math.round(entries[0].contentRect.width)))
    ro.observe(el)
    return () => ro.disconnect()
  }, [ref])
  return width
}

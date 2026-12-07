import { useSyncExternalStore, type CSSProperties, type ReactNode } from 'react'
import { useRouter } from '@tanstack/react-router'

/**
 * A link to `path` that carries the current URL search (the timeline's `p0.*` panel params and the shared
 * `from`/`to` window), read raw from the history so nothing is normalised on the way.
 */
export function OpenFullPageLink({ path, children, style, ...rest }: {
  path: string
  children: ReactNode
  style?: CSSProperties
  'data-testid'?: string
  'aria-label'?: string
}) {
  const router = useRouter()
  const search = useSyncExternalStore(cb => router.history.subscribe(cb), () => router.history.location.search)
  const href = `${path}${search}`
  return (
    <a
      href={href}
      style={style}
      {...rest}
      onClick={e => {
        if (e.defaultPrevented || e.button !== 0 || e.metaKey || e.ctrlKey || e.shiftKey || e.altKey) return
        e.preventDefault()
        router.history.push(href)
      }}
    >
      {children}
    </a>
  )
}

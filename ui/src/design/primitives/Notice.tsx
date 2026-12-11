import type { ReactNode } from 'react'

export type NoticeTone = 'info' | 'success' | 'warn' | 'error'

/**
 * <Notice> — a full-width message about the page's state: a tinted surface with a coloured left edge per tone. Info for
 * context ("the metadata index is off"), success for a finished action, warn for something to review, error for a
 * failure (pair it with a way out, e.g. Retry, in `action`). `role` is the caller's: `alert` for errors that just
 * happened, `status` for progress; none for standing context.
 */
export function Notice({ tone = 'info', children, action, onDismiss, role, className }: {
  tone?: NoticeTone
  children: ReactNode
  /** A control at the end (a Retry button). */
  action?: ReactNode
  onDismiss?(): void
  role?: 'status' | 'alert'
  className?: string
}) {
  return (
    <div className={['jx-notice', `jx-notice-${tone}`, className].filter(Boolean).join(' ')} role={role}>
      <div className="jx-notice-body">{children}</div>
      {action}
      {onDismiss && <button type="button" className="jx-notice-dismiss" aria-label="Dismiss" onClick={onDismiss}>×</button>}
    </div>
  )
}

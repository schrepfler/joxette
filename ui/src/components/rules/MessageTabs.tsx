import { useId, useRef, type KeyboardEvent, type ReactNode } from 'react'
import type { MessageView } from '../../lib/previewModel'
import './rules.css'

/** The messages tab's id; every other tab is a message's `<partition>:<offset>`. */
export const MESSAGES_TAB = 'messages'
/** At most this many message tabs stay open: opening another closes the oldest one that isn't shown. */
export const MAX_MESSAGE_TABS = 10

/**
 * Opens `view` as a tab (or keeps its place when it is already open), at most {@link MAX_MESSAGE_TABS}: the oldest tab
 * other than `shown` goes first.
 */
export function openTab(tabs: MessageView[], view: MessageView, shown: string): MessageView[] {
  const at = tabs.findIndex(t => t.key === view.key)
  if (at >= 0) return tabs.map((t, i) => (i === at ? view : t))
  const next = [...tabs, view]
  while (next.length > MAX_MESSAGE_TABS) {
    const drop = next.findIndex(t => t.key !== shown && t.key !== view.key)
    next.splice(drop, 1)
  }
  return next
}

/** The tab to show after closing `key`: its right neighbour, else its left one, else the messages. */
export function afterClose(tabs: MessageView[], key: string, shown: string): string {
  if (key !== shown) return shown
  const at = tabs.findIndex(t => t.key === key)
  const rest = tabs.filter(t => t.key !== key)
  return rest[at]?.key ?? rest[at - 1]?.key ?? MESSAGES_TAB
}

/**
 * The preview's lower half as tabs: the messages (tables) first, then one closable tab per opened message
 * (`partition:offset`). Arrow keys, Home and End move between tabs (ARIA tabs pattern); Delete closes the shown one.
 */
export function MessageTabs({ messagesLabel, tabs, shown, closable, onShow, onClose, children, renderMessage }: {
  messagesLabel: string
  tabs: MessageView[]
  shown: string
  /** Whether a message tab has a close button (the supplied message's tab has none). */
  closable(key: string): boolean
  onShow(key: string): void
  onClose(key: string): void
  /** The messages tab's content. */
  children: ReactNode
  renderMessage(view: MessageView): ReactNode
}) {
  const ids = useId()
  const keys = [MESSAGES_TAB, ...tabs.map(t => t.key)]
  const refs = useRef<Record<string, HTMLButtonElement | null>>({})
  const onKey = (e: KeyboardEvent) => {
    if (e.key === 'Delete' && shown !== MESSAGES_TAB && closable(shown)) {
      e.preventDefault()
      onClose(shown)
      return
    }
    const at = keys.indexOf(shown)
    const to = e.key === 'ArrowRight' ? (at + 1) % keys.length : e.key === 'ArrowLeft' ? (at - 1 + keys.length) % keys.length
      : e.key === 'Home' ? 0 : e.key === 'End' ? keys.length - 1 : -1
    if (to < 0) return
    e.preventDefault()
    onShow(keys[to])
    refs.current[keys[to]]?.focus()
  }
  const view = tabs.find(t => t.key === shown) ?? null
  const panelOf = (key: string) => `${ids}-panel-${key}`
  const tabOf = (key: string) => `${ids}-tab-${key}`
  return (
    <div className="re-tabs">
      <div className="re-tablist" role="tablist" aria-label="Preview messages" onKeyDown={onKey}>
        {keys.map(key => {
          const t = tabs.find(x => x.key === key)
          return (
            <span key={key} className="re-tab" data-selected={shown === key}>
              <button type="button" role="tab" id={tabOf(key)} aria-controls={panelOf(key)} aria-selected={shown === key}
                tabIndex={shown === key ? 0 : -1} ref={el => { refs.current[key] = el }} onClick={() => onShow(key)}
                title={t ? `${t.result.timestamp}${t.messageType ? ` · ${t.messageType}` : ''}` : undefined}>
                {key === MESSAGES_TAB ? messagesLabel : key}
              </button>
              {key !== MESSAGES_TAB && closable(key) && (
                <button type="button" className="re-tab-close" aria-label={`Close message ${key}`} tabIndex={-1}
                  onClick={() => onClose(key)}>×</button>
              )}
            </span>
          )
        })}
      </div>
      <div role="tabpanel" id={panelOf(view ? view.key : MESSAGES_TAB)} aria-labelledby={tabOf(view ? view.key : MESSAGES_TAB)}>
        {view ? renderMessage(view) : children}
      </div>
    </div>
  )
}

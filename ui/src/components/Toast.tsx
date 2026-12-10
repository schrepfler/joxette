import { Button } from '../design/primitives'
import { createContext, useCallback, useContext, useEffect, useState } from 'react'

interface ToastItem {
  id: number
  message: string
  type: 'success' | 'error' | 'info'
  action?: { label: string; onClick(): void }
}

interface ToastContextValue {
  toasts: ToastItem[]
  addToast: (message: string, type?: ToastItem['type'], action?: ToastItem['action']) => void
}

const ToastContext = createContext<ToastContextValue>({
  toasts: [],
  addToast: () => {},
})

let nextId = 0

const toastStyles: Record<ToastItem['type'], React.CSSProperties> = {
  success: {
    background: 'var(--surface-paper)',
    color: 'var(--signal-live-ink)',
    border: '1px solid var(--signal-live)',
    borderLeft: '3px solid var(--signal-live)',
  },
  error: {
    background: 'var(--surface-paper)',
    color: 'var(--signal-error-ink)',
    border: '1px solid var(--signal-error)',
    borderLeft: '3px solid var(--signal-error)',
  },
  info: {
    background: 'var(--surface-paper)',
    color: 'var(--ink-primary)',
    border: '1px solid var(--rule-strong)',
    borderLeft: '3px solid var(--accent)',
  },
}

/** One toast. Its timer runs only while focus is outside it, so a keyboard user can reach the action. */
function ToastView({ toast: t, onDismiss }: { toast: ToastItem; onDismiss(id: number): void }) {
  const { action } = t
  const [held, setHeld] = useState(false)
  useEffect(() => {
    if (held) return
    const timer = setTimeout(() => onDismiss(t.id), action ? 8000 : 3500)
    return () => clearTimeout(timer)
  }, [held, t.id, action, onDismiss])
  return (
    <div
      role={t.type === 'error' ? 'alert' : 'status'}
      aria-live={t.type === 'error' ? 'assertive' : 'polite'}
      onFocus={() => setHeld(true)}
      onBlur={(e) => { if (!e.currentTarget.contains(e.relatedTarget as Node | null)) setHeld(false) }}
      style={{
        ...toastStyles[t.type],
        padding: '10px 16px',
        borderRadius: 'var(--radius-sm)',
        boxShadow: 'var(--shadow-xl)',
        fontFamily: 'var(--font-body)',
        fontSize: 'var(--type-body-sm-size)',
        fontWeight: 500,
        maxWidth: 360,
      }}
    >
      {t.message}
      {action && (
        <Button
          type="button"
          size="sm"
          style={{ marginLeft: 12 }}
          onClick={() => {
            action.onClick()
            onDismiss(t.id)
          }}
        >
          {action.label}
        </Button>
      )}
    </div>
  )
}

export function ToastProvider({ children }: { children: React.ReactNode }) {
  const [toasts, setToasts] = useState<ToastItem[]>([])

  const dismiss = useCallback((id: number) => setToasts((prev) => prev.filter((t) => t.id !== id)), [])
  const addToast = useCallback((message: string, type: ToastItem['type'] = 'info', action?: ToastItem['action']) => {
    const id = ++nextId
    setToasts((prev) => [...prev, { id, message, type, action }])
  }, [])

  return (
    <ToastContext.Provider value={{ toasts, addToast }}>
      {children}
      <div
        aria-live="polite"
        aria-atomic="false"
        style={{
          position: 'fixed',
          bottom: 24,
          right: 24,
          display: 'flex',
          flexDirection: 'column',
          gap: 8,
          zIndex: 2000,
        }}
      >
        {toasts.map((t) => (
          <ToastView key={t.id} toast={t} onDismiss={dismiss} />
        ))}
      </div>
    </ToastContext.Provider>
  )
}

export function useToast() {
  return useContext(ToastContext)
}

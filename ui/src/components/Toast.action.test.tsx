// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from 'vitest'
import { act, cleanup, fireEvent, render, screen } from '@testing-library/react'
import { ToastProvider, useToast } from './Toast'

function Trigger({ onClick }: { onClick(): void }) {
  const { addToast } = useToast()
  return <button type="button" onClick={() => addToast('Source added', 'success', { label: 'Open matcher editor', onClick })}>go</button>
}

afterEach(() => cleanup())

describe('toast action', () => {
  it('shows the action, runs it and closes the toast', () => {
    const onClick = vi.fn()
    render(<ToastProvider><Trigger onClick={onClick} /></ToastProvider>)
    fireEvent.click(screen.getByRole('button', { name: 'go' }))
    fireEvent.click(screen.getByRole('button', { name: 'Open matcher editor' }))
    expect(onClick).toHaveBeenCalled()
    expect(screen.queryByText('Source added')).toBeNull()
  })
})

describe('toast timing', () => {
  it('stays while focus is inside it, then dismisses after blur', () => {
    vi.useFakeTimers()
    try {
      render(<ToastProvider><Trigger onClick={() => {}} /></ToastProvider>)
      fireEvent.click(screen.getByRole('button', { name: 'go' }))
      const action = screen.getByRole('button', { name: 'Open matcher editor' })
      fireEvent.focus(action)
      act(() => { vi.advanceTimersByTime(20000) })
      expect(screen.queryByText('Source added')).not.toBeNull()
      fireEvent.blur(action)
      act(() => { vi.advanceTimersByTime(8001) })
      expect(screen.queryByText('Source added')).toBeNull()
    } finally {
      vi.useRealTimers()
    }
  })
})

// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from 'vitest'
import { cleanup, fireEvent, render, screen } from '@testing-library/react'
import { SaveSummaryDialog } from './SaveSummaryDialog'
import { VersionConflictDialog } from './VersionConflictDialog'

afterEach(() => cleanup())

describe('SaveSummaryDialog', () => {
  it('shows the summary and saves', () => {
    const onSave = vi.fn()
    render(<SaveSummaryDialog title="Save 3 matchers for fixture?" compareDetail="20 changed · 5 gained · 2 lost"
      lines={['They apply to messages recorded from now on.', '27 of the 2,000 previewed messages would get a different fixture id than the one stored']}
      waiting={false} previewFailed={false} saving={false} onCancel={() => {}} onSave={onSave} />)
    expect(screen.getByRole('dialog', { name: 'Save 3 matchers for fixture?' })).toBeTruthy()
    expect(screen.getByText('20 changed · 5 gained · 2 lost')).toBeTruthy()
    fireEvent.click(screen.getByRole('button', { name: 'Save' }))
    expect(onSave).toHaveBeenCalled()
  })

  it('says it is waiting for the preview of this draft, and when the latest one failed', () => {
    render(<SaveSummaryDialog title="t" lines={[]} compareDetail={null} waiting previewFailed saving={false}
      onCancel={() => {}} onSave={() => {}} />)
    expect(screen.getByRole('status').textContent).toBe('Waiting for the preview of this draft…')
    expect((screen.getByRole('button', { name: 'Save' }) as HTMLButtonElement).disabled).toBe(true)
    expect(screen.getByText(/The latest preview failed/)).toBeTruthy()
  })

  it('a failed preview still lets you save; no lines renders no list', () => {
    render(<SaveSummaryDialog title="t" lines={[]} compareDetail={null} waiting={false} previewFailed saving={false}
      onCancel={() => {}} onSave={() => {}} />)
    expect((screen.getByRole('button', { name: 'Save' }) as HTMLButtonElement).disabled).toBe(false)
    expect(screen.queryByRole('list')).toBeNull()
  })

  it('cancels with the button and Escape', () => {
    const onCancel = vi.fn()
    render(<SaveSummaryDialog title="t" lines={[]} compareDetail={null} waiting={false} previewFailed={false} saving={false}
      onCancel={onCancel} onSave={() => {}} />)
    fireEvent.click(screen.getByRole('button', { name: 'Cancel' }))
    fireEvent.keyDown(document, { key: 'Escape' })
    expect(onCancel).toHaveBeenCalledTimes(2)
  })

  it('while saving, Cancel is disabled and Escape and the overlay do nothing', () => {
    const onCancel = vi.fn()
    render(<SaveSummaryDialog title="t" lines={[]} compareDetail={null} waiting={false} previewFailed={false} saving
      onCancel={onCancel} onSave={() => {}} />)
    expect((screen.getByRole('button', { name: 'Saving…' }) as HTMLButtonElement).disabled).toBe(true)
    expect((screen.getByRole('button', { name: 'Cancel' }) as HTMLButtonElement).disabled).toBe(true)
    fireEvent.keyDown(document, { key: 'Escape' })
    fireEvent.click(document.querySelector('.jx-overlay')!)
    expect(onCancel).not.toHaveBeenCalled()
  })
})

describe('VersionConflictDialog', () => {
  it('compares both lists, names re-created rules and offers three actions', () => {
    const actions = { onLoadTheirs: vi.fn(), onKeepMine: vi.fn(), onReview: vi.fn() }
    render(<VersionConflictDialog noun="matcher" theirs={['marketSet', '#2']} mine={['marketSet', 'resultSet']}
      recreated={['#2 resultSet']} {...actions} />)
    expect(screen.getByRole('dialog', { name: 'These matchers were changed after you opened them' })).toBeTruthy()
    expect(screen.getByRole('list', { name: 'Their list' }).textContent).toContain('#2')
    expect(screen.getByRole('list', { name: 'Your draft' }).textContent).toContain('resultSet')
    expect(screen.getByText('#2 resultSet was deleted by someone else and will be re-created with a new id')).toBeTruthy()
    fireEvent.click(screen.getByRole('button', { name: 'Keep mine' }))
    fireEvent.click(screen.getByRole('button', { name: 'Load theirs' }))
    fireEvent.click(screen.getByRole('button', { name: 'Review' }))
    expect(actions.onKeepMine).toHaveBeenCalled()
    expect(actions.onLoadTheirs).toHaveBeenCalled()
    expect(actions.onReview).toHaveBeenCalled()
  })

  it('focuses the safe action (Review) on open, and takes an irregular plural', () => {
    render(<VersionConflictDialog noun="query" nounPlural="queries" theirs={[]} mine={[]} recreated={[]}
      onLoadTheirs={() => {}} onKeepMine={() => {}} onReview={() => {}} />)
    expect(document.activeElement).toBe(screen.getByRole('button', { name: 'Review' }))
    expect(screen.getByRole('dialog', { name: 'These queries were changed after you opened them' })).toBeTruthy()
    expect(screen.getAllByText('(empty)')).toHaveLength(2)
  })

  it('Escape reviews; nothing re-created shows no note', () => {
    const onReview = vi.fn()
    render(<VersionConflictDialog noun="field" theirs={[]} mine={[]} recreated={[]} onLoadTheirs={() => {}} onKeepMine={() => {}}
      onReview={onReview} />)
    expect(screen.queryByText(/re-created/)).toBeNull()
    fireEvent.keyDown(document, { key: 'Escape' })
    expect(onReview).toHaveBeenCalled()
  })
})

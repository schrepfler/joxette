// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from 'vitest'
import { cleanup, fireEvent, render, screen } from '@testing-library/react'
import { ResultTabs } from './ResultTabs'

afterEach(cleanup)

const setup = (over: Partial<Parameters<typeof ResultTabs>[0]> = {}) => {
  const onTab = vi.fn()
  const onView = vi.fn()
  render(<ResultTabs tab="examples" onTab={onTab} view="replayed" onView={onView} {...over}><p>panel</p></ResultTabs>)
  return { onTab, onView }
}

describe('ResultTabs', () => {
  it('tabsAreArrowNavigable', () => {
    const { onTab } = setup()
    const tabs = screen.getAllByRole('tab')
    expect(tabs.map((t) => t.textContent)).toEqual(['Examples', 'Sunburst', 'Barcode'])
    expect(tabs[0].getAttribute('aria-selected')).toBe('true')
    fireEvent.keyDown(tabs[0], { key: 'ArrowRight' })
    expect(onTab).toHaveBeenCalledWith('sunburst')
    fireEvent.keyDown(tabs[0], { key: 'ArrowLeft' })
    expect(onTab).toHaveBeenLastCalledWith('barcode')
    expect(screen.getByRole('tabpanel').textContent).toBe('panel')
  })

  it('reClickingTheActiveTabDoesNothing', () => {
    const { onTab } = setup({ tab: 'barcode' })
    fireEvent.click(screen.getByRole('tab', { name: 'Barcode' }))
    expect(onTab).not.toHaveBeenCalled()
    fireEvent.click(screen.getByRole('tab', { name: 'Sunburst' }))
    expect(onTab).toHaveBeenCalledWith('sunburst')
  })

  it('homeAndEndGoToTheFirstAndLastTab', () => {
    const { onTab } = setup({ tab: 'sunburst' })
    const tab = screen.getByRole('tab', { name: 'Sunburst' })
    fireEvent.keyDown(tab, { key: 'End' })
    expect(onTab).toHaveBeenLastCalledWith('barcode')
    fireEvent.keyDown(tab, { key: 'Home' })
    expect(onTab).toHaveBeenLastCalledWith('examples')
  })

  it('hidesTheViewToggleWhenAskedTo', () => {
    setup({ showView: false })
    expect(screen.queryByRole('group', { name: 'Sequence view' })).toBeNull()
  })

  it('toggleReportsView', () => {
    const { onView } = setup()
    expect(screen.getByRole('button', { name: 'Replayed' }).getAttribute('aria-pressed')).toBe('true')
    expect(screen.getByRole('button', { name: 'Recorded' }).getAttribute('aria-pressed')).toBe('false')
    fireEvent.click(screen.getByRole('button', { name: 'Recorded' }))
    expect(onView).toHaveBeenCalledWith('recorded')
  })
})

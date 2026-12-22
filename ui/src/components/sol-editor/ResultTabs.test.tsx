// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from 'vitest'
import { cleanup, fireEvent, render, screen } from '@testing-library/react'
import { ResultTabs } from './ResultTabs'

afterEach(cleanup)

const setup = (over: Partial<Parameters<typeof ResultTabs>[0]> = {}) => {
  const onTab = vi.fn()
  const onView = vi.fn()
  const onLayout = vi.fn()
  const onMarks = vi.fn()
  const onSplit = vi.fn()
  render(<ResultTabs tab="examples" onTab={onTab} view="replayed" onView={onView} layout="both" onLayout={onLayout}
    marks="markers" onMarks={onMarks} split="dividers" onSplit={onSplit}
    {...over}><p>panel</p></ResultTabs>)
  return { onTab, onView, onLayout, onMarks, onSplit }
}

describe('ResultTabs', () => {
  it('tabsAreArrowNavigable', () => {
    const { onTab } = setup()
    const tabs = screen.getAllByRole('tab')
    expect(tabs.map((t) => t.textContent)).toEqual(['Examples', 'Paths', 'Barcode', 'Table'])
    expect(tabs[0].getAttribute('aria-selected')).toBe('true')
    fireEvent.keyDown(tabs[0], { key: 'ArrowRight' })
    expect(onTab).toHaveBeenCalledWith('paths')
    fireEvent.keyDown(tabs[0], { key: 'ArrowLeft' })
    expect(onTab).toHaveBeenLastCalledWith('table')
    fireEvent.keyDown(tabs[2], { key: 'ArrowRight' })
    expect(onTab).toHaveBeenLastCalledWith('table')
    expect(screen.getByRole('tabpanel').textContent).toBe('panel')
  })

  it('reClickingTheActiveTabDoesNothing', () => {
    const { onTab } = setup({ tab: 'barcode' })
    fireEvent.click(screen.getByRole('tab', { name: 'Barcode' }))
    expect(onTab).not.toHaveBeenCalled()
    fireEvent.click(screen.getByRole('tab', { name: 'Paths' }))
    expect(onTab).toHaveBeenCalledWith('paths')
  })

  it('homeAndEndGoToTheFirstAndLastTab', () => {
    const { onTab } = setup({ tab: 'paths' })
    const tab = screen.getByRole('tab', { name: 'Paths' })
    fireEvent.keyDown(tab, { key: 'End' })
    expect(onTab).toHaveBeenLastCalledWith('table')
    fireEvent.keyDown(tab, { key: 'Home' })
    expect(onTab).toHaveBeenLastCalledWith('examples')
  })

  it('hidesTheViewToggleWhenAskedTo', () => {
    setup({ showView: false })
    expect(screen.queryByRole('group', { name: 'Sequence view' })).toBeNull()
  })

  it('toolsTakeThePlaceOfTheHiddenControls', () => {
    setup({ tab: 'table', showView: false, showLayout: false, tools: <button type="button">Pick</button> })
    expect(screen.queryAllByRole('group')).toHaveLength(0)
    const pick = screen.getByRole('button', { name: 'Pick' })
    expect(screen.getByRole('tabpanel').contains(pick)).toBe(false)
    expect(screen.getByRole('tablist').parentElement!.contains(pick)).toBe(true)
  })

  it('toggleReportsView', () => {
    const { onView } = setup()
    expect(screen.getByRole('button', { name: 'Replayed' }).getAttribute('aria-pressed')).toBe('true')
    expect(screen.getByRole('button', { name: 'Recorded' }).getAttribute('aria-pressed')).toBe('false')
    fireEvent.click(screen.getByRole('button', { name: 'Recorded' }))
    expect(onView).toHaveBeenCalledWith('recorded')
  })

  it('layoutGroupReportsMode', () => {
    const { onLayout } = setup()
    const group = screen.getByRole('group', { name: 'Row layout' })
    const buttons = Array.from(group.querySelectorAll('button'))
    expect(buttons.map((b) => b.textContent)).toEqual(['Full', 'Fold', 'Align', 'Fold + align'])
    expect(buttons.map((b) => b.getAttribute('aria-pressed'))).toEqual(['false', 'false', 'false', 'true'])
    fireEvent.click(screen.getByRole('button', { name: 'Align' }))
    expect(onLayout).toHaveBeenCalledWith('align')
  })

  it('layoutGroupComesBeforeTheViewGroup', () => {
    setup()
    const layout = screen.getByRole('group', { name: 'Row layout' })
    const view = screen.getByRole('group', { name: 'Sequence view' })
    expect(layout.compareDocumentPosition(view) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
  })

  it('hidesTheLayoutGroupWhenAskedTo', () => {
    setup({ showLayout: false })
    expect(screen.queryByRole('group', { name: 'Row layout' })).toBeNull()
  })

  it('marksGroupReportsMarks', () => {
    const { onMarks } = setup()
    const group = screen.getByRole('group', { name: 'Marks' })
    const buttons = Array.from(group.querySelectorAll('button'))
    expect(buttons.map((b) => b.textContent)).toEqual(['Bars', 'Markers'])
    expect(buttons.map((b) => b.getAttribute('aria-pressed'))).toEqual(['false', 'true'])
    fireEvent.click(screen.getByRole('button', { name: 'Bars' }))
    expect(onMarks).toHaveBeenCalledWith('bars')
  })

  it('splitGroupShowsOnlyWhenAsked', () => {
    setup()
    expect(screen.queryByRole('group', { name: 'Split' })).toBeNull()
    cleanup()
    const { onSplit } = setup({ showSplit: true })
    const group = screen.getByRole('group', { name: 'Split' })
    const buttons = Array.from(group.querySelectorAll('button'))
    expect(buttons.map((b) => b.textContent)).toEqual(['Off', 'Dividers', 'Rows'])
    expect(buttons.map((b) => b.getAttribute('aria-pressed'))).toEqual(['false', 'true', 'false'])
    fireEvent.click(screen.getByRole('button', { name: 'Rows' }))
    expect(onSplit).toHaveBeenCalledWith('rows')
  })

  it('splitDisabledInRecordedView', () => {
    const { onSplit } = setup({ showSplit: true, view: 'recorded' })
    const group = screen.getByRole('group', { name: 'Split' })
    expect(group.getAttribute('title')).toBe('Split pieces show in the Replayed view')
    for (const b of Array.from(group.querySelectorAll('button'))) {
      expect((b as HTMLButtonElement).disabled).toBe(true)
      expect(b.getAttribute('title')).toBe('Split pieces show in the Replayed view')
    }
    fireEvent.click(screen.getByRole('button', { name: 'Rows' }))
    expect(onSplit).not.toHaveBeenCalled()
  })

  it('hidesTheMarksAndSplitGroupsWithTheLayout', () => {
    setup({ showLayout: false, showSplit: true })
    expect(screen.queryByRole('group', { name: 'Marks' })).toBeNull()
    expect(screen.queryByRole('group', { name: 'Split' })).toBeNull()
  })
})

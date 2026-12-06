// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from 'vitest'
import { cleanup, fireEvent, render } from '@testing-library/react'
import { JsonView } from './JsonView'

afterEach(cleanup)

describe('JsonView', () => {
  it('reports the clicked value with its path (array indices as numbers)', () => {
    const onSelect = vi.fn()
    const { container } = render(<JsonView src={{ order: { lines: [{ sku: 'A1' }] } }} collapsed={false} themed onSelect={onSelect} />)
    const values = container.querySelectorAll('.variable-value')
    expect(values.length).toBe(1)
    fireEvent.click(values[0])
    expect(onSelect).toHaveBeenCalledWith(['order', 'lines', 0, 'sku'], 'A1')
  })
  it('keeps the light theme without the new props', () => {
    const { container } = render(<JsonView src={{ a: 1 }} />)
    expect(container.querySelector('.react-json-view')?.getAttribute('style')).toContain('rgb(243, 244, 246)')
  })
  it('uses the tokens when themed', () => {
    const { container } = render(<JsonView src={{ a: 1 }} themed />)
    expect(container.querySelector('.react-json-view')?.getAttribute('style')).toContain('var(--surface-sunken)')
  })
})

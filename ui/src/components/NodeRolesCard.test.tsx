// @vitest-environment jsdom
import { afterEach, describe, expect, it } from 'vitest'
import { cleanup, render } from '@testing-library/react'
import { NodeRolesCard } from './NodeRolesCard'

afterEach(cleanup)

describe('NodeRolesCard', () => {
  it('lists the roles and says a compaction node is available', () => {
    const { getByText } = render(
      <NodeRolesCard health={{ roles: ['compaction', 'recorder'], compactionNodeAvailable: true }} />)
    expect(getByText('compaction')).toBeTruthy()
    expect(getByText('recorder')).toBeTruthy()
    expect(getByText('compaction node available')).toBeTruthy()
  })
  it('shows the cluster-level flag even when this node lacks the role', () => {
    const { getByText, queryByText } = render(
      <NodeRolesCard health={{ roles: ['replay'], compactionNodeAvailable: true }} />)
    expect(getByText('replay')).toBeTruthy()
    expect(getByText('compaction node available')).toBeTruthy()
    expect(queryByText('no compaction node')).toBeNull()
  })
  it('warns when no compaction node is available', () => {
    const { getByText } = render(
      <NodeRolesCard health={{ roles: ['replay'], compactionNodeAvailable: false }} />)
    expect(getByText('no compaction node').className).toContain('jx-badge-warn')
  })
  it('renders nothing for a server that sends neither field', () => {
    const { container } = render(<NodeRolesCard health={{}} />)
    expect(container.innerHTML).toBe('')
  })
})

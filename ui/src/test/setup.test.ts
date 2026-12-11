import { describe, expect, it } from 'vitest'
import { getConfig } from '@testing-library/react'

describe('Vitest setup', () => {
  it('gives Testing Library async utils 3 s (the 1 s default flakes under parallel runs)', () => {
    expect(getConfig().asyncUtilTimeout).toBe(3000)
  })
})

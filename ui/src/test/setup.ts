import { configure } from '@testing-library/react'

// The 1 s default makes findBy*/waitFor flake when the suite runs files in parallel on a busy machine.
configure({ asyncUtilTimeout: 3000 })

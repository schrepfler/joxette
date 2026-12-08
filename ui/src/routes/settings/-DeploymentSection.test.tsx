// @vitest-environment jsdom
import { describe, it, expect, afterEach } from 'vitest'
import { render, screen, cleanup } from '@testing-library/react'
import { DeploymentSection } from './index'
import type { DeploymentConfig } from '../../api/client'

afterEach(() => cleanup())

const deployment: DeploymentConfig = {
  kafkaBootstrapServers: 'localhost:9092',
  catalogPath: './data/joxette.ducklake',
  objectStoragePath: 's3://joxette-data/',
  s3Endpoint: '',
  s3Region: 'us-east-1',
  compactionInlinedFlushRows: 50000,
  compactionSchedule: '0 0 3 * * *',
  retentionSchedule: '0 0 1 * * *',
  recordingBatchSize: 10000,
  recordingBatchTimeoutMs: 250,
  compactionEntityMinFilesPerBucket: 10,
  compactionEntityTargetFileSizeMb: 256,
  compactionEntityLookbackDays: 1,
  compactionGeneralEnabled: false,
  compactionGeneralMinFilesPerPartition: 20,
  compactionGeneralTargetFileSizeMb: 256,
  inliningRowLimit: 2000,
  compactionEntityMaxFiles: 20000,
  compactionGeneralMaxFiles: 20000,
}

describe('DeploymentSection inlining settings', () => {
  it('shows the live inlining settings and not the deprecated MB threshold', () => {
    render(<DeploymentSection deployment={deployment} />)

    expect(screen.getByText('Inlining Row Limit')).toBeTruthy()
    expect(screen.getByText((2000).toLocaleString())).toBeTruthy()
    expect(screen.getByText('Flush Above (inlined rows per table)')).toBeTruthy()
    expect(screen.queryByText('Flush Threshold')).toBeNull()
  })

  it('says when the catalog keeps its own inlining limit', () => {
    render(<DeploymentSection deployment={{ ...deployment, inliningRowLimit: null }} />)

    expect(screen.getByText('catalog value')).toBeTruthy()
  })

  it('shows the file count that triggers a threshold compaction run', () => {
    render(<DeploymentSection deployment={deployment} />)

    expect(screen.getByText('Threshold Run Above')).toBeTruthy()
    expect(screen.getByText(`${(20000).toLocaleString()} files`)).toBeTruthy()
  })

  it('shows the metadata index settings when the server sends them', () => {
    render(<DeploymentSection deployment={{ ...deployment, index: { enabled: true, readEnabled: true, conflictCheck: 'sampled', conflictSampleEvery: 64, conflictWarnIntervalSeconds: 60, maxFieldsPerTopic: 16, maxMembers: 32 } }} />)

    expect(screen.getByText('Metadata Index')).toBeTruthy()
    expect(screen.getByText('sampled (1 in 64)')).toBeTruthy()
  })

  it('hides the metadata index card for an older server', () => {
    render(<DeploymentSection deployment={deployment} />)

    expect(screen.queryByText('Metadata Index')).toBeNull()
  })
})

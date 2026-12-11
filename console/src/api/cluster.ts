import type { Membership } from './nodes'
import { read } from './query'

export interface Cluster {
  clusterId: string
  nodeId: number
  nodeEpoch: number
  advertisedAddress: string
  membership: Membership | null
  version: number
  shardCount: number
  objectCount: number
  storedBytes: number
  preparedObjectCount: number
  gc: {
    backlog: number
    oldestSeq: number | null
    nextSeq: number
  }
  topicCount: number
  tokenCount: number
  leaseHolder: boolean | null
}

export const cluster = () => read<Cluster>(['cluster'])

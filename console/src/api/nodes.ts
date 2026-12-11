import { admin, request, requestText } from './client'
import { listing, read } from './query'

export const MEMBERSHIPS = ['joining', 'active', 'fenced'] as const

export type Membership = (typeof MEMBERSHIPS)[number]

export interface ClusterNode {
  nodeId: number
  nodeEpoch: number
  advertisedAddress: string | null
  slots: number
  local: boolean
  shardCount: number
  membership: Membership
}

export const nodes = (membership?: Membership) => listing<ClusterNode>(['nodes'], { membership })

export const node = (id: number) => read<ClusterNode>(['nodes', id])

export const updateNode = (id: number, slots: number) =>
  request<ClusterNode>('POST', admin('nodes', id), { body: { slots } })

export const nodeMetrics = (id: number, signal?: AbortSignal) =>
  requestText(admin('nodes', id, 'metrics'), { signal })

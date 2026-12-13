import { admin, request } from './client'
import { listing } from './query'

export interface Shard {
  shard: number
  nodeId: number | null
  epoch: number
}

export interface TransferCreate {
  topic: string
  partition?: number
  toNode: number
}

export interface Transfer {
  log: { topic: string; partition: number }
  shard: number
  fromNode: number
  toNode: number
}

export const shards = () => listing<Shard>(['shards'])

export const createTransfer = (body: TransferCreate) => request<Transfer>('POST', admin('transfers'), { body })

import { useLocation } from 'preact-iso'

import { nodes, type ClusterNode } from '../api/nodes'
import { usePages } from '../api/query'
import { Button } from '../components/button'
import { Select } from '../components/control'
import { List } from '../components/list'
import type { Column } from '../components/table'
import { Tag } from '../components/tag'
import { Toolbar } from '../components/toolbar'
import { View } from '../components/view'
import * as format from '../format'
import { page, withQuery } from '../location'

export const NODE_COLUMNS: Column<ClusterNode>[] = [
  { name: 'node', header: 'Node', width: '8rem', cell: (node) => nodeLink(node.nodeId) },
  { name: 'status', header: 'Status', width: '14rem', cell: status },
  { name: 'address', header: 'Address', cell: (node) => node.advertisedAddress ?? 'none' },
  { name: 'zone', header: 'Zone', width: '14rem', cell: zone },
  { name: 'open', header: 'Open logs', width: '9rem', kind: 'number', cell: (node) => format.count(node.openingCount) },
  { name: 'closed', header: 'Closed logs', width: '9rem', kind: 'number', cell: (node) => format.count(node.placedCount) },
  { name: 'slots', header: 'Slots', width: '7rem', kind: 'number', cell: (node) => format.count(node.slots) },
]

export function nodeLink(id: number | null, absent = 'none') {
  return id === null ? absent : <a href={page('nodes', id)}>node {id}</a>
}

export function status(node: ClusterNode) {
  return (
    <>
      {node.fenced ? <Tag kind="danger">fenced</Tag> : <Tag kind="success">running</Tag>}{' '}
      {node.local && <Tag>this node</Tag>}
    </>
  )
}

export function zone(node: ClusterNode) {
  return (
    <>
      {node.zone ?? 'none'} {zonePeerTag(node)}
    </>
  )
}

export function wal(node: ClusterNode) {
  return node.walKind === 'block' ? 'block device' : 'object storage'
}

function zonePeerTag(node: ClusterNode) {
  if (node.liveZonePeerCount === 0) return <Tag kind="danger">no live zone peer</Tag>
  if (node.liveZonePeerCount === 1) return <Tag>one live zone peer</Tag>
  return null
}

export default function Nodes() {
  const { path, query, route } = useLocation()
  const fenced = query.fenced === undefined ? undefined : query.fenced === 'true'
  const pages = usePages(nodes(fenced))

  return (
    <View trail={[{ label: 'Nodes' }]}>
      <Toolbar actions={<Button onClick={pages.refresh}>Refresh</Button>}>
        <Select prefix="Status"
          value={query.fenced ?? ''}
          onChange={(event) => route(withQuery(path, query, { fenced: event.currentTarget.value }), true)}
        >
          <option value="">All</option>
          <option value="false">Running</option>
          <option value="true">Fenced</option>
        </Select>
      </Toolbar>
      <List pages={pages} columns={NODE_COLUMNS} rowKey={(node) => String(node.nodeId)} noun="node" />
    </View>
  )
}

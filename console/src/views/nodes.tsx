import { useLocation } from 'preact-iso'

import { nodes, type ClusterNode } from '../api/nodes'
import { usePages } from '../api/query'
import { Button } from '../components/button'
import { Select } from '../components/control'
import { List } from '../components/list'
import { MEMBERSHIPS, MembershipTag } from '../components/membership'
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
  { name: 'shards', header: 'Shards', width: '9rem', kind: 'number', cell: (node) => format.count(node.shardCount) },
  { name: 'slots', header: 'Slots', width: '7rem', kind: 'number', cell: (node) => format.count(node.slots) },
]

export function nodeLink(id: number | null, absent = 'none') {
  return id === null ? absent : <a href={page('nodes', id)}>node {id}</a>
}

export function status(node: ClusterNode) {
  return (
    <>
      <MembershipTag membership={node.membership} /> {node.local && <Tag>this node</Tag>}
    </>
  )
}

export default function Nodes() {
  const { path, query, route } = useLocation()
  const membership = MEMBERSHIPS.find((each) => each === query.membership)
  const pages = usePages(nodes(membership))

  return (
    <View trail={[{ label: 'Nodes' }]}>
      <Toolbar actions={<Button onClick={pages.refresh}>Refresh</Button>}>
        <Select prefix="Status"
          value={membership ?? ''}
          onChange={(event) => route(withQuery(path, query, { membership: event.currentTarget.value }), true)}
        >
          <option value="">All</option>
          {MEMBERSHIPS.map((each) => (
            <option key={each} value={each}>
              {each.charAt(0).toUpperCase() + each.slice(1)}
            </option>
          ))}
        </Select>
      </Toolbar>
      <List pages={pages} columns={NODE_COLUMNS} rowKey={(node) => String(node.nodeId)} noun="node" />
    </View>
  )
}

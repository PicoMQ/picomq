import { useQuery } from '@tanstack/preact-query'
import { Boxes, Database, GitCommitHorizontal, HardDrive, Network, Recycle } from 'lucide-preact'

import { cluster } from '../api/cluster'
import { nodes } from '../api/nodes'
import { overview } from '../api/overview'
import { REFRESH_MS, usePages } from '../api/query'
import { Age } from '../components/age'
import { Details } from '../components/details'
import { Heading } from '../components/heading'
import { MembershipTag } from '../components/membership'
import { List } from '../components/list'
import { Pending } from '../components/notice'
import { Table } from '../components/table'
import { View } from '../components/view'
import * as format from '../format'
import { topicPage } from '../location'
import { NODE_COLUMNS } from './nodes'

import './overview.css'

const RANKING_REFRESH_MS = 60_000

export default function Overview() {
  const state = useQuery({ ...cluster(), refetchInterval: REFRESH_MS })
  const ranking = useQuery({ ...overview(), refetchInterval: RANKING_REFRESH_MS })
  const pages = usePages(nodes())

  return (
    <View trail={[{ label: 'Overview' }]}>
      {state.data ? (
        <>
          <Heading
            title={state.data.clusterId}
            icon={Network}
            tags={<MembershipTag membership={state.data.membership} />}
          />
          <Details
            items={[
              { label: 'Shards', icon: Boxes, value: format.count(state.data.shardCount) },
              { label: 'Objects', icon: HardDrive, value: format.count(state.data.objectCount) },
              { label: 'Metadata version', icon: GitCommitHorizontal, value: format.count(state.data.version) },
              { label: 'Stored', icon: Database, value: format.bytes(state.data.storedBytes) },
              { label: 'GC backlog', icon: Recycle, value: format.count(state.data.gc.backlog) },
            ]}
          />
        </>
      ) : (
        <Pending error={state.error} />
      )}
      <section class="overview-section">
        <h2>Nodes</h2>
        <List pages={pages} columns={NODE_COLUMNS} rowKey={(node) => String(node.nodeId)} noun="node" />
      </section>
      <section class="overview-section">
        <div class="overview-title">
          <h2>Topics</h2>
          {ranking.data && (
            <small>
              ranked <Age atMs={ranking.data.computedAtMs} />
            </small>
          )}
        </div>
        {ranking.data ? (
          <div class="overview-rankings">
            <Table
              columns={[
                { name: 'topic', header: 'Largest', cell: (entry) => <a href={topicPage(entry.topic)}>{entry.topic}</a> },
                { name: 'size', header: 'Stored', width: '9rem', kind: 'number', cell: (entry) => format.bytes(entry.storedBytes) },
              ]}
              rows={ranking.data.topicsBySize}
              rowKey={(entry) => entry.topic}
              empty="No stored data yet"
            />
            <Table
              columns={[
                { name: 'topic', header: 'Busiest', cell: (entry) => <a href={topicPage(entry.topic)}>{entry.topic}</a> },
                {
                  name: 'rate',
                  header: 'Writes',
                  width: '9rem',
                  kind: 'number',
                  cell: (entry) => format.rate(entry.recordsPerSecond),
                },
              ]}
              rows={ranking.data.topicsByWriteRate}
              rowKey={(entry) => entry.topic}
              empty={ranking.data.writeRateSinceMs === null ? 'Measuring, ready within a minute' : 'No recent writes'}
            />
          </div>
        ) : (
          <Pending error={ranking.error} />
        )}
      </section>
    </View>
  )
}

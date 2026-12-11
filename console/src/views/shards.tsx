import { useMutation, useQueryClient } from '@tanstack/preact-query'
import { ArrowLeftRight } from 'lucide-preact'
import { useState } from 'preact/hooks'

import { nodes } from '../api/nodes'
import { usePages } from '../api/query'
import { createTransfer, shards, type Shard } from '../api/shards'
import { Button } from '../components/button'
import { Input, Select, numberOf } from '../components/control'
import { Dialog } from '../components/dialog'
import { Form, Label, useDraft } from '../components/form'
import { List } from '../components/list'
import type { Column } from '../components/table'
import { Toolbar } from '../components/toolbar'
import { View } from '../components/view'
import * as format from '../format'
import { nodeLink } from './nodes'

const COLUMNS: Column<Shard>[] = [
  { name: 'shard', header: 'Shard', width: '8rem', kind: 'number', cell: (shard) => shard.shard },
  { name: 'node', header: 'Node', width: '10rem', cell: (shard) => nodeLink(shard.nodeId, 'free') },
  { name: 'epoch', header: 'Epoch', kind: 'number', cell: (shard) => format.count(shard.epoch) },
]

export default function Shards() {
  const pages = usePages(shards())
  const [moving, setMoving] = useState(false)

  return (
    <View trail={[{ label: 'Shards' }]}>
      <Toolbar
        actions={
          <>
            <Button onClick={pages.refresh}>Refresh</Button>
            <Button kind="primary" onClick={() => setMoving(true)}>
              <ArrowLeftRight size={16} />
              Move partition
            </Button>
          </>
        }
      />
      <List pages={pages} columns={COLUMNS} rowKey={(shard) => String(shard.shard)} noun="shard" />
      <Dialog title="Move partition" open={moving} onClose={() => setMoving(false)}>
        <Transfer onDone={() => setMoving(false)} />
      </Dialog>
    </View>
  )
}

function Transfer({ onDone }: { onDone: () => void }) {
  const client = useQueryClient()
  const targets = usePages(nodes('active'))
  const { draft, edit } = useDraft({ topic: '', partition: '', toNode: '' })

  const mutation = useMutation({
    mutationFn: () =>
      createTransfer({ topic: draft.topic.trim(), partition: numberOf(draft.partition), toNode: Number(draft.toNode) }),
    onSuccess: () => {
      void client.invalidateQueries({ queryKey: ['shards'] })
      onDone()
    },
  })

  return (
    <Form
      submit="Move"
      pending={mutation.isPending}
      disabled={draft.topic.trim() === '' || draft.toNode === ''}
      error={mutation.error}
      onSubmit={() => mutation.mutate()}
      onCancel={onDone}
    >
      <Label text="Topic">
        <Input value={draft.topic} required placeholder="orders" onInput={edit('topic')} />
      </Label>
      <Label text="Partition, empty for a single-partition topic">
        <Input type="number" min={0} value={draft.partition} onInput={edit('partition')} />
      </Label>
      <Label text="To node, which takes the whole shard the partition is in">
        <Select value={draft.toNode} required onChange={edit('toNode')}>
          <option value="">Choose an active node</option>
          {targets.items.map((node) => (
            <option key={node.nodeId} value={String(node.nodeId)}>
              node {node.nodeId}
            </option>
          ))}
        </Select>
      </Label>
    </Form>
  )
}

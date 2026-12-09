import { execFileSync } from 'node:child_process'

import { expect, test } from '@playwright/test'

import { createTopic, open, produce, request, unique } from './cluster'

const FAULTS = process.env.PICO_FAULTS
const NODE_TIMEOUT_MS = Number(process.env.PICO_NODE_TIMEOUT_SEC ?? '30') * 1000
const WAIT = { timeout: 120_000 }

interface NodeRow {
  nodeId: number
  nodeEpoch: number
  fenced: boolean
  openingCount: number
  walKind: 'object' | 'disk'
}

async function node(id: number): Promise<NodeRow> {
  const nodes = await request<{ items: NodeRow[] }>('GET', '/admin/nodes')
  return nodes.items.find((row) => row.nodeId === id)!
}

test('a fenced disk WAL node is released from its page', async ({ page }) => {
  test.skip(FAULTS === undefined, 'needs PICO_FAULTS to freeze a node')
  test.setTimeout(240_000)
  const topic = `/${unique('e2e-release')}`
  await createTopic(topic, 4)
  for (const partition of [0, 1, 2, 3]) {
    await produce(topic, partition, 'x')
  }
  const before = await node(2)
  expect(before.walKind).toBe('disk')
  expect(before.openingCount).toBeGreaterThan(0)

  execFileSync(FAULTS!, ['pause', 'node-2'])
  try {
    await expect.poll(async () => (await node(2)).fenced, WAIT).toBe(true)
    await new Promise((resolve) => setTimeout(resolve, NODE_TIMEOUT_MS + 1_000))
    await open(page, '/nodes/2')

    await page.getByRole('button', { name: 'Release' }).click()
    await page.getByRole('dialog').getByRole('textbox').fill('node 2')
    await page.getByRole('dialog').getByRole('button', { name: 'Release node' }).click()

    await expect(page.getByRole('dialog')).toBeHidden()
    await expect.poll(async () => (await node(2)).openingCount, WAIT).toBe(0)
  } finally {
    execFileSync(FAULTS!, ['resume', 'node-2'])
  }
  await expect
    .poll(async () => {
      const row = await node(2)
      return !row.fenced && row.nodeEpoch > before.nodeEpoch
    }, WAIT)
    .toBe(true)
})

import { execFileSync } from 'node:child_process'

import { expect, test } from '@playwright/test'

import { createTopic, open, produce, request, unique } from './cluster'

const FAULTS = process.env.PICO_FAULTS
const NODE_TIMEOUT_MS = Number(process.env.PICO_NODE_TIMEOUT_SEC ?? '30') * 1000

interface Row {
  nodeId: number
  nodeEpoch: number
  fenced: boolean
  openingCount: number
  walKind: 'object' | 'disk'
}

async function node(id: number): Promise<Row> {
  const nodes = await request<{ items: Row[] }>('GET', '/admin/nodes')
  return nodes.items.find((row) => row.nodeId === id)!
}

async function until(what: string, check: () => Promise<boolean>) {
  const deadline = Date.now() + 120_000
  while (!(await check())) {
    if (Date.now() > deadline) {
      throw new Error(`timed out waiting for ${what}`)
    }
    await new Promise((resolve) => setTimeout(resolve, 500))
  }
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
    await until('node 2 to be fenced', async () => (await node(2)).fenced)
    await new Promise((resolve) => setTimeout(resolve, NODE_TIMEOUT_MS + 1_000))
    await open(page, '/nodes/2')

    await page.getByRole('button', { name: 'Release' }).click()
    await page.getByRole('dialog').getByRole('textbox').fill('node 2')
    await page.getByRole('dialog').getByRole('button', { name: 'Release node' }).click()

    await expect(page.getByRole('dialog')).toBeHidden()
    await until('node 2 to hold no open stream', async () => (await node(2)).openingCount === 0)
  } finally {
    execFileSync(FAULTS!, ['resume', 'node-2'])
  }
  await until('node 2 to return', async () => {
    const row = await node(2)
    return !row.fenced && row.nodeEpoch > before.nodeEpoch
  })
})

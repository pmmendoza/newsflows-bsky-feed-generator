/**
 * Regression test for firehose cursor persistence ordering.
 *
 * Run: `npx ts-node scripts/test_firehose_cursor_await.ts`
 */

import assert from 'assert'
import { blocksToCarFile, readCar } from '@atproto/repo'
import { CID } from 'multiformats/cid'
import { sha256 } from 'multiformats/hashes/sha2'
import { buildSyntheticCommitEvent } from '../src/rehearsal/synthetic-firehose-ingest'
import { FirehoseSubscriptionBase, getOpsByType } from '../src/util/subscription'
import type { Commit } from '../src/lexicon/types/com/atproto/sync/subscribeRepos'

const commitEvent = {
  $type: 'com.atproto.sync.subscribeRepos#commit',
  seq: 20,
  repo: 'did:plc:test',
  rebase: false,
  tooBig: false,
  commit: {} as any,
  prev: null,
  rev: 'rev',
  since: null,
  blocks: new Uint8Array(),
  ops: [],
  blobs: [],
  time: '2026-06-05T00:00:00.000Z',
} as Commit

class OrderedFirehose extends FirehoseSubscriptionBase {
  events: string[] = []

  constructor() {
    super({} as any, 'test-firehose')
    this.sub = {
      async *[Symbol.asyncIterator]() {
        yield commitEvent
      },
    } as any
  }

  async getCursor(): Promise<{ cursor?: number }> {
    return {}
  }

  async updateCursor(cursor: number): Promise<void> {
    this.events.push(`cursor:${cursor}`)
  }

  async handleEvent(): Promise<void> {
    this.events.push('handle:start')
    await new Promise((resolve) => setTimeout(resolve, 1))
    this.events.push('handle:end')
  }
}

class RehearsalFirehose extends FirehoseSubscriptionBase {
  readonly events: string[] = []

  constructor(
    commits: Commit[],
    private readonly ingest: (event: Commit) => Promise<void>,
  ) {
    super({} as any, 'test-firehose')
    this.sub = {
      async *[Symbol.asyncIterator]() {
        yield* commits
      },
    } as any
  }

  async getCursor() {
    return {}
  }

  async updateCursor(seq: number) {
    this.events.push(`cursor:${seq}`)
  }

  async handleEvent(event: Commit) {
    this.events.push(`handle:${event.seq}`)
    await this.ingest(event)
  }
}

async function main() {
  const firehose = new OrderedFirehose()
  await firehose.run(0)

  assert.deepEqual(firehose.events, [
    'handle:start',
    'handle:end',
    'cursor:20',
  ])

  const corrupt = { ...commitEvent, seq: 21 }
  const next = { ...commitEvent, seq: 40 }
  const recovery = new RehearsalFirehose([corrupt, next], async (event) => {
    if (event === corrupt) await getOpsByType(event)
  })
  await recovery.run(1000)
  recovery.stop()
  assert.deepEqual(recovery.events, [
    'handle:21', 'cursor:21', 'handle:40', 'cursor:40',
  ], 'a corrupt CAR must advance immediately and allow the next frame')

  const { event } = await buildSyntheticCommitEvent({
    repo: commitEvent.repo,
    postRkey: 'valid-record',
    likeRkey: 'undecodable-record',
    text: 'synthetic record remains readable',
    seq: 22,
  })
  const validFrame = event as Commit
  const [validPost, badLike] = validFrame.ops
  const { blocks } = await readCar(validFrame.blocks)
  assert.ok(badLike.cid)
  const unusableRecord = new Uint8Array()
  const unusableCid = CID.createV1(badLike.cid.code, await sha256.digest(unusableRecord))
  blocks.set(unusableCid, unusableRecord)
  const ops = await getOpsByType({
    ...validFrame,
    blocks: await blocksToCarFile(null, blocks),
    ops: [{ ...badLike, cid: unusableCid }, validPost],
  })
  assert.equal(ops.posts.creates.length, 1)
  assert.equal(ops.likes.creates.length, 0)

  const databaseFailure = new RehearsalFirehose([commitEvent, next], async () => {
    throw new Error('test database unavailable')
  })
  await databaseFailure.run(1000)
  databaseFailure.stop()
  assert.deepEqual(databaseFailure.events, ['handle:20'],
    'a database failure must reconnect without advancing the cursor')

  console.log('firehose cursor await test passed')
}

main().catch((err) => {
  console.error(err)
  process.exit(1)
})

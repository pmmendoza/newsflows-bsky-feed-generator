import { Subscription } from '@atproto/xrpc-server'
import { cborToLexRecord, readCar } from '@atproto/repo'
import { BlobRef } from '@atproto/lexicon'
import { ids, lexicons } from '../lexicon/lexicons'
import { Record as PostRecord } from '../lexicon/types/app/bsky/feed/post'
import { Record as RepostRecord } from '../lexicon/types/app/bsky/feed/repost'
import { Record as LikeRecord } from '../lexicon/types/app/bsky/feed/like'
import { Record as FollowRecord } from '../lexicon/types/app/bsky/graph/follow'
import {
  Commit,
  OutputSchema as RepoEvent,
  isCommit,
} from '../lexicon/types/com/atproto/sync/subscribeRepos'
import { Database } from '../db'

/**
 * A relay frame whose CAR block payload cannot be decoded.
 *
 * `readCar()` walks the payload section by section and throws the moment a section header is
 * malformed -- "Invalid CAR section (zero length)", from @atproto/repo's readBlockHead.
 *
 * That throw is raised inside the `for await` body in run(), so uncaught it ends the
 * iteration, which closes the websocket. run() then reconnects from the cursor in
 * `sub_state` -- and the relay answers with the same bytes. For ever. On 2026-09-21T05:03Z
 * one such frame stopped ingestion for 25 hours, for every country, posts and engagement
 * alike, while every health check stayed green: the ranker kept completing on schedule, and
 * kept ranking a frozen corpus.
 *
 * It gets its own class rather than a match on err.message so the consumer can skip EXACTLY
 * this failure. A blanket catch around handleEvent would be worse than the crash loop: a
 * database outage would then march the cursor past events that were never stored, turning a
 * loud, visible failure into silent and unbounded data loss.
 */
export class MalformedFrameError extends Error {
  constructor(public readonly seq: number | undefined, public readonly reason: unknown) {
    super(`malformed CAR payload${seq !== undefined ? ` in repo event seq=${seq}` : ''}: ` +
      (reason instanceof Error ? reason.message : String(reason)))
    this.name = 'MalformedFrameError'
  }
}

export abstract class FirehoseSubscriptionBase {
  public sub: Subscription<RepoEvent>
  private hasLoggedStartCursor = false
  private hasPersistedCursor = false
  private abortController?: AbortController
  private idleWatchdog?: NodeJS.Timeout
  private reconnectTimer?: NodeJS.Timeout
  private lastProgressMs = Date.now()
  private runGeneration = 0
  private stopped = false
  private malformedFrames = 0
  private idleTimeoutMs: number

  constructor(
    public db: Database,
    public service: string,
    options: { idleTimeoutMs?: number } = {},
  ) {
    this.idleTimeoutMs = Math.max(0, options.idleTimeoutMs ?? 0)
    this.sub = this.createSubscription()
  }

  protected createSubscription(): Subscription<RepoEvent> {
    this.abortController = new AbortController()
    return new Subscription({
      service: this.service,
      method: ids.ComAtprotoSyncSubscribeRepos,
      getParams: () => this.getCursor(),
      signal: this.abortController.signal,
      validate: (value: unknown) => {
        try {
          return lexicons.assertValidXrpcMessage<RepoEvent>(
            ids.ComAtprotoSyncSubscribeRepos,
            value,
          )
        } catch (err) {
          console.error('repo subscription skipped invalid message', err)
        }
      },
    })
  }

  abstract handleEvent(evt: RepoEvent): Promise<void>

  async run(subscriptionReconnectDelay: number) {
    const generation = ++this.runGeneration
    this.stopped = false
    this.lastProgressMs = Date.now()
    this.startIdleWatchdog(subscriptionReconnectDelay)

    try {
      if (!this.hasLoggedStartCursor) {
        try {
          const start = await this.getCursor()
          if (typeof start.cursor === 'number') {
            console.log(
              `[${this.service}] Starting repo subscription from cursor ${start.cursor}`,
            )
          } else {
            console.log(
              `[${this.service}] No stored cursor; starting repo subscription without cursor`,
            )
          }
        } catch (err) {
          console.error(
            `[${this.service}] Failed to read stored cursor; starting without cursor`,
            err,
          )
        } finally {
          this.hasLoggedStartCursor = true
        }
      }

      for await (const evt of this.sub) {
        if (generation !== this.runGeneration || this.stopped) break
        this.lastProgressMs = Date.now()
        try {
          await this.handleEvent(evt)
        } catch (err) {
          // Only a decode failure is survivable. Everything else -- a database outage above
          // all -- must still surface as a reconnect, because skipping those would advance
          // the cursor past events we never wrote.
          if (!(err instanceof MalformedFrameError)) throw err
          this.malformedFrames += 1
          const seq = isCommit(evt) ? evt.seq : undefined
          console.error(`[${this.service}] skipped malformed frame` +
            (seq !== undefined ? ` seq=${seq}` : '') +
            ` (${this.malformedFrames} skipped since start): ${err.message}`)
          // Persist NOW rather than waiting for the `seq % 20 === 0` boundary below. If the
          // process died before that boundary, the stored cursor would still point at or
          // before the poison frame and the crash loop would resume on restart. Skipping is
          // idempotent, so whether the relay treats the cursor as inclusive does not matter.
          if (seq !== undefined) {
            try {
              await this.updateCursor(seq)
            } catch (cursorErr) {
              console.error(`[${this.service}] could not persist cursor past malformed frame seq=${seq}`, cursorErr)
            }
          }
          // A burst of bad frames is progress, not a stall: keep the idle watchdog quiet.
          this.lastProgressMs = Date.now()
          continue
        }
        this.lastProgressMs = Date.now()
        // update stored cursor every 20 events or so
        if (isCommit(evt) && evt.seq % 20 === 0) {
          await this.updateCursor(evt.seq)
          this.lastProgressMs = Date.now()
        }
      }
    } catch (err) {
      if (this.stopped || generation !== this.runGeneration) return
      console.error('repo subscription errored', err)
      this.scheduleReconnect(subscriptionReconnectDelay, 'error')
    } finally {
      if (generation === this.runGeneration && !this.reconnectTimer) {
        this.stopIdleWatchdog()
      }
    }
  }

  stop() {
    this.stopped = true
    this.runGeneration += 1
    this.stopIdleWatchdog()
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer)
      this.reconnectTimer = undefined
    }
    this.abortController?.abort()
  }

  private startIdleWatchdog(subscriptionReconnectDelay: number) {
    this.stopIdleWatchdog()
    if (this.idleTimeoutMs <= 0) return

    const intervalMs = Math.max(10, Math.min(this.idleTimeoutMs, 30_000))
    this.idleWatchdog = setInterval(() => {
      const idleForMs = Date.now() - this.lastProgressMs
      if (idleForMs < this.idleTimeoutMs) return

      this.scheduleReconnect(
        subscriptionReconnectDelay,
        `idle for ${idleForMs}ms (limit ${this.idleTimeoutMs}ms)`,
      )
    }, intervalMs)
  }

  private stopIdleWatchdog() {
    if (!this.idleWatchdog) return
    clearInterval(this.idleWatchdog)
    this.idleWatchdog = undefined
  }

  private scheduleReconnect(subscriptionReconnectDelay: number, reason: string) {
    if (this.stopped || this.reconnectTimer) return

    console.error(`[${this.service}] Reconnecting repo subscription: ${reason}`)
    this.runGeneration += 1
    this.hasLoggedStartCursor = false
    this.stopIdleWatchdog()
    this.abortController?.abort()
    this.sub = this.createSubscription()
    this.lastProgressMs = Date.now()

    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = undefined
      void this.run(subscriptionReconnectDelay)
    }, subscriptionReconnectDelay)
  }

  async updateCursor(cursor: number) {
    const bigintCursor = BigInt(cursor)
    await this.db
      .insertInto('sub_state')
      .values({ service: this.service, cursor: bigintCursor })
      .onConflict((oc) => oc.column('service').doUpdateSet({ cursor: bigintCursor }))
      .execute()

    if (!this.hasPersistedCursor) {
      this.hasPersistedCursor = true
      console.log(`[${this.service}] Persisted cursor ${cursor}`)
    } else if (cursor % 10000 === 0) {
      console.log(`[${this.service}] Persisted cursor ${cursor}`)
    }
  }

  async getCursor(): Promise<{ cursor?: number }> {
    const res = await this.db
      .selectFrom('sub_state')
      .selectAll()
      .where('service', '=', this.service)
      .executeTakeFirst()
    
    return res ? { cursor: Number(res.cursor) } : {}
  }
}

export const getOpsByType = async (evt: Commit): Promise<OperationsByType> => {
  // Scope the rescue to the CAR decode. Anything that throws after this point -- our own
  // mapping below, the database writes in FirehoseSubscription.handleEvent -- keeps its
  // current loud behaviour and still takes the subscription down, which is what we want.
  let car: Awaited<ReturnType<typeof readCar>>
  try {
    car = await readCar(evt.blocks)
  } catch (err) {
    throw new MalformedFrameError(evt.seq, err)
  }
  const opsByType: OperationsByType = {
    posts: { creates: [], deletes: [] },
    reposts: { creates: [], deletes: [] },
    likes: { creates: [], deletes: [] },
    follows: { creates: [], deletes: [] },
  }

  for (const op of evt.ops) {
    const uri = `at://${evt.repo}/${op.path}`
    const [collection] = op.path.split('/')

    if (op.action === 'update') continue // updates not supported yet

    if (op.action === 'create') {
      if (!op.cid) continue
      const recordBytes = car.blocks.get(op.cid)
      if (!recordBytes) continue
      // One unreadable block must not cost the whole commit: the other ops in this event
      // decode independently of it.
      let record: ReturnType<typeof cborToLexRecord>
      try {
        record = cborToLexRecord(recordBytes)
      } catch (err) {
        console.error(`[repo] skipping undecodable record ${uri} in seq=${evt.seq}:`, err instanceof Error ? err.message : String(err))
        continue
      }
      const create = { uri, cid: op.cid.toString(), author: evt.repo }
      if (collection === ids.AppBskyFeedPost && isPost(record)) {
        opsByType.posts.creates.push({ record, ...create })
      } else if (collection === ids.AppBskyFeedRepost && isRepost(record)) {
        opsByType.reposts.creates.push({ record, ...create })
      } else if (collection === ids.AppBskyFeedLike && isLike(record)) {
        opsByType.likes.creates.push({ record, ...create })
      } else if (collection === ids.AppBskyGraphFollow && isFollow(record)) {
        opsByType.follows.creates.push({ record, ...create })
      }
    }

    if (op.action === 'delete') {
      if (collection === ids.AppBskyFeedPost) {
        opsByType.posts.deletes.push({ uri })
      } else if (collection === ids.AppBskyFeedRepost) {
        opsByType.reposts.deletes.push({ uri })
      } else if (collection === ids.AppBskyFeedLike) {
        opsByType.likes.deletes.push({ uri })
      } else if (collection === ids.AppBskyGraphFollow) {
        opsByType.follows.deletes.push({ uri })
      }
    }
  }

  return opsByType
}

type OperationsByType = {
  posts: Operations<PostRecord>
  reposts: Operations<RepostRecord>
  likes: Operations<LikeRecord>
  follows: Operations<FollowRecord>
}

type Operations<T = Record<string, unknown>> = {
  creates: CreateOp<T>[]
  deletes: DeleteOp[]
}

type CreateOp<T> = {
  uri: string
  cid: string
  author: string
  record: T
}

type DeleteOp = {
  uri: string
}

export const isPost = (obj: unknown): obj is PostRecord => {
  return isType(obj, ids.AppBskyFeedPost)
}

export const isRepost = (obj: unknown): obj is RepostRecord => {
  return isType(obj, ids.AppBskyFeedRepost)
}

export const isLike = (obj: unknown): obj is LikeRecord => {
  return isType(obj, ids.AppBskyFeedLike)
}

export const isFollow = (obj: unknown): obj is FollowRecord => {
  return isType(obj, ids.AppBskyGraphFollow)
}

const isType = (obj: unknown, nsid: string) => {
  try {
    lexicons.assertValidRecord(nsid, fixBlobRefs(obj))
    return true
  } catch (err) {
    return false
  }
}

// @TODO right now record validation fails on BlobRefs
// simply because multiple packages have their own copy
// of the BlobRef class, causing instanceof checks to fail.
// This is a temporary solution.
const fixBlobRefs = (obj: unknown): unknown => {
  if (Array.isArray(obj)) {
    return obj.map(fixBlobRefs)
  }
  if (obj && typeof obj === 'object') {
    if (obj.constructor.name === 'BlobRef') {
      const blob = obj as BlobRef
      return new BlobRef(blob.ref, blob.mimeType, blob.size, blob.original)
    }
    return Object.entries(obj).reduce((acc, [key, val]) => {
      return Object.assign(acc, { [key]: fixBlobRefs(val) })
    }, {} as Record<string, unknown>)
  }
  return obj
}

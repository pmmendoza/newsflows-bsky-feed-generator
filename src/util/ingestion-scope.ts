import { Database } from '../db'
import type { EngagementRetentionQueue } from '../db/schema'
import { resolvePublisherDids } from './publisher-dids'

export type IngestionScope = {
  allowlistedAuthorDids: Set<string>
  publisherDids: Set<string>
  observedParticipantDids: Set<string>
}

type CachedScope = {
  loadedAtMs: number
  scope: IngestionScope
}

let cached: CachedScope | null = null
let refreshInFlight: Promise<IngestionScope> | null = null

const getBoolEnv = (key: string, defaultValue: boolean): boolean => {
  const raw = process.env[key]
  if (raw === undefined || raw === '') return defaultValue
  return raw.toLowerCase() === 'true'
}

const getIntEnv = (key: string, defaultValue: number): number => {
  const raw = process.env[key]
  if (!raw) return defaultValue
  const n = parseInt(raw, 10)
  return Number.isFinite(n) ? n : defaultValue
}

export const scopedIngestionEnabled = (): boolean => {
  return getBoolEnv('FEEDGEN_SCOPED_INGESTION', false)
}

export const scopedIngestionShadowEnabled = (): boolean => {
  return getBoolEnv('FEEDGEN_SCOPED_INGESTION_SHADOW', false)
}

export const trackSubscriberActivityEnabled = (): boolean => {
  return getBoolEnv('FEEDGEN_TRACK_SUBSCRIBER_ACTIVITY', false)
}

export const restrictPublisherEngagementToSubscribersEnabled = (): boolean => {
  return getBoolEnv('FEEDGEN_PUBLISHER_ENGAGEMENT_SUBSCRIBER_ONLY', false)
}

export const allowlistRefreshMs = (): number => {
  return getIntEnv('FEEDGEN_ALLOWLIST_REFRESH_MS', 60_000)
}

export const didFromAtUri = (uri: string | undefined | null): string | null => {
  if (!uri) return null
  const match = /^at:\/\/([^/]+)\//.exec(uri)
  return match ? match[1] : null
}

export type ScopedAdmissionRule =
  | 'participant_actor'
  | 'publisher_actor'
  | 'publisher_target'
  | 'followed_target'
  | 'discarded'

export type ScopedShadowCount = { rows: number; bytes: number }
export type ScopedShadowCounts = Record<ScopedAdmissionRule, ScopedShadowCount>

const SCOPED_SHADOW_EMIT_INTERVAL_MS = 60_000
const SCOPED_SHADOW_EMIT_ROW_THRESHOLD = 10_000

export const emptyScopedShadowCounts = (): ScopedShadowCounts => ({
  participant_actor: { rows: 0, bytes: 0 },
  publisher_actor: { rows: 0, bytes: 0 },
  publisher_target: { rows: 0, bytes: 0 },
  followed_target: { rows: 0, bytes: 0 },
  discarded: { rows: 0, bytes: 0 },
})

export function classifyScopedAdmissionRule(
  scope: IngestionScope,
  author: string,
  targetUri: string | null | undefined,
  alternateTargetUri?: string | null,
): ScopedAdmissionRule {
  if (scope.observedParticipantDids.has(author)) return 'participant_actor'
  if (scope.publisherDids.has(author)) return 'publisher_actor'
  const targetDids = [targetUri, alternateTargetUri]
    .map(didFromAtUri)
    .filter((did): did is string => did !== null)
  if (targetDids.some((did) => scope.publisherDids.has(did))) return 'publisher_target'
  if (targetDids.some((did) => scope.allowlistedAuthorDids.has(did))) return 'followed_target'
  return 'discarded'
}

export function addScopedShadowEvidence(
  counts: ScopedShadowCounts,
  scope: IngestionScope,
  author: string,
  targetUri: string | null | undefined,
  bytes: number,
  alternateTargetUri?: string | null,
): void {
  const rule = classifyScopedAdmissionRule(scope, author, targetUri, alternateTargetUri)
  counts[rule].rows += 1
  counts[rule].bytes += bytes
}

export class ScopedShadowEvidenceAccumulator {
  private counts = emptyScopedShadowCounts()
  private windowStartedAtMs: number | null = null
  private rows = 0

  constructor(
    private readonly emitIntervalMs = SCOPED_SHADOW_EMIT_INTERVAL_MS,
    private readonly emitRowThreshold = SCOPED_SHADOW_EMIT_ROW_THRESHOLD,
  ) {}

  add(
    scope: IngestionScope,
    author: string,
    targetUri: string | null | undefined,
    bytes: number,
    alternateTargetUri?: string | null,
    nowMs = Date.now(),
  ): void {
    if (this.windowStartedAtMs === null) this.windowStartedAtMs = nowMs
    addScopedShadowEvidence(this.counts, scope, author, targetUri, bytes, alternateTargetUri)
    this.rows += 1
  }

  takeIfDue(nowMs = Date.now()): ScopedShadowCounts | null {
    if (this.windowStartedAtMs === null || this.rows === 0) return null
    if (
      this.rows < this.emitRowThreshold
      && nowMs - this.windowStartedAtMs < this.emitIntervalMs
    ) return null

    const snapshot = this.counts
    this.counts = emptyScopedShadowCounts()
    this.windowStartedAtMs = null
    this.rows = 0
    return snapshot
  }
}

export function shouldAdmitEngagementForScope(
  scope: IngestionScope,
  author: string,
  subjectUri: string,
  trackObservedParticipantActivity: boolean,
  restrictPublisherEngagementToParticipants: boolean,
): boolean {
  if (scope.publisherDids.has(author)) return true

  const subjectDid = didFromAtUri(subjectUri)
  if (subjectDid && scope.allowlistedAuthorDids.has(subjectDid)) {
    if (
      restrictPublisherEngagementToParticipants &&
      scope.publisherDids.has(subjectDid)
    ) {
      return scope.observedParticipantDids.has(author)
    }
    return true
  }

  return trackObservedParticipantActivity && scope.observedParticipantDids.has(author)
}

export function shouldAdmitPostForScope(
  scope: IngestionScope,
  author: string,
  rootUri: string | null | undefined,
  quotedUri: string | null | undefined,
  trackObservedParticipantActivity: boolean,
): boolean {
  if (scope.allowlistedAuthorDids.has(author)) return true
  const targetDids = [rootUri, quotedUri]
    .map(didFromAtUri)
    .filter((did): did is string => did !== null)
  if (targetDids.some((did) => scope.allowlistedAuthorDids.has(did))) return true
  return trackObservedParticipantActivity && scope.observedParticipantDids.has(author)
}

export function publicTargetRetentionManagedForScope(
  scope: IngestionScope,
  _author: string,
  subjectUri: string | null | undefined,
): boolean {
  const subjectDid = didFromAtUri(subjectUri)
  return Boolean(subjectDid && scope.allowlistedAuthorDids.has(subjectDid))
}

export function buildRetentionQueueRows(
  scope: IngestionScope,
  insertedPostUris: ReadonlySet<string>,
  posts: Array<{ uri: string; rootUri: string; author: string; createdAt: string }>,
  insertedEngagementUris: ReadonlySet<string>,
  engagements: Array<{ uri: string; subjectUri: string; author: string; createdAt: string; type: number }>,
): EngagementRetentionQueue[] {
  const rows: EngagementRetentionQueue[] = posts
    .filter((post) =>
      insertedPostUris.has(post.uri)
      && post.rootUri !== ''
      && publicTargetRetentionManagedForScope(scope, post.author, post.rootUri))
    .map((post) => ({
      source_kind: 'comment',
      event_uri: post.uri,
      target_uri: post.rootUri,
      aggregate_kind: 'comment',
      event_time: post.createdAt,
    }))

  for (const engagement of engagements) {
    if (!insertedEngagementUris.has(engagement.uri)) continue
    if (!publicTargetRetentionManagedForScope(scope, engagement.author, engagement.subjectUri)) continue
    rows.push({
      source_kind: 'engagement',
      event_uri: engagement.uri,
      target_uri: engagement.subjectUri,
      aggregate_kind: engagement.type === 1 ? 'repost' : engagement.type === 2 ? 'like' : 'quote',
      event_time: engagement.createdAt,
    })
  }
  return rows
}

export async function getIngestionScope(db: Database): Promise<IngestionScope> {
  const now = Date.now()
  const refreshMs = allowlistRefreshMs()

  if (cached && now - cached.loadedAtMs < refreshMs) {
    return cached.scope
  }

  if (refreshInFlight) {
    return refreshInFlight
  }

  refreshInFlight = (async () => {
    const publisherDids = new Set(await resolvePublisherDids(db))

    const activeAt = new Date()
    const observedRows = await db
      .selectFrom('subscriber as subscriber')
      .innerJoin(
        'feedgen_ops.subscriber_feed_assignment as assignment',
        'assignment.did',
        'subscriber.did',
      )
      .select('subscriber.did as did')
      .distinct()
      .where('subscriber.kind', '=', 'participant')
      .where('assignment.active_from', '<=', activeAt)
      .where('assignment.active_until', 'is', null)
      .execute()
    const observedParticipantDids = new Set(observedRows.map((row) => row.did))

    const followsRows = await db.selectFrom('follows').select(['subject', 'follows']).execute()
    const allowlistedAuthorDids = new Set<string>(
      followsRows
        .filter((row) => observedParticipantDids.has(row.subject))
        .map((row) => row.follows),
    )
    for (const did of publisherDids) allowlistedAuthorDids.add(did)

    const scope: IngestionScope = {
      allowlistedAuthorDids,
      publisherDids,
      observedParticipantDids,
    }

    cached = { loadedAtMs: Date.now(), scope }
    return scope
  })()

  try {
    return await refreshInFlight
  } finally {
    refreshInFlight = null
  }
}

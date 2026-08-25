import { Database } from '../db'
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

export function publicTargetRetentionManagedForScope(
  scope: IngestionScope,
  author: string,
  subjectUri: string | null | undefined,
): boolean {
  if (scope.publisherDids.has(author)) return false
  const subjectDid = didFromAtUri(subjectUri)
  return Boolean(subjectDid && scope.allowlistedAuthorDids.has(subjectDid))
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

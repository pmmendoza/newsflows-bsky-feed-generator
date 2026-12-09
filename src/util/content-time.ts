import { Database } from '../db'
import { RawBuilder, sql } from 'kysely'
import { ContentTimeClampReason, ContentTimeStatus } from '../db/schema'

export const CONTENT_TIME_VALIDATOR_VERSION_V1 = 'newsflows-content-time/v1'
export const CONTENT_TIME_VALIDATOR_VERSION_V2 = 'newsflows-content-time/v2'
export const CONTENT_TIME_VALIDATOR_VERSION_V3 = 'newsflows-content-time/v3'
export const CONTENT_TIME_VALIDATOR_VERSION = 'newsflows-content-time/v2'

export const SUPPORTED_CONTENT_TIME_VERSIONS = [
  CONTENT_TIME_VALIDATOR_VERSION_V2,
  CONTENT_TIME_VALIDATOR_VERSION_V3,
] as const

export type SupportedContentTimeVersion =
  typeof SUPPORTED_CONTENT_TIME_VERSIONS[number]

export function isSupportedContentTimeVersion(
  version: unknown,
): version is SupportedContentTimeVersion {
  return (
    version === CONTENT_TIME_VALIDATOR_VERSION_V2 ||
    version === CONTENT_TIME_VALIDATOR_VERSION_V3
  )
}

function contentTimeRef(alias: string, column: string) {
  return sql.ref(`${alias}.${column}`)
}

function contentTimeCastableSql(contentTime: RawBuilder<unknown>) {
  return sql<boolean>`pg_input_is_valid(${contentTime}, 'timestamptz')`
}

export function contentTimeStatusSql(alias: string) {
  const status = contentTimeRef(alias, 'content_time_status')
  return sql`CASE WHEN ${status} = 'source_valid' AND NOT COALESCE(${contentTimeCastableSql(contentTimeRef(alias, 'content_time_utc'))}, false)
    THEN 'source_invalid' ELSE ${status} END`
}

export function contentTimeTimestampSql(contentTime: RawBuilder<unknown>) {
  // An independent WHERE predicate does not constrain PostgreSQL's evaluation order.
  return sql`CASE WHEN ${contentTimeCastableSql(contentTime)} THEN ${contentTime}::timestamptz END`
}

export function contentTimeSupportedSql(
  alias: string,
  contractVersion: string | null,
) {
  const status = contentTimeRef(alias, 'content_time_status')
  const version = contentTimeRef(alias, 'content_time_validator_version')
  const contentTime = contentTimeRef(alias, 'content_time_utc')
  const indexedAt = contentTimeRef(alias, 'indexedAt')
  const valid = sql<boolean>`${status} = 'source_valid' AND ${contentTimeCastableSql(contentTime)}`
  if (contractVersion === CONTENT_TIME_VALIDATOR_VERSION_V2) {
    return sql<boolean>`${valid} AND ${version} = ${CONTENT_TIME_VALIDATOR_VERSION_V2}`
  }
  if (contractVersion === CONTENT_TIME_VALIDATOR_VERSION_V3) {
    const storedCompatible = sql<boolean>`${valid} AND (
      ${version} = ${CONTENT_TIME_VALIDATOR_VERSION_V3}
      OR (${version} = ${CONTENT_TIME_VALIDATOR_VERSION_V2}
        AND ${contentTime} <= ${indexedAt})
    )`
    return storedCompatible
  }
  return sql<boolean>`false`
}

export function effectiveContentTimeSql(alias: string, _contractVersion: string | null) {
  return sql`${contentTimeRef(alias, 'content_time_utc')}`
}

export function semanticIncompatibleContentTimeSql(alias: string, contractVersion: string | null) {
  const status = contentTimeRef(alias, 'content_time_status')
  const version = contentTimeRef(alias, 'content_time_validator_version')
  const unknownVersion = sql<boolean>`${version} IS NULL OR ${version} NOT IN (${CONTENT_TIME_VALIDATOR_VERSION_V2}, ${CONTENT_TIME_VALIDATOR_VERSION_V3})`
  if (contractVersion === CONTENT_TIME_VALIDATOR_VERSION_V2) {
    return sql<boolean>`(${unknownVersion}) OR (${version} = ${CONTENT_TIME_VALIDATOR_VERSION_V3})`
  }
  if (contractVersion !== CONTENT_TIME_VALIDATOR_VERSION_V3) return sql<boolean>`true`
  return sql<boolean>`${unknownVersion} OR (${version} = ${CONTENT_TIME_VALIDATOR_VERSION_V2} AND ${contentTimeRef(alias, 'content_time_utc')} > ${contentTimeRef(alias, 'indexedAt')}) OR (${version} = ${CONTENT_TIME_VALIDATOR_VERSION_V2} AND ${status} = 'source_invalid' AND ${contentTimeRef(alias, 'content_time_clamp_reason')} = 'future_skew')`
}

export type ContentTimePolicy = {
  maxFutureSkewMs: number
  maxPastAgeMs: number | null
}

export const CONTENT_TIME_POLICY_V2: ContentTimePolicy = {
  maxFutureSkewMs: 5 * 60 * 1000,
  maxPastAgeMs: null,
}

const POSTGRES_ISO_MIN_MS = Date.parse('0001-01-01T00:00:00.000Z')
const POSTGRES_ISO_MAX_MS = Date.parse('9999-12-31T23:59:59.999Z')

export function isPostgresIsoTime(ms: number): boolean {
  return ms >= POSTGRES_ISO_MIN_MS && ms <= POSTGRES_ISO_MAX_MS
}

export type ValidatedContentTime = {
  created_at_source_raw: Buffer
  content_time_utc: string | null
  content_time_status: Exclude<ContentTimeStatus, 'legacy_unknown'>
  content_time_clamp_reason: ContentTimeClampReason | null
  content_time_validator_version: string
  legacy_created_at: string
}

export function validateContentTime(
  raw: string | undefined | null,
  indexedAt: string,
  versionOrPolicy: string | ContentTimePolicy = CONTENT_TIME_VALIDATOR_VERSION_V2,
  policyArg?: ContentTimePolicy,
): ValidatedContentTime {
  let version = CONTENT_TIME_VALIDATOR_VERSION_V2
  let policy = CONTENT_TIME_POLICY_V2

  if (typeof versionOrPolicy === 'string') {
    version = versionOrPolicy as any
    policy = policyArg ?? CONTENT_TIME_POLICY_V2
  } else if (typeof versionOrPolicy === 'object' && versionOrPolicy !== null) {
    policy = versionOrPolicy
    version = CONTENT_TIME_VALIDATOR_VERSION_V2
  }

  if (
    version !== CONTENT_TIME_VALIDATOR_VERSION_V2 &&
    version !== CONTENT_TIME_VALIDATOR_VERSION_V3
  ) {
    throw new Error(`unsupported content-time validator version: ${version}`)
  }

  const receiptMs = Date.parse(indexedAt)
  if (!Number.isFinite(receiptMs)) throw new Error('indexedAt must be valid ISO time')
  const normalizedReceipt = new Date(receiptMs).toISOString()

  // Empty bytes record an absent source value while keeping every classified
  // row distinguishable from untouched legacy rows (which retain NULL).
  const source = Buffer.from(raw ?? '', 'utf8')
  let reason: ContentTimeClampReason | null = null
  let contentMs = NaN
  if (raw == null || raw === '') reason = 'missing'
  else {
    contentMs = Date.parse(raw)
    if (!isPostgresIsoTime(contentMs)) {
      reason = 'unparseable'
    } else if (policy.maxPastAgeMs !== null && contentMs < receiptMs - policy.maxPastAgeMs) {
      reason = 'past_bound'
    } else if (version === CONTENT_TIME_VALIDATOR_VERSION_V2) {
      if (contentMs > receiptMs + policy.maxFutureSkewMs) reason = 'future_skew'
    } else if (version === CONTENT_TIME_VALIDATOR_VERSION_V3) {
      if (contentMs > receiptMs) {
        reason = 'future_skew_clamped'
      }
    }
  }

  if (version === CONTENT_TIME_VALIDATOR_VERSION_V3 && reason === 'future_skew_clamped') {
    return {
      created_at_source_raw: source,
      content_time_utc: normalizedReceipt,
      content_time_status: 'source_valid',
      content_time_clamp_reason: 'future_skew_clamped',
      content_time_validator_version: CONTENT_TIME_VALIDATOR_VERSION_V3,
      legacy_created_at: normalizedReceipt,
    }
  }

  const valid = reason === null
  const normalized = valid ? new Date(contentMs).toISOString() : null
  return {
    created_at_source_raw: source,
    content_time_utc: normalized,
    content_time_status: valid ? 'source_valid' : 'source_invalid',
    content_time_clamp_reason: reason,
    content_time_validator_version: version,
    // Compatibility only. Content-age queries use content_time_utc plus status.
    legacy_created_at: normalized ?? normalizedReceipt,
  }
}

export function resolveActiveContentTimeVersionFromRows(
  rows: Array<{
    enabled?: boolean | null
    publisher_time_clock?: string | null
    content_time_contract_version?: string | null
  }>,
): SupportedContentTimeVersion {
  const contentTimeRows = rows.filter(
    (row) => row.enabled === true && row.publisher_time_clock === 'content_time_v1',
  )
  if (contentTimeRows.length === 0) {
    throw new Error('no enabled content_time_v1 feeds found in feed catalog')
  }

  const versions = new Set<string>()
  for (const row of contentTimeRows) {
    const version = String(row.content_time_contract_version ?? '').trim()
    if (!version) {
      throw new Error('enabled content_time_v1 feed is missing content_time_contract_version')
    }
    versions.add(version)
  }

  if (versions.size > 1) {
    throw new Error(
      `mixed content-time contract versions in enabled catalog feeds: ${[...versions].join(', ')}`,
    )
  }

  const [version] = versions
  if (!isSupportedContentTimeVersion(version)) {
    throw new Error(`unsupported content-time contract version in catalog: ${version}`)
  }

  return version
}

const CONTRACT_CACHE_TTL_MS = 60_000

type CachedContract = {
  version: SupportedContentTimeVersion
  expiresAtMs: number
  generation: number
}

let cachedContract: CachedContract | null = null
let currentCacheGeneration = 0

export function invalidateActiveContentTimeContractCache(): void {
  currentCacheGeneration += 1
  cachedContract = null
}

export async function resolveActiveContentTimeContract(
  db: Database,
): Promise<SupportedContentTimeVersion> {
  const currentGen = currentCacheGeneration
  if (
    cachedContract &&
    cachedContract.generation === currentGen &&
    cachedContract.expiresAtMs > Date.now()
  ) {
    return cachedContract.version
  }

  const rows = await db
    .selectFrom('feedgen_ops.feed_catalog')
    .select(['enabled', 'publisher_time_clock', 'content_time_contract_version'])
    .execute()

  const version = resolveActiveContentTimeVersionFromRows(rows)
  if (currentCacheGeneration !== currentGen) {
    return resolveActiveContentTimeContract(db)
  }
  cachedContract = {
    version,
    expiresAtMs: Date.now() + CONTRACT_CACHE_TTL_MS,
    generation: currentGen,
  }
  return version
}

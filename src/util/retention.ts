import { Database } from '../db'
import { sql } from 'kysely'

type RetentionConfig = {
  enabled: boolean
  postRetentionDays: number
  engagementRetentionDays: number
  deleteBatchSize: number
  engagementCompactionEnabled: boolean
  engagementCompactionDryRun: boolean
  engagementCompactionDays: number
}

export type EngagementCompactionResult = {
  mode: 'disabled' | 'preview' | 'apply'
  cutoff: string
  reactionRows: number
  commentRows: number
}

const ENGAGEMENT_COMPACTION_DAYS = 30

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

// Exact copy of server.ts's pre-existing scheduler-setup gate
// (`process.env.FEEDGEN_RETENTION_ENABLED === 'true'`, case-SENSITIVE),
// extracted to a shared name so server.ts and the config-activation
// manifest read the identical resolved value. Deliberately NOT unified with
// getRetentionConfig().enabled below, which is case-INSENSITIVE
// (`.toLowerCase() === 'true'`) and gates runRetentionOnce()'s own delete
// behavior — that is a pre-existing divergence between "is the scheduler
// even started" and "would a retention pass delete rows", not something
// this refactor may change (serving behavior must stay byte-for-byte
// identical). Both resolved values are recorded in the manifest under
// distinct keys so the divergence is visible, not silently unified away.
export const isRetentionSchedulerEnabledStrict = (): boolean => {
  return process.env.FEEDGEN_RETENTION_ENABLED === 'true'
}

export const isEngagementCompactionEnabledStrict = (): boolean => {
  return process.env.FEEDGEN_ENGAGEMENT_COMPACTION_ENABLED === 'true'
}

export const getRetentionConfig = (): RetentionConfig => {
  return {
    enabled: getBoolEnv('FEEDGEN_RETENTION_ENABLED', false),
    postRetentionDays: getIntEnv('FEEDGEN_RETENTION_POST_DAYS', 14),
    engagementRetentionDays: getIntEnv('FEEDGEN_RETENTION_ENGAGEMENT_DAYS', 14),
    deleteBatchSize: getIntEnv('FEEDGEN_RETENTION_DELETE_BATCH_SIZE', 50_000),
    engagementCompactionEnabled: getBoolEnv('FEEDGEN_ENGAGEMENT_COMPACTION_ENABLED', false),
    engagementCompactionDryRun: getBoolEnv('FEEDGEN_ENGAGEMENT_COMPACTION_DRY_RUN', true),
    engagementCompactionDays: ENGAGEMENT_COMPACTION_DAYS,
  }
}

const isoDaysAgo = (days: number): string => {
  return new Date(Date.now() - days * 24 * 60 * 60 * 1000).toISOString()
}

const numDeleted = (res: any): number => {
  const v =
    res?.numUpdatedOrDeletedRows ??
    res?.rowCount ??
    res?.numDeletedRows ??
    0
  return typeof v === 'bigint' ? Number(v) : Number(v)
}

const countResult = (value: string | number | bigint | null | undefined): number => Number(value ?? 0)

const participantAtEventTime = (tableAlias: 'e' | 'p') => sql.raw(`
  EXISTS (
    SELECT 1
    FROM feedgen_ops.subscriber_feed_assignment assignment
    JOIN subscriber participant ON participant.did = assignment.did
    WHERE participant.kind = 'participant'
      AND assignment.did = ${tableAlias}.author
      AND assignment.status != 'omni'
      AND assignment.active_from <= ${tableAlias}."createdAt"::timestamptz
      AND (assignment.active_until IS NULL OR ${tableAlias}."createdAt"::timestamptz < assignment.active_until)
  )
`)

export async function runEngagementCompactionOnce(
  db: Database,
  referenceMs = Date.now(),
): Promise<EngagementCompactionResult> {
  const cfg = getRetentionConfig()
  const cutoff = new Date(referenceMs - cfg.engagementCompactionDays * 86_400_000).toISOString()
  if (!cfg.engagementCompactionEnabled) {
    return { mode: 'disabled', cutoff, reactionRows: 0, commentRows: 0 }
  }
  const batchSize = Math.min(cfg.deleteBatchSize, 50_000)
  if (!Number.isSafeInteger(batchSize) || batchSize <= 0) {
    throw new Error('engagement compaction batch size must be a positive integer')
  }

  const reactionCandidates = sql`
    SELECT e.uri, e."subjectUri" AS target_uri, e.type AS engagement_type, e."indexedAt" AS indexed_at
    FROM engagement e
    WHERE e.engagement_retention_managed
      AND e."indexedAt" < ${cutoff}
      AND NOT (${participantAtEventTime('e')})
    ORDER BY e."indexedAt", e.uri
    LIMIT ${batchSize}
  `
  const commentCandidates = sql`
    SELECT p.uri, p."rootUri" AS target_uri, 4::smallint AS engagement_type, p."indexedAt" AS indexed_at
    FROM post p
    WHERE p.engagement_retention_managed
      AND p."rootUri" != ''
      AND p."indexedAt" < ${cutoff}
      AND NOT (${participantAtEventTime('p')})
    ORDER BY p."indexedAt", p.uri
    LIMIT ${batchSize}
  `

  if (cfg.engagementCompactionDryRun) {
    const [reactions, comments] = await Promise.all([
      sql<{ count: string }>`SELECT count(*)::text AS count FROM (${reactionCandidates}) candidates`.execute(db),
      sql<{ count: string }>`SELECT count(*)::text AS count FROM (${commentCandidates}) candidates`.execute(db),
    ])
    return {
      mode: 'preview',
      cutoff,
      reactionRows: countResult(reactions.rows[0]?.count),
      commentRows: countResult(comments.rows[0]?.count),
    }
  }

  return db.transaction().execute(async (trx) => {
    const compact = async (
      source: 'engagement' | 'post',
      candidates: ReturnType<typeof sql>,
    ): Promise<number> => {
      const result = await sql<{ deleted_count: string }>`
        WITH candidates AS MATERIALIZED (
          ${candidates}
          FOR UPDATE SKIP LOCKED
        ), counts AS (
          SELECT target_uri, engagement_type, count(*)::bigint AS event_count,
            max(indexed_at::timestamptz) AS compacted_through
          FROM candidates
          GROUP BY target_uri, engagement_type
        ), upserted AS (
          INSERT INTO feedgen_ops.engagement_post_type_aggregate
            (target_uri, engagement_type, event_count, compacted_through)
          SELECT target_uri, engagement_type, event_count, compacted_through
          FROM counts
          ON CONFLICT (target_uri, engagement_type) DO UPDATE SET
            event_count = feedgen_ops.engagement_post_type_aggregate.event_count + EXCLUDED.event_count,
            compacted_through = greatest(
              feedgen_ops.engagement_post_type_aggregate.compacted_through,
              EXCLUDED.compacted_through
            ),
            updated_at = now()
          RETURNING 1
        ), deleted AS (
          DELETE FROM ${sql.table(source)} source_row
          USING candidates
          WHERE source_row.uri = candidates.uri
            AND EXISTS (SELECT 1 FROM upserted)
          RETURNING source_row.uri
        ), deleted_quote_posts AS (
          DELETE FROM post quote_post
          USING candidates
          WHERE ${source === 'engagement' ? sql<boolean>`candidates.engagement_type = 3` : sql<boolean>`false`}
            AND quote_post.uri = candidates.uri
            AND quote_post.engagement_retention_managed
          RETURNING quote_post.uri
        )
        SELECT count(*)::text AS deleted_count,
          (SELECT count(*) FROM deleted_quote_posts) AS deleted_quote_posts
        FROM deleted
      `.execute(trx)
      return countResult(result.rows[0]?.deleted_count)
    }

    const reactionRows = await compact('engagement', reactionCandidates)
    const commentRows = await compact('post', commentCandidates)
    return { mode: 'apply', cutoff, reactionRows, commentRows }
  })
}

export async function runRetentionOnce(db: Database): Promise<void> {
  const cfg = getRetentionConfig()
  if (!cfg.enabled && !cfg.engagementCompactionEnabled) return
  if (cfg.enabled && cfg.engagementCompactionEnabled) {
    throw new Error('legacy TTL retention and engagement compaction cannot be enabled together')
  }

  const compaction = await runEngagementCompactionOnce(db)
  if (compaction.mode !== 'disabled') {
    console.log(JSON.stringify({ event: 'engagement_compaction', ...compaction }))
  }
  if (!cfg.enabled) return

  const start = Date.now()
  const postCutoff = isoDaysAgo(cfg.postRetentionDays)
  const engagementCutoff = isoDaysAgo(cfg.engagementRetentionDays)

  console.log(
    `[${new Date().toISOString()}] - Retention: starting (posts>${cfg.postRetentionDays}d, engagement>${cfg.engagementRetentionDays}d, batch=${cfg.deleteBatchSize})`,
  )

  let totalEngagementDeleted = 0
  while (true) {
    const res = await sql`
      DELETE FROM engagement
      WHERE ctid IN (
        SELECT ctid
        FROM engagement
        WHERE "indexedAt" < ${engagementCutoff}
        LIMIT ${cfg.deleteBatchSize}
      )
    `.execute(db)
    const deleted = numDeleted(res)
    totalEngagementDeleted += deleted
    if (deleted < cfg.deleteBatchSize) break
  }

  let totalPostsDeleted = 0
  while (true) {
    const res = await sql`
      DELETE FROM post
      WHERE ctid IN (
        SELECT ctid
        FROM post
        WHERE "indexedAt" < ${postCutoff}
        LIMIT ${cfg.deleteBatchSize}
      )
    `.execute(db)
    const deleted = numDeleted(res)
    totalPostsDeleted += deleted
    if (deleted < cfg.deleteBatchSize) break
  }

  const durationMs = Date.now() - start
  console.log(
    `[${new Date().toISOString()}] - Retention: done (deleted engagement=${totalEngagementDeleted}, posts=${totalPostsDeleted}) in ${Math.round(
      durationMs / 1000,
    )}s`,
  )
}

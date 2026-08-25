import assert from 'node:assert/strict'
import { Kysely, PostgresDialect, sql } from 'kysely'
import { Pool } from 'pg'
import { migrationProvider } from '../src/db/migrations'
import { runEngagementCompactionOnce } from '../src/util/retention'

const dsn = process.env.FEEDGEN_ENGAGEMENT_COMPACTION_TEST_DSN
if (!dsn) throw new Error('FEEDGEN_ENGAGEMENT_COMPACTION_TEST_DSN must name a disposable Postgres database')

const referenceMs = Date.parse('2026-08-26T12:00:00Z')
const daysAgo = (days: number) => new Date(referenceMs - days * 86_400_000).toISOString()

async function main() {
  const db = new Kysely<any>({ dialect: new PostgresDialect({ pool: new Pool({ connectionString: dsn }) }) })
  const prior = {
    enabled: process.env.FEEDGEN_ENGAGEMENT_COMPACTION_ENABLED,
    dryRun: process.env.FEEDGEN_ENGAGEMENT_COMPACTION_DRY_RUN,
    batch: process.env.FEEDGEN_RETENTION_DELETE_BATCH_SIZE,
  }
  process.env.FEEDGEN_ENGAGEMENT_COMPACTION_ENABLED = 'true'
  process.env.FEEDGEN_ENGAGEMENT_COMPACTION_DRY_RUN = 'true'
  process.env.FEEDGEN_RETENTION_DELETE_BATCH_SIZE = '10'

  try {
    const trx = db
      await sql`CREATE SCHEMA feedgen_ops`.execute(trx)
      await sql`CREATE TABLE subscriber (did text PRIMARY KEY, kind text NOT NULL)`.execute(trx)
      await sql`
        CREATE TABLE feedgen_ops.subscriber_feed_assignment (
          did text NOT NULL,
          active_from timestamptz NOT NULL,
          active_until timestamptz,
          status text NOT NULL
        )
      `.execute(trx)
      await sql`
        CREATE TABLE engagement (
          uri text PRIMARY KEY, "subjectUri" text NOT NULL, type integer NOT NULL,
          "indexedAt" text NOT NULL, "createdAt" text NOT NULL, author text NOT NULL
        )
      `.execute(trx)
      await sql`
        CREATE TABLE post (
          uri text PRIMARY KEY, "rootUri" text NOT NULL, "indexedAt" text NOT NULL,
          "createdAt" text NOT NULL, author text NOT NULL
        )
      `.execute(trx)
      const migrations = await migrationProvider.getMigrations()
      await migrations['014_engagement_retention'].up(trx)

      await sql`INSERT INTO subscriber VALUES ('did:participant', 'participant')`.execute(trx)
      await sql`
        INSERT INTO feedgen_ops.subscriber_feed_assignment
        VALUES ('did:participant', ${daysAgo(40)}::timestamptz, ${daysAgo(20)}::timestamptz, 'removed')
      `.execute(trx)
      await sql`
        INSERT INTO engagement VALUES
          ('participant-old', 'at://target/post/1', 2, ${daysAgo(31)}, ${daysAgo(31)}, 'did:participant', true),
          ('outsider-old-1', 'at://target/post/1', 2, ${daysAgo(31)}, ${daysAgo(31)}, 'did:outsider-1', true),
          ('outsider-old-2', 'at://target/post/1', 2, ${daysAgo(32)}, ${daysAgo(32)}, 'did:outsider-2', true),
          ('outsider-quote', 'at://target/post/1', 3, ${daysAgo(31)}, ${daysAgo(31)}, 'did:outsider-1', true),
          ('participant-outside-interval', 'at://target/post/1', 2, ${daysAgo(31)}, ${daysAgo(19)}, 'did:participant', true),
          ('outsider-recent', 'at://target/post/1', 2, ${daysAgo(29)}, ${daysAgo(29)}, 'did:outsider-3', true),
          ('historical-unmanaged', 'at://target/post/1', 2, ${daysAgo(60)}, ${daysAgo(60)}, 'did:outsider-4', false)
      `.execute(trx)
      await sql`
        INSERT INTO post VALUES
          ('participant-comment', 'at://target/post/1', ${daysAgo(31)}, ${daysAgo(31)}, 'did:participant', true),
          ('outsider-comment', 'at://target/post/1', ${daysAgo(31)}, ${daysAgo(31)}, 'did:outsider-1', true),
          ('outsider-quote', '', ${daysAgo(31)}, ${daysAgo(31)}, 'did:outsider-1', true),
          ('recent-comment', 'at://target/post/1', ${daysAgo(29)}, ${daysAgo(29)}, 'did:outsider-2', true)
      `.execute(trx)

      const preview = await runEngagementCompactionOnce(trx as any, referenceMs)
      assert.deepEqual(
        { mode: preview.mode, reactions: preview.reactionRows, comments: preview.commentRows },
        { mode: 'preview', reactions: 4, comments: 1 },
      )
      assert.equal(Number((await sql<{ count: string }>`SELECT count(*)::text AS count FROM engagement`.execute(trx)).rows[0].count), 7)

      process.env.FEEDGEN_ENGAGEMENT_COMPACTION_DRY_RUN = 'false'
      const applied = await runEngagementCompactionOnce(trx as any, referenceMs)
      assert.deepEqual(
        { mode: applied.mode, reactions: applied.reactionRows, comments: applied.commentRows },
        { mode: 'apply', reactions: 4, comments: 1 },
      )

      const reactionUris = (await sql<{ uri: string }>`SELECT uri FROM engagement ORDER BY uri`.execute(trx)).rows.map((row) => row.uri)
      assert.deepEqual(reactionUris, ['historical-unmanaged', 'outsider-recent', 'participant-old'])
      const commentUris = (await sql<{ uri: string }>`SELECT uri FROM post ORDER BY uri`.execute(trx)).rows.map((row) => row.uri)
      assert.deepEqual(commentUris, ['participant-comment', 'recent-comment'])

      const aggregates = (await sql<{ engagement_type: number; event_count: string }>`
        SELECT engagement_type, event_count::text
        FROM feedgen_ops.engagement_post_type_aggregate
        ORDER BY engagement_type
      `.execute(trx)).rows
      assert.deepEqual(aggregates, [
        { engagement_type: 2, event_count: '3' },
        { engagement_type: 3, event_count: '1' },
        { engagement_type: 4, event_count: '1' },
      ])

      const repeated = await runEngagementCompactionOnce(trx as any, referenceMs)
      assert.deepEqual(
        { reactions: repeated.reactionRows, comments: repeated.commentRows },
        { reactions: 0, comments: 0 },
      )

  } finally {
    if (prior.enabled === undefined) delete process.env.FEEDGEN_ENGAGEMENT_COMPACTION_ENABLED
    else process.env.FEEDGEN_ENGAGEMENT_COMPACTION_ENABLED = prior.enabled
    if (prior.dryRun === undefined) delete process.env.FEEDGEN_ENGAGEMENT_COMPACTION_DRY_RUN
    else process.env.FEEDGEN_ENGAGEMENT_COMPACTION_DRY_RUN = prior.dryRun
    if (prior.batch === undefined) delete process.env.FEEDGEN_RETENTION_DELETE_BATCH_SIZE
    else process.env.FEEDGEN_RETENTION_DELETE_BATCH_SIZE = prior.batch
    await db.destroy()
  }

  console.log('engagement compaction tests passed')
}

main().catch((error) => {
  console.error('engagement compaction tests failed:', error)
  process.exit(1)
})

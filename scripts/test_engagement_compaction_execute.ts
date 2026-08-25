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
  process.env.FEEDGEN_RETENTION_DELETE_BATCH_SIZE = '2'

  try {
    await sql`CREATE SCHEMA feedgen_ops`.execute(db)
    await sql`CREATE TABLE subscriber (did text PRIMARY KEY, kind text NOT NULL)`.execute(db)
    await sql`CREATE TABLE feedgen_ops.subscriber_feed_assignment (did text NOT NULL, active_from timestamptz NOT NULL, active_until timestamptz, status text NOT NULL)`.execute(db)
    await sql`CREATE TABLE engagement (uri text PRIMARY KEY, "subjectUri" text NOT NULL, type integer NOT NULL, "indexedAt" text NOT NULL, "createdAt" text NOT NULL, author text NOT NULL)`.execute(db)
    await sql`CREATE TABLE post (uri text PRIMARY KEY, "rootUri" text NOT NULL, "indexedAt" text NOT NULL, "createdAt" text NOT NULL, author text NOT NULL)`.execute(db)
    const migrations = await migrationProvider.getMigrations()
    await migrations['014_engagement_retention'].up(db)

    await sql`INSERT INTO subscriber VALUES ('did:participant', 'participant')`.execute(db)
    await sql`INSERT INTO feedgen_ops.subscriber_feed_assignment VALUES ('did:participant', ${daysAgo(40)}::timestamptz, ${daysAgo(20)}::timestamptz, 'omni')`.execute(db)
    await sql`
      INSERT INTO engagement VALUES
        ('participant-old', 'at://target/post/1', 2, ${daysAgo(31)}, ${daysAgo(31)}, 'did:participant'),
        ('participant-before', 'at://target/post/1', 2, ${daysAgo(50)}, ${daysAgo(50)}, 'did:participant'),
        ('outsider-old-1', 'at://target/post/1', 2, ${daysAgo(1)}, ${daysAgo(31)}, 'did:outsider-1'),
        ('outsider-old-2', 'at://target/post/1', 2, ${daysAgo(32)}, ${daysAgo(32)}, 'did:outsider-2'),
        ('outsider-quote', 'at://target/post/1', 3, ${daysAgo(31)}, ${daysAgo(31)}, 'did:outsider-1'),
        ('outsider-quote-reply', 'at://target/post/2', 3, ${daysAgo(60)}, ${daysAgo(60)}, 'did:outsider-1'),
        ('outsider-recent', 'at://target/post/1', 2, ${daysAgo(60)}, ${daysAgo(29)}, 'did:outsider-3'),
        ('historical-unmanaged', 'at://target/post/1', 2, ${daysAgo(60)}, ${daysAgo(60)}, 'did:outsider-4')
    `.execute(db)
    await sql`
      INSERT INTO post VALUES
        ('participant-comment', 'at://target/post/1', ${daysAgo(31)}, ${daysAgo(31)}, 'did:participant'),
        ('outsider-comment', 'at://target/post/1', ${daysAgo(31)}, ${daysAgo(31)}, 'did:outsider-1'),
        ('outsider-quote', '', ${daysAgo(31)}, ${daysAgo(31)}, 'did:outsider-1'),
        ('outsider-quote-reply', 'at://target/post/3', ${daysAgo(60)}, ${daysAgo(60)}, 'did:outsider-1'),
        ('recent-comment', 'at://target/post/1', ${daysAgo(60)}, ${daysAgo(29)}, 'did:outsider-2')
    `.execute(db)
    await sql`
      INSERT INTO feedgen_ops.engagement_retention_queue (source_kind, event_uri, target_uri, aggregate_kind, event_time)
      VALUES
        ('engagement', 'participant-old', 'at://target/post/1', 'like', ${daysAgo(31)}),
        ('engagement', 'participant-before', 'at://target/post/1', 'like', ${daysAgo(50)}),
        ('engagement', 'outsider-old-1', 'at://target/post/1', 'like', ${daysAgo(31)}),
        ('engagement', 'outsider-old-2', 'at://target/post/1', 'like', ${daysAgo(32)}),
        ('engagement', 'outsider-quote', 'at://target/post/1', 'quote', ${daysAgo(31)}),
        ('engagement', 'outsider-quote-reply', 'at://target/post/2', 'quote', ${daysAgo(60)}),
        ('engagement', 'outsider-recent', 'at://target/post/1', 'like', ${daysAgo(29)}),
        ('comment', 'participant-comment', 'at://target/post/1', 'comment', ${daysAgo(31)}),
        ('comment', 'outsider-comment', 'at://target/post/1', 'comment', ${daysAgo(31)}),
        ('comment', 'outsider-quote-reply', 'at://target/post/3', 'comment', ${daysAgo(60)}),
        ('comment', 'recent-comment', 'at://target/post/1', 'comment', ${daysAgo(29)}),
        ('engagement', 'orphan-event', 'at://target/post/1', 'like', ${daysAgo(90)})
    `.execute(db)

    const preview = await runEngagementCompactionOnce(db as any, referenceMs)
    assert.deepEqual(
      { reactions: preview.reactionRows, reactionHasMore: preview.reactionHasMore, comments: preview.commentRows, commentHasMore: preview.commentHasMore },
      { reactions: 2, reactionHasMore: true, comments: 2, commentHasMore: false },
    )
    assert.equal(Number((await sql<{ count: string }>`SELECT count(*)::text AS count FROM engagement`.execute(db)).rows[0].count), 8)

    process.env.FEEDGEN_ENGAGEMENT_COMPACTION_DRY_RUN = 'false'
    const first = await runEngagementCompactionOnce(db as any, referenceMs)
    assert.deepEqual({ reactions: first.reactionRows, comments: first.commentRows }, { reactions: 2, comments: 2 })
    const second = await runEngagementCompactionOnce(db as any, referenceMs)
    assert.deepEqual({ reactions: second.reactionRows, comments: second.commentRows }, { reactions: 2, comments: 0 })
    const third = await runEngagementCompactionOnce(db as any, referenceMs)
    assert.deepEqual({ reactions: third.reactionRows, comments: third.commentRows }, { reactions: 1, comments: 0 })

    const reactionUris = (await sql<{ uri: string }>`SELECT uri FROM engagement ORDER BY uri`.execute(db)).rows.map((row) => row.uri)
    assert.deepEqual(reactionUris, ['historical-unmanaged', 'outsider-recent', 'participant-old'])
    const postUris = (await sql<{ uri: string }>`SELECT uri FROM post ORDER BY uri`.execute(db)).rows.map((row) => row.uri)
    assert.deepEqual(postUris, ['participant-comment', 'recent-comment'])

    const aggregates = (await sql<{ aggregate_kind: string; event_count: string }>`
      SELECT aggregate_kind, sum(event_count)::text AS event_count
      FROM feedgen_ops.engagement_post_type_aggregate
      GROUP BY aggregate_kind
      ORDER BY aggregate_kind
    `.execute(db)).rows
    assert.deepEqual(aggregates, [
      { aggregate_kind: 'comment', event_count: '2' },
      { aggregate_kind: 'like', event_count: '3' },
      { aggregate_kind: 'quote', event_count: '2' },
    ])
    const quoteReplyAggregates = (await sql<{ target_uri: string; aggregate_kind: string; event_count: string }>`
      SELECT target_uri, aggregate_kind, event_count::text
      FROM feedgen_ops.engagement_post_type_aggregate
      WHERE (target_uri = 'at://target/post/2' AND aggregate_kind = 'quote')
         OR (target_uri = 'at://target/post/3' AND aggregate_kind = 'comment')
      ORDER BY aggregate_kind
    `.execute(db)).rows
    assert.deepEqual(quoteReplyAggregates, [
      { target_uri: 'at://target/post/3', aggregate_kind: 'comment', event_count: '1' },
      { target_uri: 'at://target/post/2', aggregate_kind: 'quote', event_count: '1' },
    ], 'quote-reply contributes both comment and quote aggregates')

    const repeated = await runEngagementCompactionOnce(db as any, referenceMs)
    assert.deepEqual({ reactions: repeated.reactionRows, comments: repeated.commentRows }, { reactions: 0, comments: 0 })
    assert.equal(Number((await sql<{ count: string }>`SELECT count(*)::text AS count FROM feedgen_ops.engagement_retention_queue WHERE event_uri = 'orphan-event'`.execute(db)).rows[0].count), 1)

    await sql`DROP INDEX feedgen_ops.engagement_retention_queue_event_time_idx`.execute(db)
    await assert.rejects(runEngagementCompactionOnce(db as any, referenceMs), /requires a valid retention-queue event-time index/)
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

/**
 * Destructive disposable-DB rehearsal for migration 005 + bounded backfill.
 *
 * Run only against a throwaway database:
 *   FEEDGEN_TEST_DSN=postgresql://.../throwaway \
 *   FEEDGEN_LINK_COLUMNS_REHEARSAL=1 \
 *     npx ts-node scripts/test_link_columns_migration.ts
 */
import assert from 'assert'
import fs from 'fs'
import path from 'path'
import { Kysely, PostgresDialect, sql } from 'kysely'
import { Pool } from 'pg'
import { archiveHasCanonicalLinkUri } from '../src/archive-worker'
import { migrationProvider } from '../src/db/migrations'
import { runLinkColumnBackfill } from '../src/scripts/backfill-link-columns'

async function main() {
  const dsn = process.env.FEEDGEN_TEST_DSN
  if (!dsn || process.env.FEEDGEN_LINK_COLUMNS_REHEARSAL !== '1') {
    console.log('SKIP: set FEEDGEN_TEST_DSN and FEEDGEN_LINK_COLUMNS_REHEARSAL=1')
    return
  }

  const db = new Kysely<any>({
    dialect: new PostgresDialect({ pool: new Pool({ connectionString: dsn }) }),
  })

  try {
    await sql`DROP SCHEMA IF EXISTS research_archive CASCADE`.execute(db)
    await sql`DROP SCHEMA IF EXISTS public CASCADE`.execute(db)
    await sql`CREATE SCHEMA public`.execute(db)

    const migrations = await migrationProvider.getMigrations()
    await migrations['001'].up(db)

    for (let index = 1; index <= 5; index += 1) {
      await sql`
        INSERT INTO public.post (
          uri, cid, "indexedAt", "createdAt", author, text,
          "rootUri", "rootCid", "linkUrl", "linkTitle", "linkDescription"
        ) VALUES (
          ${`at://legacy-${index}`}, ${`cid-${index}`}, '2026-07-19T00:00:00Z',
          '2026-07-19T00:00:00Z', 'did:legacy', 'post', '', '',
          ${`https://example.com/${index}`}, ${`Legacy title ${index}`},
          ${`Legacy description ${index}`}
        )
      `.execute(db)
    }

    await sql`CREATE SCHEMA research_archive`.execute(db)
    await sql`
      CREATE TABLE research_archive.post_snapshot (
        post_uri text NOT NULL,
        cid text NOT NULL,
        link_url text,
        link_title text,
        link_description text,
        PRIMARY KEY (post_uri, cid)
      )
    `.execute(db)
    await sql`
      INSERT INTO research_archive.post_snapshot
        (post_uri, cid, link_url, link_title, link_description)
      VALUES
        ('at://archive-1', 'cid-1', 'https://example.com/archive-1', '', ''),
        ('at://archive-2', 'cid-2', 'https://example.com/archive-2', '', '')
    `.execute(db)
    assert.equal(await archiveHasCanonicalLinkUri(db), false)
    await sql`
      ALTER TABLE research_archive.post_snapshot ADD COLUMN link_uri integer
    `.execute(db)
    await assert.rejects(
      archiveHasCanonicalLinkUri(db),
      /post_snapshot\.link_uri schema mismatch: expected text/,
    )
    await sql`
      ALTER TABLE research_archive.post_snapshot DROP COLUMN link_uri
    `.execute(db)

    const migrationSource = fs.readFileSync(
      path.join(__dirname, '../src/db/migrations.ts'),
      'utf8',
    ).split("migrations['005_canonical_link_columns'] =", 2)[1].split('\nmigrations[', 1)[0]
    assert(migrationSource.includes("ADD COLUMN IF NOT EXISTS link_uri varchar NOT NULL DEFAULT ''"))
    assert(!migrationSource.includes('UPDATE public.post'))
    assert(!migrationSource.includes('UPDATE research_archive.post_snapshot'))
    assert(!migrationSource.includes('VALIDATE CONSTRAINT'))
    assert(!migrationSource.includes('ALTER COLUMN link_uri SET NOT NULL'))
    assert(migrationSource.includes("SET LOCAL lock_timeout = '2s'"))

    const runMigration005 = () => db.transaction().execute(
      (trx) => migrations['005_canonical_link_columns'].up(trx),
    )

    // A reader holding ACCESS SHARE blocks ALTER TABLE's ACCESS EXCLUSIVE lock.
    // The transaction-local timeout must fail quickly, roll back every partial
    // object, and leave the same pooled connection's setting unchanged.
    const lockerPool = new Pool({ connectionString: dsn, max: 1 })
    const locker = await lockerPool.connect()
    try {
      await locker.query('BEGIN')
      await locker.query('LOCK TABLE public.post IN ACCESS SHARE MODE')
      const startedAt = Date.now()
      await db.connection().execute(async (connectionDb) => {
        const before = await sql<{ lock_timeout: string }>`SHOW lock_timeout`
          .execute(connectionDb)
        await assert.rejects(
          connectionDb.transaction().execute(
            (trx) => migrations['005_canonical_link_columns'].up(trx),
          ),
          /canceling statement due to lock timeout/,
        )
        const elapsedMs = Date.now() - startedAt
        assert(elapsedMs >= 1_500, `lock timeout fired too early: ${elapsedMs}ms`)
        assert(elapsedMs < 5_000, `lock timeout was not bounded: ${elapsedMs}ms`)
        const after = await sql<{ lock_timeout: string }>`SHOW lock_timeout`
          .execute(connectionDb)
        assert.equal(after.rows[0].lock_timeout, before.rows[0].lock_timeout)
      })

      const partial = await sql<{ columns: string; trigger_function: string | null }>`
        SELECT
          count(*) FILTER (
            WHERE column_name IN ('link_uri', 'link_title', 'link_description')
          )::text AS columns,
          to_regprocedure('public.feedgen_sync_post_link_columns()')::text
            AS trigger_function
        FROM information_schema.columns
        WHERE table_schema = 'public' AND table_name = 'post'
      `.execute(db)
      assert.deepEqual(partial.rows[0], {
        columns: '0',
        trigger_function: null,
      })
    } finally {
      await locker.query('ROLLBACK')
      locker.release()
      await lockerPool.end()
    }

    await runMigration005()
    await runMigration005() // idempotency
    assert.equal(await archiveHasCanonicalLinkUri(db), true)

    // Existing heap rows expose the catalog default without being updated.
    const expanded = await sql<{
      link_uri: string
      link_title: string
      link_description: string
      linkUrl: string
      has_missing: boolean
    }>`
      SELECT p.link_uri, p.link_title, p.link_description, p."linkUrl",
             a.atthasmissing AS has_missing
      FROM public.post AS p
      CROSS JOIN pg_attribute AS a
      WHERE p.uri = 'at://legacy-1'
        AND a.attrelid = 'public.post'::regclass
        AND a.attname = 'link_uri'
    `.execute(db)
    assert.deepEqual(expanded.rows[0], {
      link_uri: '',
      link_title: '',
      link_description: '',
      linkUrl: 'https://example.com/1',
      has_missing: true,
    })
    const archiveExpanded = await sql<{ link_uri: string | null; link_url: string }>`
      SELECT link_uri, link_url FROM research_archive.post_snapshot
      WHERE post_uri = 'at://archive-1'
    `.execute(db)
    assert.deepEqual(archiveExpanded.rows[0], {
      link_uri: null,
      link_url: 'https://example.com/archive-1',
    })

    // Old and new writers are synchronized after the metadata-only expand.
    await sql`
      INSERT INTO public.post (
        uri, cid, "indexedAt", "createdAt", author, text,
        "rootUri", "rootCid", "linkUrl", "linkTitle", "linkDescription"
      ) VALUES (
        'at://old-writer', 'cid-old', '2026-07-19T00:00:00Z',
        '2026-07-19T00:00:00Z', 'did:old', 'post', '', '',
        'old-uri', 'old-title', 'old-description'
      )
    `.execute(db)
    await sql`
      INSERT INTO public.post (
        uri, cid, "indexedAt", "createdAt", author, text,
        "rootUri", "rootCid", link_uri, link_title, link_description,
        "linkUrl", "linkTitle", "linkDescription"
      ) VALUES (
        'at://new-writer', 'cid-new', '2026-07-19T00:00:00Z',
        '2026-07-19T00:00:00Z', 'did:new', 'post', '', '',
        'new-uri', 'new-title', 'new-description',
        'new-uri', 'new-title', 'new-description'
      )
    `.execute(db)
    const writerParity = await sql<{ mismatches: string }>`
      SELECT count(*)::text AS mismatches FROM public.post
      WHERE uri IN ('at://old-writer', 'at://new-writer')
        AND (
          link_uri IS DISTINCT FROM "linkUrl" OR
          link_title IS DISTINCT FROM "linkTitle" OR
          link_description IS DISTINCT FROM "linkDescription"
        )
    `.execute(db)
    assert.equal(writerParity.rows[0].mismatches, '0')

    // One bounded batch pauses with a stable cursor; resuming finishes the suffix.
    const first = await runLinkColumnBackfill(db, {
      target: 'post',
      batchSize: 2,
      maxBatches: 1,
      onProgress: () => undefined,
    })
    assert.equal(first.complete, false)
    assert.equal(first.scanned, 2)
    assert.equal(first.global_zero_mismatch, false)

    const resumed = await runLinkColumnBackfill(db, {
      target: 'post',
      batchSize: 2,
      afterUri: first.cursor_uri,
      onProgress: () => undefined,
    })
    assert.equal(resumed.complete, true)
    assert.equal(resumed.global_zero_mismatch, false)

    const zeroGate = await runLinkColumnBackfill(db, {
      target: 'post',
      batchSize: 3,
      verifyOnly: true,
      onProgress: () => undefined,
    })
    assert.equal(zeroGate.global_zero_mismatch, true)

    const archiveBackfill = await runLinkColumnBackfill(db, {
      target: 'archive',
      batchSize: 1,
      onProgress: () => undefined,
    })
    assert.equal(archiveBackfill.updated, 2)
    assert.equal(archiveBackfill.global_zero_mismatch, false)
    const archiveZeroGate = await runLinkColumnBackfill(db, {
      target: 'archive',
      batchSize: 1,
      verifyOnly: true,
      onProgress: () => undefined,
    })
    assert.equal(archiveZeroGate.global_zero_mismatch, true)

    // Simulate out-of-band corruption; the owner command must stop, not overwrite.
    await sql`SET session_replication_role = replica`.execute(db)
    await sql`
      UPDATE public.post
      SET link_uri = 'conflict'
      WHERE uri = 'at://legacy-1'
    `.execute(db)
    await sql`SET session_replication_role = origin`.execute(db)
    await assert.rejects(
      runLinkColumnBackfill(db, {
        target: 'post',
        batchSize: 10,
        onProgress: () => undefined,
      }),
      /link-column conflict at post uri=at:\/\/legacy-1 field=link_uri\/linkUrl/,
    )

    // The claim function must return text from the canonical varchar columns.
    // Use real migrated columns so a text-only queue fixture cannot mask a mismatch.
    const queueMigration = migrations['015_publisher_embedding_queue']
    const recoveryMigration = migrations['016_requeue_publisher_embeddings']
    const down = queueMigration.down
    const downRecovery = recoveryMigration.down
    assert(down)
    assert(downRecovery)
    await sql`CREATE SCHEMA IF NOT EXISTS feedgen_ops`.execute(db)
    const claimOwner = '00000000-0000-4000-8000-000000000001'
    for (let pass = 0; pass < 2; pass += 1) {
      await db.transaction().execute((trx) => queueMigration.up(trx))
      await db.transaction().execute((trx) => recoveryMigration.up(trx))
      await sql`UPDATE public.post SET author = 'did:other' WHERE uri = 'at://legacy-4'`.execute(db)
      await sql`INSERT INTO feedgen_ops.embedding_queue_publisher VALUES ('did:legacy')`.execute(db)
      await sql`
        UPDATE public.post
        SET text = ${`changed post ${pass}`}
        WHERE uri = 'at://legacy-2'
      `.execute(db)
      const claimed = await sql<{
        revision: string
        link_title: string
        link_description: string
        link_uri: string
      }>`
        SELECT revision, link_title, link_description, link_uri
        FROM feedgen_ops.claim_publisher_embeddings(${claimOwner}::uuid, 1, ARRAY['did:legacy']::varchar[])
      `.execute(db)
      assert.equal(claimed.rows.length, 1)
      const [job] = claimed.rows
      assert.equal(job.link_title, 'Legacy title 2')
      assert.equal(job.link_description, 'Legacy description 2')
      assert.equal(job.link_uri, 'https://example.com/2')
      const emptyClaim = await sql`
        SELECT uri FROM feedgen_ops.claim_publisher_embeddings(
          ${claimOwner}::uuid, 0, ARRAY['did:other']::varchar[]
        )
      `.execute(db)
      assert.equal(emptyClaim.rows.length, 0)
      const acked = await sql<{ count: string }>`
        SELECT feedgen_ops.ack_publisher_embeddings(${claimOwner}::uuid, ARRAY[${job.revision}]::bigint[]) AS count
      `.execute(db)
      assert.equal(acked.rows[0].count, '1')

      const requeue = () => sql<{ count: string }>`
        SELECT feedgen_ops.requeue_publisher_embeddings(
          ARRAY['at://legacy-2', 'at://legacy-2', 'at://legacy-4']::varchar[]
        ) AS count
      `.execute(db)
      assert.equal((await requeue()).rows[0].count, '1')
      const reclaimed = await sql<{ revision: string }>`
        SELECT revision
        FROM feedgen_ops.claim_publisher_embeddings(${claimOwner}::uuid, 1, ARRAY['did:legacy']::varchar[])
      `.execute(db)
      assert.equal(reclaimed.rows.length, 1)
      assert(BigInt(reclaimed.rows[0].revision) > BigInt(job.revision))
      assert.equal((await requeue()).rows[0].count, '0')
      const retained = await sql<{ owner: string; revision: string }>`
        SELECT owner, revision FROM feedgen_ops.embedding_queue WHERE uri = 'at://legacy-2'
      `.execute(db)
      assert.deepEqual(retained.rows, [{ owner: claimOwner, revision: reclaimed.rows[0].revision }])
      await sql`
        SELECT feedgen_ops.ack_publisher_embeddings(
          ${claimOwner}::uuid, ARRAY[${reclaimed.rows[0].revision}]::bigint[]
        )
      `.execute(db)
      await assert.rejects(sql`
        SELECT feedgen_ops.requeue_publisher_embeddings(array_fill('at://legacy-2'::varchar, ARRAY[101]))
      `.execute(db), /at most 100 URIs/)

      await sql`
        UPDATE public.post SET "indexedAt" = 'bad-receipt' WHERE uri = 'at://legacy-3'
      `.execute(db)
      const quarantined = await sql<{ quarantined: boolean }>`
        SELECT NOT isfinite(ready_at) AS quarantined
        FROM feedgen_ops.embedding_queue
        WHERE uri = 'at://legacy-3'
      `.execute(db)
      assert.equal(quarantined.rows[0]?.quarantined, true)
      const invalidClaim = await sql`
        SELECT uri FROM feedgen_ops.claim_publisher_embeddings(
          ${claimOwner}::uuid, 1, ARRAY['did:legacy']::varchar[]
        )
      `.execute(db)
      assert.equal(invalidClaim.rows.length, 0)
      await db.transaction().execute(async (trx) => {
        await sql`SET LOCAL DateStyle = 'ISO, MDY'`.execute(trx)
        await sql`
          UPDATE public.post SET "indexedAt" = '02/13/2026' WHERE uri = 'at://legacy-3'
        `.execute(trx)
      })
      const resumedClaim = await db.transaction().execute(async (trx) => {
        await sql`SET LOCAL DateStyle = 'ISO, DMY'`.execute(trx)
        return sql<{ revision: string; created_at_ns: string }>`
          SELECT revision, created_at_ns FROM feedgen_ops.claim_publisher_embeddings(
            ${claimOwner}::uuid, 1, ARRAY['did:legacy']::varchar[]
          )
        `.execute(trx)
      })
      assert.equal(resumedClaim.rows.length, 1)
      assert.equal(
        BigInt(resumedClaim.rows[0].created_at_ns),
        BigInt(Date.parse('2026-02-13T00:00:00Z')) * BigInt(1_000_000),
      )
      await sql`
        SELECT feedgen_ops.ack_publisher_embeddings(
          ${claimOwner}::uuid, ARRAY[${resumedClaim.rows[0].revision}]::bigint[]
        )
      `.execute(db)
      await sql`
        UPDATE feedgen_ops.embedding_queue_publisher
        SET capture_until = statement_timestamp() - interval '1 second'
      `.execute(db)
      await sql`UPDATE public.post SET text = 'after expiration' WHERE uri = 'at://legacy-2'`.execute(db)
      const expiredCapture = await sql`SELECT uri FROM feedgen_ops.embedding_queue`.execute(db)
      assert.equal(expiredCapture.rows.length, 0)
      assert.equal((await requeue()).rows[0].count, '0')
      await db.transaction().execute((trx) => downRecovery(trx))
      await db.transaction().execute((trx) => down(trx))
    }

    console.log('rolling canonical link column migration/backfill rehearsal passed')
  } finally {
    await db.destroy()
  }
}

main().catch((error) => {
  console.error(error)
  process.exit(1)
})

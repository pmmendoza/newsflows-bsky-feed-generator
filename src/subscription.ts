import {
  OutputSchema as RepoEvent,
  isCommit,
} from './lexicon/types/com/atproto/sync/subscribeRepos'
import { FirehoseSubscriptionBase, getOpsByType } from './util/subscription'
import {
  buildRetentionQueueRows,
  getIngestionScope,
  ScopedShadowEvidenceAccumulator,
  scopedIngestionEnabled,
  scopedIngestionShadowEnabled,
  shouldAdmitPostForScope,
  shouldAdmitEngagementForScope,
  trackSubscriberActivityEnabled,
  restrictPublisherEngagementToSubscribersEnabled,
} from './util/ingestion-scope'
import { dualWriteLinkFields } from './util/link-fields'
import {
  resolveActiveContentTimeContract,
  SupportedContentTimeVersion,
  validateContentTime,
} from './util/content-time'

const recordBytes = (record: unknown): number => {
  try {
    return Buffer.byteLength(JSON.stringify(record ?? null), 'utf8')
  } catch {
    return 0
  }
}

// for saving embedded preview cards
function isExternalEmbed(embed: any): embed is { external: { uri: string, title: string, description: string } } {
  return embed && embed.external && typeof embed.external.uri === 'string';
}

function isPostUri(uri: string): boolean {
  return /^at:\/\/[^/]+\/app\.bsky\.feed\.post\//.test(uri)
}

function getQuotedRecord(embed: any): { uri: string; cid: string } | null {
  if (!embed) return null

  const direct = embed.record
  if (direct && typeof direct.uri === 'string') {
    return {
      uri: direct.uri,
      cid: typeof direct.cid === 'string' ? direct.cid : '',
    }
  }

  const withMedia = embed.record?.record
  if (withMedia && typeof withMedia.uri === 'string') {
    return {
      uri: withMedia.uri,
      cid: typeof withMedia.cid === 'string' ? withMedia.cid : '',
    }
  }

  return null
}

// Helper function to sanitize strings for PostgreSQL
function sanitizeForPostgres(text: string | null | undefined): string {
  if (text === null || text === undefined) return '';
  // Remove null bytes which cause PostgreSQL errors
  return text.replace(/\0/g, '');
}

export class FirehoseSubscription extends FirehoseSubscriptionBase {
  private readonly scopedShadowEvidence = new ScopedShadowEvidenceAccumulator()

  async handleEvent(evt: RepoEvent) {
    if (!isCommit(evt)) return

    let activeContractVersion: SupportedContentTimeVersion
    try {
      activeContractVersion = await resolveActiveContentTimeContract(this.db)
    } catch (err) {
      console.error(
        `[${new Date().toISOString()}] - subscription: failed to resolve active content-time contract; skipping batch writes. error=${
          err instanceof Error ? err.message : String(err)
        }`,
      )
      return
    }

    const ops = await getOpsByType(evt)

    const scopedIngestion = scopedIngestionEnabled()
    const scopedIngestionShadow = !scopedIngestion && scopedIngestionShadowEnabled()
    const trackSubscriberActivity = scopedIngestion && trackSubscriberActivityEnabled()
    const restrictPublisherEngagementToSubscribers =
      scopedIngestion && restrictPublisherEngagementToSubscribersEnabled()

    const scope =
      scopedIngestion || scopedIngestionShadow
        ? await getIngestionScope(this.db)
        : null

    const shouldStorePost = (create: { author: string; record: any }): boolean => {
      if (!scopedIngestion || !scope) return true
      return shouldAdmitPostForScope(
        scope,
        create.author,
        create.record?.reply?.root?.uri,
        getQuotedRecord(create.record?.embed)?.uri,
        trackSubscriberActivity,
      )
    }

    const shouldStoreEngagement = (
      create: { author: string; record: any },
    ): boolean => {
      const subjectUri = create.record?.subject?.uri
      return shouldStoreEngagementFor(create.author, subjectUri)
    }

    const shouldStoreEngagementFor = (
      author: string,
      subjectUri: string | null | undefined,
    ): boolean => {
      if (!subjectUri || !isPostUri(subjectUri)) return false
      if (!scopedIngestion || !scope) return true

      return shouldAdmitEngagementForScope(
        scope,
        author,
        subjectUri,
        trackSubscriberActivity,
        restrictPublisherEngagementToSubscribers,
      )
    }

    const shadowRecord = (
      author: string,
      targetUri: string | undefined,
      alternateTargetUri: string | undefined,
      record: unknown,
    ) => {
      if (!scopedIngestionShadow || !scope) return
      this.scopedShadowEvidence.add(
        scope,
        author,
        targetUri,
        recordBytes(record),
        alternateTargetUri,
      )
    }

    for (const create of ops.posts.creates) {
      const quoted = getQuotedRecord(create.record?.embed)
      shadowRecord(
        create.author,
        create.record?.reply?.root?.uri ?? create.uri,
        quoted?.uri,
        create.record,
      )
    }
    for (const create of ops.reposts.creates) {
      shadowRecord(create.author, create.record?.subject?.uri, undefined, create.record)
    }
    for (const create of ops.likes.creates) {
      shadowRecord(create.author, create.record?.subject?.uri, undefined, create.record)
    }

    // This logs the text of every post off the firehose.
    // Just for fun :)
    // Delete before actually using
    // for (const post of ops.posts.creates) {
    //   console.log(post.record.text)
    // }


    const postsToDelete = ops.posts.deletes.map((del) => del.uri)
    const postsToCreate = ops.posts.creates
      .filter(shouldStorePost)
      .map((create) => {
        const postIndexedAt = new Date().toISOString()
        const contentTime = validateContentTime(
          create.record.createdAt,
          postIndexedAt,
          activeContractVersion,
        )
        const external = create.record.embed && isExternalEmbed(create.record.embed)
          ? create.record.embed.external
          : null
        return {
          uri: create.uri,
          cid: create.cid,
          indexedAt: postIndexedAt,
          createdAt: contentTime.legacy_created_at,
          created_at_source_raw: contentTime.created_at_source_raw,
          content_time_utc: contentTime.content_time_utc,
          content_time_status: contentTime.content_time_status,
          content_time_clamp_reason: contentTime.content_time_clamp_reason,
          content_time_validator_version: contentTime.content_time_validator_version,
          author: create.author,
          text: sanitizeForPostgres(create.record.text),
          rootUri: create.record.reply?.root?.uri || "",
          rootCid: create.record.reply?.root?.cid || "",
          // extract preview card info if present
          ...dualWriteLinkFields({
            link_uri: external?.uri ?? '',
            link_title: sanitizeForPostgres(external?.title),
            link_description: sanitizeForPostgres(external?.description),
          }),
        }
      })

      
    // likes + reposts + quotes = engagement
    const engagementsToDelete = ops.reposts.deletes.map((del) => del.uri).concat(
      ops.likes.deletes.map((del) => del.uri)
    ).concat(
      ops.posts.deletes.map((del) => del.uri)
    )
    const engagementsToCreate = ops.reposts.creates
      .filter(shouldStoreEngagement)
      .map((create) => {
        const engIndexedAt = new Date().toISOString()
        const contentTime = validateContentTime(
          create.record.createdAt,
          engIndexedAt,
          activeContractVersion,
        )
        return {
          uri: create.uri,
          cid: create.cid,
          subjectUri: create.record.subject.uri,
          subjectCid: create.record.subject.cid,
          type: 1,
          indexedAt: engIndexedAt,
          createdAt: contentTime.legacy_created_at,
          created_at_source_raw: contentTime.created_at_source_raw,
          content_time_utc: contentTime.content_time_utc,
          content_time_status: contentTime.content_time_status,
          content_time_clamp_reason: contentTime.content_time_clamp_reason,
          content_time_validator_version: contentTime.content_time_validator_version,
          author: create.author,
        }
      }).concat(
        ops.likes.creates
          .filter(shouldStoreEngagement)
          .map((create) => {
            const engIndexedAt = new Date().toISOString()
            const contentTime = validateContentTime(
              create.record.createdAt,
              engIndexedAt,
              activeContractVersion,
            )
            return {
              uri: create.uri,
              cid: create.cid,
              subjectUri: create.record.subject.uri,
              subjectCid: create.record.subject.cid,
              type: 2,
              indexedAt: engIndexedAt,
              createdAt: contentTime.legacy_created_at,
              created_at_source_raw: contentTime.created_at_source_raw,
              content_time_utc: contentTime.content_time_utc,
              content_time_status: contentTime.content_time_status,
              content_time_clamp_reason: contentTime.content_time_clamp_reason,
              content_time_validator_version: contentTime.content_time_validator_version,
              author: create.author,
            }
          })
      ).concat(
        ops.posts.creates
          .flatMap((create) => {
            const quoted = getQuotedRecord(create.record?.embed)
            if (!quoted) return []
            if (!shouldStoreEngagementFor(create.author, quoted.uri)) return []
            const engIndexedAt = new Date().toISOString()
            const contentTime = validateContentTime(
              create.record.createdAt,
              engIndexedAt,
              activeContractVersion,
            )
            return [{
              uri: create.uri,
              cid: create.cid,
              subjectUri: quoted.uri,
              subjectCid: quoted.cid,
              type: 3,
              indexedAt: engIndexedAt,
              createdAt: contentTime.legacy_created_at,
              created_at_source_raw: contentTime.created_at_source_raw,
              content_time_utc: contentTime.content_time_utc,
              content_time_status: contentTime.content_time_status,
              content_time_clamp_reason: contentTime.content_time_clamp_reason,
              content_time_validator_version: contentTime.content_time_validator_version,
              author: create.author,
            }]
          })
      )

    await this.db.transaction().execute(async (trx) => {
      if (postsToDelete.length > 0) {
        await trx.deleteFrom('feedgen_ops.engagement_retention_queue')
          .where('source_kind', '=', 'comment')
          .where('event_uri', 'in', postsToDelete)
          .execute()
        await trx.deleteFrom('post').where('uri', 'in', postsToDelete).execute()
      }
      if (engagementsToDelete.length > 0) {
        await trx.deleteFrom('feedgen_ops.engagement_retention_queue')
          .where('source_kind', '=', 'engagement')
          .where('event_uri', 'in', engagementsToDelete)
          .execute()
        await trx.deleteFrom('engagement').where('uri', 'in', engagementsToDelete).execute()
      }

      const insertedPostUris = new Set<string>()
      if (postsToCreate.length > 0) {
        const inserted = await trx.insertInto('post')
          .values(postsToCreate)
          .onConflict((oc) => oc.doNothing())
          .returning('uri')
          .execute()
        for (const row of inserted) insertedPostUris.add(row.uri)
      }

      const insertedEngagementUris = new Set<string>()
      if (engagementsToCreate.length > 0) {
        const inserted = await trx.insertInto('engagement')
          .values(engagementsToCreate)
          .onConflict((oc) => oc.doNothing())
          .returning('uri')
          .execute()
        for (const row of inserted) insertedEngagementUris.add(row.uri)
      }

      if (scopedIngestion && scope) {
        const queueRows = buildRetentionQueueRows(
          scope,
          insertedPostUris,
          postsToCreate,
          insertedEngagementUris,
          engagementsToCreate,
        )

        if (queueRows.length > 0) {
          await trx.insertInto('feedgen_ops.engagement_retention_queue')
            .values(queueRows)
            .onConflict((oc) => oc.doNothing())
            .execute()
        }
      }
    })

    if (scopedIngestionShadow) {
      const shadowCounts = this.scopedShadowEvidence.takeIfDue()
      if (!shadowCounts) return
      const admitted = (['participant_actor', 'publisher_actor', 'publisher_target', 'followed_target'] as const)
        .reduce((sum, rule) => ({
          rows: sum.rows + shadowCounts[rule].rows,
          bytes: sum.bytes + shadowCounts[rule].bytes,
        }), { rows: 0, bytes: 0 })
      console.log(JSON.stringify({
        event: 'scoped_ingestion_shadow',
        mode: 'observe_only',
        admitted,
        discarded: shadowCounts.discarded,
        rules: shadowCounts,
      }))
    }
  }
}

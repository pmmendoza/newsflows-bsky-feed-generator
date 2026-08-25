import assert from 'assert'
import {
  type IngestionScope,
  ScopedShadowEvidenceAccumulator,
  addScopedShadowEvidence,
  buildRetentionQueueRows,
  classifyScopedAdmissionRule,
  emptyScopedShadowCounts,
  publicTargetRetentionManagedForScope,
  shouldAdmitEngagementForScope,
  shouldAdmitPostForScope,
  scopedIngestionShadowEnabled,
} from '../src/util/ingestion-scope'

const participant = 'did:plc:participant'
const publisher = 'did:plc:publisher'
const followed = 'did:plc:followed'
const unrelated = 'did:plc:unrelated'
const randomActor = 'did:plc:random'
const post = (did: string) => `at://${did}/app.bsky.feed.post/post`

const scope: IngestionScope = {
  allowlistedAuthorDids: new Set([publisher, followed]),
  publisherDids: new Set([publisher]),
  observedParticipantDids: new Set([participant]),
}

assert.equal(shouldAdmitEngagementForScope(scope, participant, post(unrelated), true, false), true)
assert.equal(shouldAdmitEngagementForScope(scope, publisher, post(unrelated), true, false), true)
assert.equal(shouldAdmitEngagementForScope(scope, randomActor, post(publisher), true, false), true)
assert.equal(shouldAdmitEngagementForScope(scope, randomActor, post(followed), true, false), true)
assert.equal(shouldAdmitEngagementForScope(scope, randomActor, post(unrelated), true, false), false)
assert.equal(publicTargetRetentionManagedForScope(scope, randomActor, post(followed)), true)
assert.equal(publicTargetRetentionManagedForScope(scope, participant, post(followed)), true)
assert.equal(publicTargetRetentionManagedForScope(scope, publisher, post(followed)), true)
assert.equal(publicTargetRetentionManagedForScope(scope, randomActor, post(unrelated)), false)
assert.equal(classifyScopedAdmissionRule(scope, participant, post(unrelated)), 'participant_actor')
assert.equal(classifyScopedAdmissionRule(scope, publisher, post(unrelated)), 'publisher_actor')
assert.equal(classifyScopedAdmissionRule(scope, randomActor, post(publisher)), 'publisher_target')
assert.equal(classifyScopedAdmissionRule(scope, randomActor, post(followed)), 'followed_target')
assert.equal(classifyScopedAdmissionRule(scope, randomActor, post(unrelated)), 'discarded')
assert.equal(shouldAdmitPostForScope(scope, randomActor, post(unrelated), null, true), false, 'reply parent cannot admit when root is unrelated')
assert.equal(shouldAdmitPostForScope(scope, randomActor, null, post(followed), true), true, 'direct quoted target admits quote post')
assert.equal(
  shouldAdmitPostForScope(scope, randomActor, post(unrelated), post(followed), true),
  true,
  'quote-reply admits when quoted target is allowlisted even if root is unrelated',
)

const shadow = emptyScopedShadowCounts()
addScopedShadowEvidence(shadow, scope, participant, post(unrelated), 11)
addScopedShadowEvidence(shadow, scope, randomActor, post(publisher), 13)
addScopedShadowEvidence(shadow, scope, randomActor, post(unrelated), 17)
assert.deepEqual(shadow.participant_actor, { rows: 1, bytes: 11 })
assert.deepEqual(shadow.publisher_target, { rows: 1, bytes: 13 })
assert.deepEqual(shadow.discarded, { rows: 1, bytes: 17 })

const accumulatedShadow = new ScopedShadowEvidenceAccumulator(60_000, 2)
accumulatedShadow.add(scope, randomActor, post(unrelated), 19, post(followed), 1_000)
assert.equal(accumulatedShadow.takeIfDue(1_001), null, 'shadow evidence is not emitted per record')
accumulatedShadow.add(scope, randomActor, post(unrelated), 23, undefined, 1_002)
assert.deepEqual(accumulatedShadow.takeIfDue(1_002), {
  participant_actor: { rows: 0, bytes: 0 },
  publisher_actor: { rows: 0, bytes: 0 },
  publisher_target: { rows: 0, bytes: 0 },
  followed_target: { rows: 1, bytes: 19 },
  discarded: { rows: 1, bytes: 23 },
}, 'shadow evidence emits at the bounded row threshold and resets')
assert.equal(accumulatedShadow.takeIfDue(1_002), null)
accumulatedShadow.add(scope, randomActor, post(publisher), 29, undefined, 2_000)
assert.deepEqual(accumulatedShadow.takeIfDue(62_000)?.publisher_target, { rows: 1, bytes: 29 }, 'shadow evidence emits after the interval')

const queueRows = buildRetentionQueueRows(
  scope,
  new Set(['comment-new']),
  [{ uri: 'comment-new', rootUri: post(followed), author: publisher, createdAt: '2026-08-01T00:00:00Z' }],
  new Set(['publisher-new']),
  [
    { uri: 'publisher-new', subjectUri: post(followed), author: publisher, createdAt: '2026-08-01T00:00:00Z', type: 2 },
    { uri: 'replayed-existing', subjectUri: post(followed), author: randomActor, createdAt: '2026-08-01T00:00:00Z', type: 2 },
  ],
)
assert.deepEqual(queueRows.map((row) => row.event_uri).sort(), ['comment-new', 'publisher-new'])

const quoteReplyRows = buildRetentionQueueRows(
  scope,
  new Set(['quote-reply']),
  [{ uri: 'quote-reply', rootUri: post(followed), author: randomActor, createdAt: '2026-08-01T00:00:00Z' }],
  new Set(['quote-reply']),
  [{ uri: 'quote-reply', subjectUri: post(publisher), author: randomActor, createdAt: '2026-08-01T00:00:00Z', type: 3 }],
)
assert.deepEqual(
  quoteReplyRows.map((row) => [row.source_kind, row.aggregate_kind]),
  [['comment', 'comment'], ['engagement', 'quote']],
  'quote-reply queues both independent aggregate contributions',
)

delete process.env.FEEDGEN_SCOPED_INGESTION_SHADOW
assert.equal(scopedIngestionShadowEnabled(), false)
process.env.FEEDGEN_SCOPED_INGESTION_SHADOW = 'true'
assert.equal(scopedIngestionShadowEnabled(), true)
delete process.env.FEEDGEN_SCOPED_INGESTION_SHADOW

console.log('OK: engagement ingestion four-bucket predicate')

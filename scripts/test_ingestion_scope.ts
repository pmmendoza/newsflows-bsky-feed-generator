import assert from 'assert'
import {
  type IngestionScope,
  publicTargetRetentionManagedForScope,
  shouldAdmitEngagementForScope,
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
assert.equal(publicTargetRetentionManagedForScope(scope, publisher, post(followed)), false)
assert.equal(publicTargetRetentionManagedForScope(scope, randomActor, post(unrelated)), false)

console.log('OK: engagement ingestion four-bucket predicate')

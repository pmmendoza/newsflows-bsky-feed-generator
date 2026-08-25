import assert from 'assert'
import {
  type IngestionScope,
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

console.log('OK: engagement ingestion four-bucket predicate')

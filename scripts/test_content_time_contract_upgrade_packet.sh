#!/usr/bin/env bash
set -euo pipefail
dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
packet=$dir/content_time_contract_upgrade_packet.sh
bash -n "$packet"
must() { grep -Fq -- "$1" "$packet" || { echo "missing: $1" >&2; exit 1; }; }
must 'RKEYS=newsflow-nl-2,newsflow-fr-2,newsflow-cz-2,newsflow-ir-2,newsflow-be-k,newsflow-be-m'
must "fields.length!==1||fields[0]!=='content_time_contract_version'"
must 'check(j.atomic_change_set.request_body,from,to);check(j.atomic_change_set.rollback_request_body,to,from)'
must "j.blockers[0].code==='feedgen-projection-blocked'"
must "x.code==='catalog-ranker-feed-time-contract-mismatch'"
must 'catalog_sync_apply "$SOURCE_ROOT"'
must '--source-root "$1/config/newsflows/catalogs"'
must '--bsr-effective-config-json "$BSR_EFFECTIVE_CONFIG_JSON"'
must 'post_bulk "$E/feedgen-forward.json" 03-feedgen-forward-apply'
must 'revalidate_runner migrate-prepare'
must 'revalidate_runner migrate-freeze'
grep -Fq -- '--batch-size "$MIGRATION_BATCH_SIZE"' "$dir/content_time_revalidate_packet.sh"
must 'TIMER_STATE_LABEL="resume-$attempt"'
must 'ALLOW_FTFU1_OVERLAP_NORMALIZATION'
must 'revalidate_runner migrate-normalize-overlap'
must 'TIMER_STATE_LABEL=$label'
must 'bind_activation_floor'
must 'bind_catalog_commit_floor'
must 'feed_catalog_history h ON h.rkey=c.rkey AND h.revision=c.catalog_revision'
must 'native_tail_to_completion'
must 'migrate-native-tail-rollback'
must 'revalidate_runner migrate-native-tail-plan'
must 'gate_v2_engagement_projection engagement-v2-projection-preflight'
must 'gate_v2_engagement_projection engagement-v2-projection-apply'
must 'gate_v2_engagement_projection engagement-v2-projection-rollback'
[[ $(grep -F "date -u -d '12 hours ago'" "$packet" | wc -l | tr -d ' ') == 2 ]]
! grep -Fq -- "date -u -d '10 minutes ago'" "$packet"
must "'projected_v3_to_v2_valid','projected_v3_to_v2_invalid','semantic_incompatible'"
must "j.science_eligible!==true||v.semantic_incompatible!==0"
! grep -Fq -- 'v.projected_v3_to_v2_invalid!==0' "$packet"
must 'response_sha256:crypto.createHash'
! grep -Fq -- 'emit "$name.json" <"$response"' "$packet"
must 'forward_to_completion'
must 'FTFU1_MAX_RESUMABLE_INVOCATIONS=${FTFU1_MAX_RESUMABLE_INVOCATIONS:-12}'
must 'max_resumable_invocations=$FTFU1_MAX_RESUMABLE_INVOCATIONS'
must 'MIGRATION_TAIL_STABILITY_SECONDS=${MIGRATION_TAIL_STABILITY_SECONDS:-5}'
must 'MIGRATION_TAIL_STABILITY_SECONDS=$MIGRATION_TAIL_STABILITY_SECONDS'
must "grep -Fxq 'status=complete'"
must 'stable_marker_sha256=$stable_sha'
must '"$REVALIDATE" "$@"'
must 'EXPECTED_REVALIDATE_RUNNER_SHA'
must 'EXPECTED_SHA=$PACKET_SOURCE_SHA'
must 'x-feedgen-source: $FEEDGEN_SHA'
must 'assert_packet_tree'
must 'assert_runtime_provenance'
must 'sleep "${DRAIN_INTERVAL_SECONDS:-60}"'
must 'post_bulk "$E/feedgen-rollback.json" 01-feedgen-rollback-v3-to-v2'
must 'assert_rollback_ready_files'
must 'revalidate_runner migrate-rollback apply reverse'
must 'revalidate_runner migrate-secret-scan'
must 'revalidate_runner migrate-finalize'
! grep -Fq -- 'PREREG_POST_MAIN' "$packet"
! grep -Fq -- 'PREREG_POST_BE' "$packet"
[[ $(grep '^RKEYS=' "$packet" | cut -d= -f2 | tr ',' '\n' | sort -u | wc -l | tr -d ' ') == 6 ]]
line() { grep -nF -- "$1" "$packet" | tail -1 | cut -d: -f1; }
first_line() { grep -nF -- "$1" "$packet" | head -1 | cut -d: -f1; }
(( $(line 'catalog_sync_apply "$SOURCE_ROOT"') < $(line 'post_bulk "$E/feedgen-forward.json" 03-feedgen-forward-apply') ))
(( $(line 'revalidate_runner migrate-prepare') < $(line 'post_bulk "$E/feedgen-forward.json" 03-feedgen-forward-apply') ))
(( $(line 'bind_activation_floor') + 1 == $(line 'post_bulk "$E/feedgen-forward.json" 03-feedgen-forward-apply') ))
(( $(line 'post_bulk "$E/feedgen-forward.json" 03-feedgen-forward-apply') < $(line 'bind_catalog_commit_floor') ))
(( $(line 'post_bulk "$E/feedgen-forward.json" 03-feedgen-forward-apply') < $(line 'revalidate_runner migrate-native-tail-plan') ))
(( $(line 'post_bulk "$E/feedgen-forward.json" 03-feedgen-forward-apply') < $(line 'revalidate_runner migrate-freeze') ))
(( $(first_line '  revalidate_runner migrate-freeze') < $(first_line '  forward_to_completion') ))
(( $(line 'post_bulk "$E/feedgen-forward.json" 03-feedgen-forward-apply') < $(line 'forward_to_completion') ))
(( $(line 'assert_rollback_ready_files') < $(line 'post_bulk "$E/feedgen-rollback.json" 01-feedgen-rollback-v3-to-v2') ))
(( $(line 'post_bulk "$E/feedgen-rollback.json" 01-feedgen-rollback-v3-to-v2') < $(line 'revalidate_runner migrate-rollback apply reverse') ))

# Execute the delegated runner's boundary functions: exactly two global
# migration targets, both at the single widest storage horizon. IR remains a
# separately scoped preview inside that runner, never a migration target.
runner=$dir/content_time_revalidate_packet.sh
tmp=$(mktemp -d)
mkdir "$tmp/rollback-ready"
set +e
FTFU1_TEST_MODE=1 E="$tmp/rollback-ready" bash "$packet" test-rollback-ready >/dev/null 2>&1
rollback_not_ready_rc=$?
set -e
[[ $rollback_not_ready_rc == 2 ]]
printf '{}\n' >"$tmp/rollback-ready/rollback-catalog-sync-dryrun.json"
printf '{}\n' >"$tmp/rollback-ready/rollback-post-preview.json"
while IFS= read -r rk; do printf '{}\n' >"$tmp/rollback-ready/rollback-dryrun-$rk.json"; done < <(tr ',' '\n' <<<'newsflow-nl-2,newsflow-fr-2,newsflow-cz-2,newsflow-ir-2,newsflow-be-k,newsflow-be-m')
FTFU1_TEST_MODE=1 E="$tmp/rollback-ready" bash "$packet" test-rollback-ready
git -C "$tmp" init -q packet-tree
git -C "$tmp/packet-tree" -c user.name=test -c user.email=test@example.invalid commit --allow-empty -qm fixture
packet_tree_sha=$(git -C "$tmp/packet-tree" rev-parse HEAD)
mkdir "$tmp/tree-evidence"
FTFU1_TEST_MODE=1 E="$tmp/tree-evidence" TREE="$tmp/packet-tree" PACKET_SOURCE_SHA="$packet_tree_sha" bash "$packet" test-packet-tree-binding
set +e
FTFU1_TEST_MODE=1 E="$tmp/tree-evidence" TREE="$tmp/packet-tree" PACKET_SOURCE_SHA=0000000000000000000000000000000000000000 bash "$packet" test-packet-tree-binding >/dev/null 2>&1
tree_rc=$?
set -e
[[ $tree_rc == 2 ]]
mkdir "$tmp/runtime-mock"
cat >"$tmp/runtime-mock/sudo" <<'SH'
#!/usr/bin/env bash
[[ ${1:-} == -n ]] && shift
exec "$@"
SH
cat >"$tmp/runtime-mock/docker" <<'SH'
#!/usr/bin/env bash
[[ "$1 $2" == 'image inspect' ]] || exit 9
echo "$MOCK_IMAGE_REVISION"
SH
chmod +x "$tmp/runtime-mock/sudo" "$tmp/runtime-mock/docker"
runtime_sha=1111111111111111111111111111111111111111
PATH="$tmp/runtime-mock:$PATH" MOCK_IMAGE_REVISION="$runtime_sha" FTFU1_TEST_MODE=1 E="$tmp/tree-evidence" EXPECTED_IMAGE=fixture FEEDGEN_SHA="$runtime_sha" bash "$packet" test-runtime-provenance
set +e
PATH="$tmp/runtime-mock:$PATH" MOCK_IMAGE_REVISION=2222222222222222222222222222222222222222 FTFU1_TEST_MODE=1 E="$tmp/tree-evidence" EXPECTED_IMAGE=fixture FEEDGEN_SHA="$runtime_sha" bash "$packet" test-runtime-provenance >/dev/null 2>&1
runtime_rc=$?
set -e
[[ $runtime_rc == 2 ]]
mkdir -p "$tmp/resume-tree/scripts" "$tmp/resume-tree/dist/tools" "$tmp/resume-tree/dist/util" "$tmp/resume-evidence"
cat >"$tmp/resume-tree/scripts/content_time_revalidate_packet.sh" <<'SH'
#!/usr/bin/env bash
label=$2
case "$1" in
  migrate-apply)
    echo "$label" >>"$E/coordinator-labels.txt"
    printf '{"revalidation":{"complete":true,"skipped_cas":0}}\n' >"$E/migrate-post-apply-$label.json";;
  migrate-readback)
    echo 'readback' >>"$E/coordinator-labels.txt"
    printf 'status=complete\ntransition=newsflows-content-time/v2->newsflows-content-time/v3\nstable_marker_sha256=%s\n' "$(sha256sum "$E/migrate-stable-population.txt" | cut -d' ' -f1)" >"$E/migrate-readback-1.txt";;
  migrate-native-tail-rollback)
    echo "$label" >>"$E/native-coordinator-labels.txt"
    if [[ $label == native-1 ]]; then printf '{}\n' >"$E/native-post-apply-$label.json"; exit 3; fi
    printf 'complete=true\n' >"$E/native-tail-readback.txt";;
  *) exit 9;;
esac
SH
touch "$tmp/resume-tree/dist/tools/backfill-publisher-posts.js" "$tmp/resume-tree/dist/util/content-time.js"
chmod +x "$tmp/resume-tree/scripts/content_time_revalidate_packet.sh"
git -C "$tmp/resume-tree" init -q
git -C "$tmp/resume-tree" add .
git -C "$tmp/resume-tree" -c user.name=test -c user.email=test@example.invalid commit -qm fixture
resume_tree_sha=$(git -C "$tmp/resume-tree" rev-parse HEAD)
printf '{"revalidation":{"complete":false,"skipped_cas":0}}\n' >"$tmp/resume-evidence/migrate-post-apply-forward-1.json"
printf '{}\n' >"$tmp/resume-evidence/migrate-post-preview-before-forward-1.json"
printf 'fixture=resume\n' >"$tmp/resume-evidence/migrate-stable-population.txt"
hex64=1111111111111111111111111111111111111111111111111111111111111111
PATH="$tmp/runtime-mock:$PATH" FTFU1_TEST_MODE=1 E="$tmp/resume-evidence" \
  SOURCE_ROOT="$tmp/packet-tree" SOURCE_SHA="$packet_tree_sha" SOURCE_CATALOG_SHA="$hex64" \
  ROLLBACK_SOURCE_ROOT="$tmp/packet-tree" ROLLBACK_SOURCE_SHA="$packet_tree_sha" ROLLBACK_CATALOG_SHA="$hex64" \
  TREE="$tmp/resume-tree" PACKET_SOURCE_SHA="$resume_tree_sha" FEEDGEN_SHA="$runtime_sha" \
  EXPECTED_DIST_SHA="$hex64" EXPECTED_CT_SHA="$hex64" EXPECTED_IMAGE_CT_SHA="$hex64" EXPECTED_IMAGE=fixture \
  EXPECTED_TOOL_REFS=x EXPECTED_RUNNER_SHA="$hex64" EXPECTED_REVALIDATE_RUNNER_SHA="$hex64" BSR_EFFECTIVE_CONFIG_JSON=x \
  PACKET_PATH="$packet" PACKET_SHA="$hex64" SINCE_MAIN=2026-08-18T00:00:00.000Z \
  SINCE_BE=2026-08-11T00:00:00.000Z SINCE_ENGAGEMENT=2026-08-11T00:00:00.000Z \
  bash "$packet" test-forward-resume
grep -Fxq 'forward-2' "$tmp/resume-evidence/coordinator-labels.txt"
grep -Fxq 'readback' "$tmp/resume-evidence/coordinator-labels.txt"
[[ -s "$tmp/resume-evidence/migrate-post-apply-forward-2.json" ]]
[[ -s "$tmp/resume-evidence/migrate-readback-1.txt" ]]

# A bounded ceiling may continue an existing evidence root past five labels;
# it must preserve all prior receipts and never probe a seventh label.
mkdir "$tmp/ceiling-evidence"
for attempt in 1 2 3 4 5; do
  printf '{"revalidation":{"complete":false,"skipped_cas":0}}\n' >"$tmp/ceiling-evidence/migrate-post-apply-forward-$attempt.json"
done
printf 'fixture=ceiling\n' >"$tmp/ceiling-evidence/migrate-stable-population.txt"
ceiling_first_sha=$(sha256sum "$tmp/ceiling-evidence/migrate-post-apply-forward-1.json" | cut -d' ' -f1)
PATH="$tmp/runtime-mock:$PATH" FTFU1_TEST_MODE=1 FTFU1_MAX_RESUMABLE_INVOCATIONS=6 E="$tmp/ceiling-evidence" \
  SOURCE_ROOT="$tmp/packet-tree" SOURCE_SHA="$packet_tree_sha" SOURCE_CATALOG_SHA="$hex64" \
  ROLLBACK_SOURCE_ROOT="$tmp/packet-tree" ROLLBACK_SOURCE_SHA="$packet_tree_sha" ROLLBACK_CATALOG_SHA="$hex64" \
  TREE="$tmp/resume-tree" PACKET_SOURCE_SHA="$resume_tree_sha" FEEDGEN_SHA="$runtime_sha" \
  EXPECTED_DIST_SHA="$hex64" EXPECTED_CT_SHA="$hex64" EXPECTED_IMAGE_CT_SHA="$hex64" EXPECTED_IMAGE=fixture \
  EXPECTED_TOOL_REFS=x EXPECTED_RUNNER_SHA="$hex64" EXPECTED_REVALIDATE_RUNNER_SHA="$hex64" BSR_EFFECTIVE_CONFIG_JSON=x \
  PACKET_PATH="$packet" PACKET_SHA="$hex64" SINCE_MAIN=2026-08-18T00:00:00.000Z \
  SINCE_BE=2026-08-11T00:00:00.000Z SINCE_ENGAGEMENT=2026-08-11T00:00:00.000Z \
  bash "$packet" test-forward-resume
grep -Fxq 'forward-6' "$tmp/ceiling-evidence/coordinator-labels.txt"
[[ ! -e "$tmp/ceiling-evidence/migrate-post-apply-forward-7.json" ]]
[[ $(sha256sum "$tmp/ceiling-evidence/migrate-post-apply-forward-1.json" | cut -d' ' -f1) == "$ceiling_first_sha" ]]
for invalid in 5 25 nope; do
  set +e; FTFU1_TEST_MODE=1 FTFU1_MAX_RESUMABLE_INVOCATIONS="$invalid" bash "$packet" test-forward-resume >/dev/null 2>&1; invalid_rc=$?; set -e
  [[ $invalid_rc == 2 ]]
done

# A CAS-conflict receipt is terminal for this evidence root: no forward-2.
mkdir -p "$tmp/cas-terminal-evidence"
printf '{"revalidation":{"complete":true,"skipped_cas":1}}\n' >"$tmp/cas-terminal-evidence/migrate-post-apply-forward-1.json"
printf 'fixture=cas-terminal\n' >"$tmp/cas-terminal-evidence/migrate-stable-population.txt"
printf 'status=complete\ntransition=newsflows-content-time/v2->newsflows-content-time/v3\nstable_marker_sha256=%s\n' "$(sha256sum "$tmp/cas-terminal-evidence/migrate-stable-population.txt" | cut -d' ' -f1)" >"$tmp/cas-terminal-evidence/migrate-readback-stale.txt"
set +e
PATH="$tmp/runtime-mock:$PATH" FTFU1_TEST_MODE=1 E="$tmp/cas-terminal-evidence" \
  SOURCE_ROOT="$tmp/packet-tree" SOURCE_SHA="$packet_tree_sha" SOURCE_CATALOG_SHA="$hex64" \
  ROLLBACK_SOURCE_ROOT="$tmp/packet-tree" ROLLBACK_SOURCE_SHA="$packet_tree_sha" ROLLBACK_CATALOG_SHA="$hex64" \
  TREE="$tmp/resume-tree" PACKET_SOURCE_SHA="$resume_tree_sha" FEEDGEN_SHA="$runtime_sha" \
  EXPECTED_DIST_SHA="$hex64" EXPECTED_CT_SHA="$hex64" EXPECTED_IMAGE_CT_SHA="$hex64" EXPECTED_IMAGE=fixture \
  EXPECTED_TOOL_REFS=x EXPECTED_RUNNER_SHA="$hex64" EXPECTED_REVALIDATE_RUNNER_SHA="$hex64" BSR_EFFECTIVE_CONFIG_JSON=x \
  PACKET_PATH="$packet" PACKET_SHA="$hex64" SINCE_MAIN=2026-08-18T00:00:00.000Z \
  SINCE_BE=2026-08-11T00:00:00.000Z SINCE_ENGAGEMENT=2026-08-11T00:00:00.000Z \
  bash "$packet" test-forward-resume >/dev/null 2>&1
cas_terminal_rc=$?
set -e
[[ $cas_terminal_rc == 2 && ! -e "$tmp/cas-terminal-evidence/migrate-post-apply-forward-2.json" && ! -e "$tmp/cas-terminal-evidence/migrate-readback-1.txt" ]]

# Bare complete=true in prior apply receipt without readback marker triggers readback rather than returning success immediately:
mkdir -p "$tmp/bare-complete-evidence"
printf '{"revalidation":{"complete":true,"skipped_cas":0}}\n' >"$tmp/bare-complete-evidence/migrate-post-apply-forward-1.json"
printf 'fixture=bare-complete\n' >"$tmp/bare-complete-evidence/migrate-stable-population.txt"
PATH="$tmp/runtime-mock:$PATH" FTFU1_TEST_MODE=1 E="$tmp/bare-complete-evidence" \
  SOURCE_ROOT="$tmp/packet-tree" SOURCE_SHA="$packet_tree_sha" SOURCE_CATALOG_SHA="$hex64" \
  ROLLBACK_SOURCE_ROOT="$tmp/packet-tree" ROLLBACK_SOURCE_SHA="$packet_tree_sha" ROLLBACK_CATALOG_SHA="$hex64" \
  TREE="$tmp/resume-tree" PACKET_SOURCE_SHA="$resume_tree_sha" FEEDGEN_SHA="$runtime_sha" \
  EXPECTED_DIST_SHA="$hex64" EXPECTED_CT_SHA="$hex64" EXPECTED_IMAGE_CT_SHA="$hex64" EXPECTED_IMAGE=fixture \
  EXPECTED_TOOL_REFS=x EXPECTED_RUNNER_SHA="$hex64" EXPECTED_REVALIDATE_RUNNER_SHA="$hex64" BSR_EFFECTIVE_CONFIG_JSON=x \
  PACKET_PATH="$packet" PACKET_SHA="$hex64" SINCE_MAIN=2026-08-18T00:00:00.000Z \
  SINCE_BE=2026-08-11T00:00:00.000Z SINCE_ENGAGEMENT=2026-08-11T00:00:00.000Z \
  bash "$packet" test-forward-resume
grep -Fxq 'readback' "$tmp/bare-complete-evidence/coordinator-labels.txt"
[[ -s "$tmp/bare-complete-evidence/migrate-readback-1.txt" ]]

# Empty, malformed, wrong-hash, and symlink markers cannot bypass failed readback.
mkdir -p "$tmp/readback-fail-tree/scripts" "$tmp/readback-fail-tree/dist/tools" "$tmp/readback-fail-tree/dist/util"
cat >"$tmp/readback-fail-tree/scripts/content_time_revalidate_packet.sh" <<'SH'
#!/usr/bin/env bash
case "$1" in
  migrate-readback) exit 2;;
  *) exit 9;;
esac
SH
chmod +x "$tmp/readback-fail-tree/scripts/content_time_revalidate_packet.sh"
touch "$tmp/readback-fail-tree/dist/tools/backfill-publisher-posts.js" "$tmp/readback-fail-tree/dist/util/content-time.js"
git -C "$tmp/readback-fail-tree" init -q; git -C "$tmp/readback-fail-tree" add .
git -C "$tmp/readback-fail-tree" -c user.name=test -c user.email=test@example.invalid commit -qm fixture
fail_tree_sha=$(git -C "$tmp/readback-fail-tree" rev-parse HEAD)
for shape in empty malformed wrong-hash symlink; do
  case_e="$tmp/readback-fail-$shape-evidence"; mkdir -p "$case_e"
  printf 'fixture=%s\n' "$shape" >"$case_e/migrate-stable-population.txt"
  printf '{"revalidation":{"complete":true,"skipped_cas":0}}\n' >"$case_e/migrate-post-apply-forward-1.json"
  case "$shape" in
    empty) : >"$case_e/migrate-readback-invalid.txt";;
    malformed) printf 'status=complete\ntransition=wrong\n' >"$case_e/migrate-readback-invalid.txt";;
    wrong-hash) printf 'status=complete\ntransition=newsflows-content-time/v2->newsflows-content-time/v3\nstable_marker_sha256=%064d\n' 0 >"$case_e/migrate-readback-invalid.txt";;
    symlink)
      printf 'status=complete\ntransition=newsflows-content-time/v2->newsflows-content-time/v3\nstable_marker_sha256=%s\n' "$(sha256sum "$case_e/migrate-stable-population.txt" | cut -d' ' -f1)" >"$case_e/valid-marker-target.txt"
      ln -s valid-marker-target.txt "$case_e/migrate-readback-invalid.txt";;
  esac
  set +e
  PATH="$tmp/runtime-mock:$PATH" FTFU1_TEST_MODE=1 E="$case_e" \
    SOURCE_ROOT="$tmp/packet-tree" SOURCE_SHA="$packet_tree_sha" SOURCE_CATALOG_SHA="$hex64" \
    ROLLBACK_SOURCE_ROOT="$tmp/packet-tree" ROLLBACK_SOURCE_SHA="$packet_tree_sha" ROLLBACK_CATALOG_SHA="$hex64" \
    TREE="$tmp/readback-fail-tree" PACKET_SOURCE_SHA="$fail_tree_sha" FEEDGEN_SHA="$runtime_sha" \
    EXPECTED_DIST_SHA="$hex64" EXPECTED_CT_SHA="$hex64" EXPECTED_IMAGE_CT_SHA="$hex64" EXPECTED_IMAGE=fixture \
    EXPECTED_TOOL_REFS=x EXPECTED_RUNNER_SHA="$hex64" EXPECTED_REVALIDATE_RUNNER_SHA="$hex64" BSR_EFFECTIVE_CONFIG_JSON=x \
    PACKET_PATH="$packet" PACKET_SHA="$hex64" SINCE_MAIN=2026-08-18T00:00:00.000Z \
    SINCE_BE=2026-08-11T00:00:00.000Z SINCE_ENGAGEMENT=2026-08-11T00:00:00.000Z \
    bash "$packet" test-forward-resume >/dev/null 2>&1
  fail_rc=$?
  set -e
  [[ $fail_rc == 2 ]]
done

PATH="$tmp/runtime-mock:$PATH" FTFU1_TEST_MODE=1 E="$tmp/resume-evidence" \
  SOURCE_ROOT="$tmp/packet-tree" SOURCE_SHA="$packet_tree_sha" SOURCE_CATALOG_SHA="$hex64" \
  ROLLBACK_SOURCE_ROOT="$tmp/packet-tree" ROLLBACK_SOURCE_SHA="$packet_tree_sha" ROLLBACK_CATALOG_SHA="$hex64" \
  TREE="$tmp/resume-tree" PACKET_SOURCE_SHA="$resume_tree_sha" FEEDGEN_SHA="$runtime_sha" \
  EXPECTED_DIST_SHA="$hex64" EXPECTED_CT_SHA="$hex64" EXPECTED_IMAGE_CT_SHA="$hex64" EXPECTED_IMAGE=fixture \
  EXPECTED_TOOL_REFS=x EXPECTED_RUNNER_SHA="$hex64" EXPECTED_REVALIDATE_RUNNER_SHA="$hex64" BSR_EFFECTIVE_CONFIG_JSON=x \
  PACKET_PATH="$packet" PACKET_SHA="$hex64" SINCE_MAIN=2026-08-18T00:00:00.000Z \
  SINCE_BE=2026-08-11T00:00:00.000Z SINCE_ENGAGEMENT=2026-08-11T00:00:00.000Z \
  bash "$packet" test-native-tail-resume
grep -Fxq 'native-1' "$tmp/resume-evidence/native-coordinator-labels.txt"
grep -Fxq 'native-2' "$tmp/resume-evidence/native-coordinator-labels.txt"

mkdir -p "$tmp/native-cas-terminal-evidence"
printf '{"revalidation":{"complete":true,"skipped_cas":1}}\n' >"$tmp/native-cas-terminal-evidence/native-post-apply-native-1.json"
printf 'complete=true\n' >"$tmp/native-cas-terminal-evidence/native-tail-readback.txt"
set +e
PATH="$tmp/runtime-mock:$PATH" FTFU1_TEST_MODE=1 E="$tmp/native-cas-terminal-evidence" \
  SOURCE_ROOT="$tmp/packet-tree" SOURCE_SHA="$packet_tree_sha" SOURCE_CATALOG_SHA="$hex64" \
  ROLLBACK_SOURCE_ROOT="$tmp/packet-tree" ROLLBACK_SOURCE_SHA="$packet_tree_sha" ROLLBACK_CATALOG_SHA="$hex64" \
  TREE="$tmp/resume-tree" PACKET_SOURCE_SHA="$resume_tree_sha" FEEDGEN_SHA="$runtime_sha" \
  EXPECTED_DIST_SHA="$hex64" EXPECTED_CT_SHA="$hex64" EXPECTED_IMAGE_CT_SHA="$hex64" EXPECTED_IMAGE=fixture \
  EXPECTED_TOOL_REFS=x EXPECTED_RUNNER_SHA="$hex64" EXPECTED_REVALIDATE_RUNNER_SHA="$hex64" BSR_EFFECTIVE_CONFIG_JSON=x \
  PACKET_PATH="$packet" PACKET_SHA="$hex64" SINCE_MAIN=2026-08-18T00:00:00.000Z \
  SINCE_BE=2026-08-11T00:00:00.000Z SINCE_ENGAGEMENT=2026-08-11T00:00:00.000Z \
  bash "$packet" test-native-tail-resume >/dev/null 2>&1
native_cas_terminal_rc=$?
set -e
[[ $native_cas_terminal_rc == 2 && ! -e "$tmp/native-cas-terminal-evidence/native-post-apply-native-2.json" ]]
grep -Fxq 'complete=true' "$tmp/native-cas-terminal-evidence/native-tail-readback.txt"
(
  export CONTENT_TIME_PACKET_SOURCE_ONLY=1 E="$tmp/library-evidence" TREE="$tmp/library-tree" EXPECTED_SHA=x \
    EXPECTED_DIST_SHA256=x EXPECTED_CT_SHA256=x EXPECTED_IMAGE_CT_SHA256=x EXPECTED_TOOL_REFS=x \
    PACKET_SHA=1111111111111111111111111111111111111111111111111111111111111111 \
    FROM_VERSION=newsflows-content-time/v2 TO_VERSION=newsflows-content-time/v3 \
    SINCE_MAIN=2026-08-18T00:00:00.000Z SINCE_BE=2026-08-11T00:00:00.000Z \
    SINCE_ENGAGEMENT=2026-08-11T00:00:00.000Z PREREG_POST=x PREREG_ENGAGEMENT=x PREREG_IR=x
  set -- migrate-preflight
  # shellcheck source=content_time_revalidate_packet.sh
  . "$runner"
  [[ $(migration_targets) == 'post' ]]
  [[ $(migration_target_since post) == "$SINCE_ENGAGEMENT" ]]
  [[ $(migration_cutoff_sql post) == *"content_time_clamp_reason='future_skew_clamped'"* ]]
)

# Execute the post-switch population freeze with a fake DB. The single complete
# bounded preview becomes the denominator; truncation prevents publication.
(
  export CONTENT_TIME_PACKET_SOURCE_ONLY=1 E="$tmp/freeze-evidence" TREE="$tmp/library-tree" EXPECTED_SHA=x \
    EXPECTED_DIST_SHA256=x EXPECTED_CT_SHA256=x EXPECTED_IMAGE_CT_SHA256=x EXPECTED_TOOL_REFS=x \
    PACKET_SHA=1111111111111111111111111111111111111111111111111111111111111111 \
    FROM_VERSION=newsflows-content-time/v2 TO_VERSION=newsflows-content-time/v3 \
    SINCE_MAIN=2026-08-18T00:00:00.000Z SINCE_BE=2026-08-11T00:00:00.000Z \
    SINCE_ENGAGEMENT=2026-08-11T00:00:00.000Z PREREG_POST=x PREREG_ENGAGEMENT=x PREREG_IR=x \
    MIGRATION_DRAIN_SECONDS=7 FTFU1_TEST_MODE=1
  mkdir -p "$E"; : >"$E/pg-control-1.txt"; : >"$E/migrate-source-set.txt"
  set -- migrate-freeze
  # shellcheck source=content_time_revalidate_packet.sh
  . "$runner"
  FTFU1_TEST_MODE=0 MIGRATION_DRAIN_SECONDS=59
  set +e; ( validate_migration_inputs ) >/dev/null 2>&1; min_rc=$?; set -e
  [[ $min_rc == 2 ]]
  FTFU1_TEST_MODE=1 MIGRATION_DRAIN_SECONDS=7
  emit() { local name=$1; cat >"$E/$name"; }
  assert_tree() { :; }
  assert_active_catalog_version() { [[ $1 == newsflows-content-time/v3 || $1 == newsflows-content-time/v2 ]]; }
  printf 'activation_floor=2026-08-21T00:00:00.000Z\ncatalog_commit_floor=2026-08-21T00:00:00.000Z\n' >"$E/activation-floor.txt"
  printf 'catalog_commit_floor=2026-08-21T00:00:00.000Z\n' >"$E/catalog-commit-floor.txt"
  empty_tail="$tmp/freeze-empty-tail.tsv"; : >"$empty_tail"
  bind_inflight_tail() {
    : >"$E/migrate-inflight-tail-first.tsv"; : >"$E/migrate-inflight-tail.tsv"; : >"$E/migrate-inflight-tail-identities.tsv"
    printf '%s\n' '{"preview":{"scanned":0,"truncated":false,"counts":{"v2_valid_to_v3_valid":0,"v2_skew_to_v3_clamped":0,"v2_invalid_to_v3_clamped":0,"v2_to_v3_invalid":0,"gt_5m_restored":0,"zero_to_5m_clamped":0}}}' >"$E/migrate-inflight-tail-preview.json"
    { echo 'catalog_commit_floor=2026-08-21T00:00:00.000Z'; echo 'cutoff=2026-08-21T00:00:00.000Z'; echo 'stability_seconds=5'; echo 'rows=0'; echo 'semantic_rows=0'; echo 'compatible_rows=0'; echo "snapshot_sha256=$(sha256sum "$E/migrate-inflight-tail.tsv" | cut -d' ' -f1)"; echo "identities_sha256=$(sha256sum "$E/migrate-inflight-tail-identities.tsv" | cut -d' ' -f1)"; echo "preview_sha256=$(sha256sum "$E/migrate-inflight-tail-preview.json" | cut -d' ' -f1)"; echo 'outcome_cells=v2_valid_to_v3_valid=0,v2_skew_to_v3_clamped=0,v2_invalid_to_v3_clamped=0,v2_to_v3_invalid=0,gt_5m_restored=0,zero_to_5m_clamped=0'; } >"$E/migrate-inflight-tail.txt"
  }
  assert_inflight_tail_bound() { :; }
  latest_control() { echo "$E/pg-control-1.txt"; }
  sleep() { :; }
  psql_ro() {
    [[ "$*" == *'WITH bounds'* ]] && { printf 'max_from=2026-08-20T00:00:00.000Z|min_to=2026-08-21T00:00:00.000Z|cutoff=2026-08-21T00:00:00.000Z\n'; return; }
    [[ "$*" == *'created_at_source_raw IS NULL'* ]] && { echo 0; return; }
    [[ "$*" == *"WHERE author='$IR_DID'"* ]] && { echo 1; return; }
    [[ "$*" == *'SELECT count(*) FROM public.'* && "$*" == *"content_time_validator_version='$FROM_VERSION'"* && "$*" == *'"indexedAt">='* && "$*" == *'"indexedAt"<'* ]] && { echo 1; return; }
    [[ "$*" == *'SELECT count(*) FROM public.'* ]] && { echo 0; return; }
    printf 'from_in_horizon|1\nto_in_horizon|0\n'
  }
  migration_preview_one() {
    local out=$1 target=$2 actors=${5:-} n=1 truncated=${INJECT_TRUNCATED:-false}
    [[ $target == post && -z $actors ]] && n=2
    printf '{"preview":{"scanned":%s,"truncated":%s,"counts":{"v2_valid_to_v3_valid":%s,"v2_skew_to_v3_clamped":0,"v2_invalid_to_v3_clamped":0,"v2_to_v3_invalid":0,"gt_5m_restored":0,"zero_to_5m_clamped":0}}}\n' "$n" "$truncated" "$n" >"$E/$out.json"
    echo "$E/$out.json"
  }
  export INJECT_TRUNCATED=true
  set +e; ( cmd_migrate_freeze ) >/dev/null 2>&1; rc=$?; set -e
  [[ $rc == 2 && ! -e "$E/migrate-stable-population.txt" ]]
  export INJECT_TRUNCATED=false
  cmd_migrate_freeze >/dev/null
  [[ $(migration_stable_attempt) == 2 ]]
  grep -Fxq 'post_rows=2' "$E/migrate-stable-population.txt"
  grep -Fq 'v2_valid_to_v3_valid=2' <(migration_prereg_spec post)
  grep -Fq 'v2_valid_to_v3_valid=1' <(migration_cells "$(migration_ir_preview_file)")
  grep -Fxq 'drain_seconds=7' "$E/migrate-stable-population.txt"
  grep -Fxq 'ir_semantic_changed=1' "$E/migrate-stable-population.txt"
  grep -Fxq 'ir_restored_valid=0' "$E/migrate-stable-population.txt"
  grep -Fxq 'ir_total_denominator=1' "$E/migrate-stable-population.txt"

  # No forward writes means an exact zero-row reverse is the correct rollback;
  # the full frozen cohort must still be present after catalog restoration.
  zero_rollback_e="$tmp/zero-rollback-evidence"; cp -R "$E" "$zero_rollback_e"
  (
    E=$zero_rollback_e
    migration_preview_one() {
      local out=$1 from=$3 n=2
      if [[ $from == "$TO_VERSION" ]]; then
        n=0; printf '{"preview":{"scanned":0,"truncated":false,"counts":{"v3_valid_to_v2_valid":0,"v3_clamped_to_v2_valid":0,"v3_clamped_to_v2_invalid":0,"v3_to_v2_invalid":0,"gt_5m_invalidated":0,"zero_to_5m_unclamped":0}}}\n' >"$E/$out.json"
      else
        printf '{"preview":{"scanned":%s,"truncated":false,"counts":{"v2_valid_to_v3_valid":%s,"v2_skew_to_v3_clamped":0,"v2_invalid_to_v3_clamped":0,"v2_to_v3_invalid":0,"gt_5m_restored":0,"zero_to_5m_clamped":0}}}\n' "$n" "$n" >"$E/$out.json"
      fi
      echo "$E/$out.json"
    }
    migration_apply_one() { echo 'zero rollback unexpectedly wrote' >&2; return 2; }
    cmd_migrate_rollback dry-run
    cmd_migrate_rollback apply zero
    grep -Fxq 'restored_rows=2' "$E/rollback-post-diff-1.txt"
    grep -Fxq 'rollback_updated_rows=0' "$E/rollback-post-diff-1.txt"
  )

  # Rollback resumes the remaining affected post row after an rc=3 receipt.
  printf '{"revalidation":{"updated":2,"counts":{"v2_valid_to_v3_valid":2,"v2_skew_to_v3_clamped":0,"v2_invalid_to_v3_clamped":0,"v2_to_v3_invalid":0,"gt_5m_restored":0,"zero_to_5m_clamped":0}}}\n' >"$E/migrate-post-apply-forward-complete.json"
  migration_preview_one() {
    local out=$1 target=$2 from=$3 n
    if [[ $from == "$TO_VERSION" ]]; then
      if [[ -s "$E/rollback-$target-preview.json" ]]; then n=$(rollback_remaining_rows "$target"); else n=2; fi
      printf '{"preview":{"scanned":%s,"truncated":false,"counts":{"v3_valid_to_v2_valid":%s,"v3_clamped_to_v2_valid":0,"v3_clamped_to_v2_invalid":0,"v3_to_v2_invalid":0,"gt_5m_invalidated":0,"zero_to_5m_unclamped":0}}}\n' "$n" "$n" >"$E/$out.json"
    else
      n=2
      printf '{"preview":{"scanned":%s,"truncated":false,"counts":{"v2_valid_to_v3_valid":%s,"v2_skew_to_v3_clamped":0,"v2_invalid_to_v3_clamped":0,"v2_to_v3_invalid":0,"gt_5m_restored":0,"zero_to_5m_clamped":0}}}\n' "$n" "$n" >"$E/$out.json"
    fi
    echo "$E/$out.json"
  }
  migration_apply_one() {
    local target=$1 label=$2 updated complete
    case "$label/$target" in
      reverse-1/post) updated=1; complete=false;;
      reverse-2/post) updated=1; complete=true;;
      *) echo "unexpected rollback apply $label/$target" >&2; return 2;;
    esac
    printf '{"revalidation":{"updated":%s,"skipped_cas":0,"complete":%s,"counts":{"v3_valid_to_v2_valid":%s,"v3_clamped_to_v2_valid":0,"v3_clamped_to_v2_invalid":0,"v3_to_v2_invalid":0,"gt_5m_invalidated":0,"zero_to_5m_unclamped":0}}}\n' "$updated" "$complete" "$updated" >"$E/rollback-$target-apply-$label.json"
  }
  cmd_migrate_rollback dry-run
  set +e; cmd_migrate_rollback apply reverse-1; partial_rc=$?; set -e
  [[ $partial_rc == 3 ]]
  [[ $(rollback_remaining_rows post) == 1 ]]
  [[ $(rollback_remaining_spec post) == *'v3_valid_to_v2_valid=1'* ]]
  cmd_migrate_rollback apply reverse-2
  [[ $(rollback_remaining_rows post) == 0 ]]
  grep -Fxq 'restored_rows=2' "$E/rollback-post-diff-1.txt"
  grep -Fxq 'rollback_updated_rows=2' "$E/rollback-post-diff-1.txt"
)

mock=$tmp/mock; mkdir "$mock" "$tmp/evidence"
cat >"$mock/sudo" <<'SH'
#!/usr/bin/env bash
[[ ${1:-} == -n ]] && shift
echo "$*" >>"$MOCK_LOG"
"$@"
SH
cat >"$mock/systemctl" <<'SH'
#!/usr/bin/env bash
listed() { [[ ",${1:-}," == *",$2,"* ]]; }
case "$1" in
  is-active)
    action=$(grep -E "^(stop|start) $2$" "$MOCK_LOG" 2>/dev/null | tail -1 | cut -d' ' -f1)
    if [[ $action == stop ]]; then echo inactive
    elif [[ $action == start ]]; then echo active
    elif listed "${MOCK_INITIAL_INACTIVE:-}" "$2" || [[ $2 == *.service ]]; then echo inactive
    else echo active
    fi
    ;;
  is-enabled) listed "${MOCK_DISABLED:-}" "$2" && echo disabled || echo enabled;;
  stop|start) echo "$1 $2" >>"$MOCK_LOG";;
esac
SH
cat >"$mock/docker" <<'SH'
#!/usr/bin/env bash
case "$1" in
  inspect) echo fixture-image;;
  image) echo "$REVALIDATE_RUNTIME_SHA";;
  exec) echo newsflows-content-time/v3;;
  *) exit 9;;
esac
SH
cat >"$mock/node" <<'SH'
#!/usr/bin/env bash
for arg in "$@"; do [[ $arg == /opt/newsflows/tools/uv/* ]] && { echo test-tool-ref; exit; }; done
exec "$REAL_NODE" "$@"
SH
chmod +x "$mock/sudo" "$mock/systemctl" "$mock/docker" "$mock/node"

# The production revalidate path fences active timers before forward readback;
# an invalid marker plus failed readback cannot restore them.
mkdir -p "$tmp/revalidate-source/config/newsflows/catalogs" "$tmp/revalidate-tree/scripts" "$tmp/revalidate-tree/dist/tools" "$tmp/revalidate-tree/dist/util" "$tmp/revalidate-evidence"
printf 'fixture: true\n' >"$tmp/revalidate-source/config/newsflows/catalogs/publishers.yml"
git -C "$tmp/revalidate-source" init -q; git -C "$tmp/revalidate-source" add .
git -C "$tmp/revalidate-source" -c user.name=test -c user.email=test@example.invalid commit -qm fixture
cat >"$tmp/revalidate-tree/scripts/content_time_revalidate_packet.sh" <<'SH'
#!/usr/bin/env bash
case "$1" in migrate-stable-check) exit 0;; migrate-readback) exit 2;; *) exit 9;; esac
SH
chmod +x "$tmp/revalidate-tree/scripts/content_time_revalidate_packet.sh"
touch "$tmp/revalidate-tree/dist/tools/backfill-publisher-posts.js" "$tmp/revalidate-tree/dist/util/content-time.js"
git -C "$tmp/revalidate-tree" init -q; git -C "$tmp/revalidate-tree" add .
git -C "$tmp/revalidate-tree" -c user.name=test -c user.email=test@example.invalid commit -qm fixture
printf 'fixture=revalidate\n' >"$tmp/revalidate-evidence/migrate-stable-population.txt"
printf '{"revalidation":{"complete":true,"skipped_cas":0}}\n' >"$tmp/revalidate-evidence/migrate-post-apply-forward-1.json"
printf 'status=complete\ntransition=newsflows-content-time/v2->newsflows-content-time/v3\nstable_marker_sha256=%064d\n' 0 >"$tmp/revalidate-evidence/migrate-readback-invalid.txt"
revalidate_source_sha=$(git -C "$tmp/revalidate-source" rev-parse HEAD)
revalidate_tree_sha=$(git -C "$tmp/revalidate-tree" rev-parse HEAD)
revalidate_catalog_sha=$(sha256sum "$tmp/revalidate-source/config/newsflows/catalogs/publishers.yml" | cut -d' ' -f1)
revalidate_runtime_sha=3333333333333333333333333333333333333333
revalidate_packet_sha=$(sha256sum "$packet" | cut -d' ' -f1)
real_node=$(command -v node)
set +e
PATH="$mock:$PATH" REAL_NODE="$real_node" REVALIDATE_RUNTIME_SHA="$revalidate_runtime_sha" MOCK_LOG="$tmp/revalidate-timers.log" FTFU1_TEST_MODE=1 E="$tmp/revalidate-evidence" \
  SOURCE_ROOT="$tmp/revalidate-source" SOURCE_SHA="$revalidate_source_sha" SOURCE_CATALOG_SHA="$revalidate_catalog_sha" \
  ROLLBACK_SOURCE_ROOT="$tmp/revalidate-source" ROLLBACK_SOURCE_SHA="$revalidate_source_sha" ROLLBACK_CATALOG_SHA="$revalidate_catalog_sha" \
  TREE="$tmp/revalidate-tree" PACKET_SOURCE_SHA="$revalidate_tree_sha" FEEDGEN_SHA="$revalidate_runtime_sha" \
  EXPECTED_DIST_SHA="$(sha256sum "$tmp/revalidate-tree/dist/tools/backfill-publisher-posts.js" | cut -d' ' -f1)" \
  EXPECTED_CT_SHA="$(sha256sum "$tmp/revalidate-tree/dist/util/content-time.js" | cut -d' ' -f1)" EXPECTED_IMAGE_CT_SHA="$hex64" EXPECTED_IMAGE=fixture-image \
  EXPECTED_TOOL_REFS='bsky-ops=test-tool-ref,blueskyranker=test-tool-ref,newsflows-bskyhealth=test-tool-ref' EXPECTED_RUNNER_SHA="$revalidate_packet_sha" \
  EXPECTED_REVALIDATE_RUNNER_SHA="$(sha256sum "$tmp/revalidate-tree/scripts/content_time_revalidate_packet.sh" | cut -d' ' -f1)" BSR_EFFECTIVE_CONFIG_JSON=x \
  PACKET_PATH="$packet" PACKET_SHA="$revalidate_packet_sha" SINCE_MAIN=2026-08-18T00:00:00.000Z \
  SINCE_BE=2026-08-11T00:00:00.000Z SINCE_ENGAGEMENT=2026-08-11T00:00:00.000Z \
  TIMER_UNITS=one.timer,two.timer SERVICE_UNITS=one.service,two.service bash "$packet" revalidate >/dev/null 2>&1
revalidate_rc=$?
set -e
[[ $revalidate_rc == 2 ]]
grep -Fxq 'stop one.timer' "$tmp/revalidate-timers.log"
grep -Fxq 'stop two.timer' "$tmp/revalidate-timers.log"
if grep -Eq '^start (one|two)\.timer$' "$tmp/revalidate-timers.log"; then exit 1; fi

export MOCK_LOG=$tmp/systemctl.log
set +e
PATH="$mock:$PATH" FTFU1_TEST_MODE=1 E="$tmp/evidence" TIMER_UNITS=one.timer,two.timer SERVICE_UNITS=one.service,two.service bash "$packet" test-timer-restore >/dev/null 2>&1
rc=$?
set -e
[[ $rc != 0 ]]
grep -Fxq 'start one.timer' "$MOCK_LOG"
grep -Fxq 'start two.timer' "$MOCK_LOG"

# Once a mutating command starts, any failure keeps initially active timers
# fenced rather than restoring dispatch into a partially changed estate.
mkdir "$tmp/evidence-partial"
set +e
PATH="$mock:$PATH" MOCK_LOG="$tmp/partial.log" FTFU1_TEST_MODE=1 E="$tmp/evidence-partial" \
  TIMER_UNITS=one.timer,two.timer SERVICE_UNITS=one.service,two.service bash "$packet" test-timer-fenced-failure >/dev/null 2>&1
partial_timer_rc=$?
set -e
[[ $partial_timer_rc != 0 ]]
grep -Fxq 'stop one.timer' "$tmp/partial.log"
grep -Fxq 'stop two.timer' "$tmp/partial.log"
if grep -Eq '^start (one|two)\.timer$' "$tmp/partial.log"; then exit 1; fi

# Inactive timers remain fail-closed unless the continuation opt-in proves the
# timer enabled and its corresponding service inactive.
for scenario in default accepted disabled active-service; do mkdir "$tmp/evidence-$scenario"; done
set +e
PATH="$mock:$PATH" MOCK_LOG="$tmp/default.log" MOCK_INITIAL_INACTIVE=one.timer,one.worker FTFU1_TEST_MODE=1 E="$tmp/evidence-default" \
  TIMER_UNITS=one.timer SERVICE_UNITS=one.worker bash "$packet" test-timer-restore >/dev/null 2>&1
default_rc=$?
PATH="$mock:$PATH" MOCK_LOG="$tmp/accepted.log" MOCK_INITIAL_INACTIVE=one.timer,one.worker ALLOW_PRE_FENCED_TIMERS=1 FTFU1_TEST_MODE=1 E="$tmp/evidence-accepted" \
  TIMER_UNITS=one.timer SERVICE_UNITS=one.worker bash "$packet" test-timer-restore >/dev/null 2>&1
accepted_rc=$?
PATH="$mock:$PATH" MOCK_LOG="$tmp/disabled.log" MOCK_INITIAL_INACTIVE=one.timer,one.worker MOCK_DISABLED=one.timer ALLOW_PRE_FENCED_TIMERS=1 FTFU1_TEST_MODE=1 E="$tmp/evidence-disabled" \
  TIMER_UNITS=one.timer SERVICE_UNITS=one.worker bash "$packet" test-timer-restore >/dev/null 2>&1
disabled_rc=$?
PATH="$mock:$PATH" MOCK_LOG="$tmp/active-service.log" MOCK_INITIAL_INACTIVE=one.timer ALLOW_PRE_FENCED_TIMERS=1 FTFU1_TEST_MODE=1 E="$tmp/evidence-active-service" \
  TIMER_UNITS=one.timer SERVICE_UNITS=one.worker bash "$packet" test-timer-restore >/dev/null 2>&1
active_service_rc=$?
set -e
[[ $default_rc == 2 && $accepted_rc == 1 && $disabled_rc == 2 && $active_service_rc == 2 ]]
grep -Fxq 'one.timer|inactive' "$tmp/evidence-accepted/timer-prestate-test-timer-restore.tsv"
if grep -Fxq 'start one.timer' "$tmp/accepted.log"; then exit 1; fi
rm -rf "$tmp"
echo 'content-time contract upgrade packet ok'

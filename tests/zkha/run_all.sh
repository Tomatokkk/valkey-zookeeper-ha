#!/usr/bin/env bash
set -euo pipefail

ROOT="${ROOT:-$(cd "$(dirname "$0")/../.." && pwd)}"
tests=(test_election.sh test_forwarding.sh test_command_classification.sh test_pipeline_fifo.sh test_db_forwarding.sh test_leader_exit.sh test_session_expire.sh test_pending_cleanup.sh test_replication_mode.sh test_external_primary.sh)
failed=0 skipped=0
for test in "${tests[@]}"; do
    echo "===== $test ====="
    set +e
    "$ROOT/tests/zkha/$test"
    rc=$?
    set -e
    if [[ $rc -eq 77 ]]; then skipped=$((skipped + 1)); elif [[ $rc -ne 0 ]]; then failed=$((failed + 1)); fi
done
echo "result: failed=$failed skipped=$skipped total=${#tests[@]}"
[[ $failed -eq 0 ]]

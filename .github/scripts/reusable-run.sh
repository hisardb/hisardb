#!/usr/bin/env bash
# Prints the URL of an earlier successful run that verified the same commit with the same scope, or nothing (M1-10).
#
# Usage: reusable-run.sh REPOSITORY WORKFLOW_FILE SHA CURRENT_RUN_ID [TITLE]
#
# A run counts only if it belongs to the same workflow file, was triggered by a push or a manual dispatch (a pull
# request run tests a merge commit, not SHA), ran on exactly SHA, completed successfully and is not the current run.
# Because the workflow file is read from SHA, the same SHA means the same jobs, runner label and steps. A workflow whose
# scope depends on an input names it in its run title; TITLE then has to match the earlier run's title exactly.
# Failed, cancelled and still running runs never count. Any error prints nothing, so the caller verifies in full.
set -euo pipefail

repository=$1 workflow=$2 sha=$3 current=$4
export REUSE_SHA=$sha REUSE_CURRENT=$current REUSE_TITLE=${5:-} REUSE_PATH=".github/workflows/$workflow"

found=$(gh api -X GET "repos/$repository/actions/workflows/$workflow/runs" \
    -f head_sha="$sha" -f status=success -f per_page=100 \
    --jq '[.workflow_runs[]
        | select(.head_sha == $ENV.REUSE_SHA)
        | select((.id | tostring) != $ENV.REUSE_CURRENT)
        | select(.event == "push" or .event == "workflow_dispatch")
        | select(.status == "completed" and .conclusion == "success")
        | select(.path == $ENV.REUSE_PATH)
        | select($ENV.REUSE_TITLE == "" or .display_title == $ENV.REUSE_TITLE)
    ] | sort_by(.created_at) | first | .html_url // empty' 2>/dev/null) || exit 0
# gh prints an error body to standard output: only a run URL of this repository counts.
if [[ $found =~ ^https://github\.com/$repository/actions/runs/[0-9]+$ ]]; then
    echo "$found"
fi

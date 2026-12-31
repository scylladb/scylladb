#!/bin/bash
#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
# Run on master after cutting a release branch: remove the release notes
# entries that the branch carries, i.e. those present at the branch point,
# so the next release from master does not repeat them. Entries merged after
# the branch point stay. See docs/release-notes/README.md.

set -euo pipefail

if [[ $# -ne 1 ]]; then
    echo "usage: $0 <branch point>, e.g. $0 \$(git merge-base master branch-2027.1)" >&2
    exit 2
fi
branch_point=$1

cd "$(git rev-parse --show-toplevel)"
git rev-parse --verify --quiet "$branch_point^{commit}" >/dev/null \
    || { echo "$0: $branch_point: not a commit" >&2; exit 1; }
# Entries are the files in section directories (NN-slug), except each section's _section.md.
mapfile -t entries < <(git ls-tree -r --name-only "$branch_point" -- docs/release-notes/ \
    | grep -E '^docs/release-notes/[0-9]{2}-[^/]+/[^/]+$' \
    | grep -v '/_section\.md$' || true)
if [[ ${#entries[@]} -gt 0 ]]; then
    git rm --quiet --ignore-unmatch -- "${entries[@]}"
fi
echo "Removed the release notes entries present at $branch_point; review and commit."

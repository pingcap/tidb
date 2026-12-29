#!/usr/bin/env bash
# Copyright 2026 PingCAP, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set -euo pipefail

usage() {
	cat <<'EOF'
Usage: tools/check/revert-red-check.sh [revertred flags...]

Verify that changed/added regression tests in a diff fail when production code
changes are reverted to the base revision (Revert-Red gate).

Defaults:
  --base "${PULL_BASE_SHA:-HEAD~1}"
  --head "${PULL_PULL_SHA:-HEAD}"
  --tags "intest"

Exit codes:
  0  PASS (REVERT-RED verified) or SKIP
  1  FAIL (FAKE-GREEN: changed tests still passed without the production fix)
  2  ERROR (invalid arguments, git/build setup failure, or HEAD test failure)

Examples:
  tools/check/revert-red-check.sh --base origin/master --head HEAD
  tools/check/revert-red-check.sh --base "$PULL_BASE_SHA" --head "$PULL_PULL_SHA" --pkgs pkg/ddl,pkg/infoschema
EOF
}

for arg in "$@"; do
	case "$arg" in
		-h|--help)
			usage
			exit 0
			;;
	esac
done

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "${script_dir}/../.." && pwd)"

tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

cd "${repo_root}"
go build -o "${tmp_dir}/revertred" ./tools/check/revertred
set +e
"${tmp_dir}/revertred" --repo "${repo_root}" "$@"
rc=$?
set -e
exit "${rc}"

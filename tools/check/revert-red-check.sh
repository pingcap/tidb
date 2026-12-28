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

cd "${repo_root}"
exec go run ./tools/check/revertred --repo "${repo_root}" "$@"

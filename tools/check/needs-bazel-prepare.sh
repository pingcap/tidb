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

# Mechanically determines whether `make bazel_prepare` is required for local
# working-tree / staged / committed changes against an optional base ref.
# Exit 0: `make bazel_prepare` IS required (reasons printed to stdout).
# Exit 2: `make bazel_prepare` is NOT required.

set -euo pipefail

base_ref="${1:-}"
reasons=()

collect_status() {
	if [ -n "${base_ref}" ]; then
		git diff --name-status "${base_ref}...HEAD"
	fi
	git diff --name-status
	git diff --name-status --cached
	git ls-files --others --exclude-standard | sed 's/^/A\t/'
}

collect_go_diff() {
	if [ -n "${base_ref}" ]; then
		git diff -U0 "${base_ref}...HEAD" -- '*.go'
	fi
	git diff -U0 -- '*.go'
	git diff -U0 --cached -- '*.go'
}

status_lines="$(collect_status)"
changed_paths="$(printf '%s\n' "${status_lines}" | awk -F'\t' 'NF>=2 { for (i=2; i<=NF; i++) print $i }')"

if printf '%s\n' "${changed_paths}" | grep -qE '(^|/)(WORKSPACE|DEPS\.bzl|BUILD\.bazel|MODULE\.bazel(\.lock)?|go\.mod|go\.sum)$|\.bzl$'; then
	reasons+=("Bazel or Go module metadata files changed")
fi

if printf '%s\n' "${status_lines}" | grep -qE '^(A|D|R[0-9]*)[[:space:]]+.*\.go$'; then
	reasons+=("Go source file added, removed, or renamed")
fi

go_diff="$(collect_go_diff)"
if printf '%s\n' "${go_diff}" | grep -qE '^\+func[[:space:]]+Test[A-Z0-9_][A-Za-z0-9_]*\([[:space:]]*[A-Za-z_][A-Za-z0-9_]*[[:space:]]+\*testing\.T[[:space:]]*\)'; then
	reasons+=("New top-level TestXxx(*testing.T) function added")
fi

if printf '%s\n' "${go_diff}" | awk '
	/^\+\+\+ / { next }
	/^[+-]import[[:space:]]*(\(|")/ { found=1; exit }
	/^[+-][[:space:]]*([A-Za-z0-9_.]*[[:space:]]+)?"[A-Za-z0-9._\/-]+\/[A-Za-z0-9._\/-]+"[[:space:]]*((\/\/.*)|(\/\*.*\*\/[[:space:]]*))?$/ { found=1; exit }
	END { exit(found ? 0 : 1) }
'; then
	reasons+=("Go import section changed")
fi

if [ "${#reasons[@]}" -gt 0 ]; then
	echo "make bazel_prepare REQUIRED:"
	for r in "${reasons[@]}"; do
		echo "  - ${r}"
	done
	exit 0
fi

echo "make bazel_prepare NOT required."
exit 2

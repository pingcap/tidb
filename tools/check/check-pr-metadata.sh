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

# Validates TiDB PR title and PR body markdown against bot-parsed template rules.
# Usage: tools/check/check-pr-metadata.sh --title "<title>" --body-file <path>

set -euo pipefail

title=""
body_file=""
while [ $# -gt 0 ]; do
	case "$1" in
		--title)
			title="$2"
			shift 2
			;;
		--body-file)
			body_file="$2"
			shift 2
			;;
		-h|--help)
			echo "Usage: tools/check/check-pr-metadata.sh [--title <title>] [--body-file <path>]"
			exit 0
			;;
		*)
			echo "Unknown argument: $1" >&2
			exit 1
			;;
	esac
done

errors=()

if [ -n "${title}" ]; then
	if ! printf '%s\n' "${title}" | grep -qE '^(\*|[a-zA-Z0-9_-]+(,\s*[a-zA-Z0-9_-]+)*):\s+\S'; then
		errors+=("PR title must match 'pkg[, pkg2]: summary' or '*: summary' (got: ${title})")
	fi
	if printf '%s\n' "${title}" | grep -qE '^pkg/'; then
		errors+=("PR title scope must be a module area (e.g. planner, ddl), not a raw Go path like pkg/...")
	fi
fi

if [ -n "${body_file}" ]; then
	if [ ! -f "${body_file}" ]; then
		echo "Body file not found: ${body_file}" >&2
		exit 1
	fi
	if ! grep -qE '^Issue Number:\s*(close|ref)\s+#[0-9]+' "${body_file}"; then
		errors+=("PR body must contain 'Issue Number: close #<id>' or 'ref #<id>'")
	fi
	if ! grep -Fq 'Tests <!-- At least one of them must be included. -->' "${body_file}"; then
		errors+=("PR body must preserve verbatim 'Tests <!-- At least one of them must be included. -->'")
	else
		tests_section="$(awk '
			index($0, "Tests <!-- At least one of them must be included. -->") { in_tests=1; next }
			in_tests && /^(Side effects|Documentation|### )/ { exit }
			in_tests { print }
		' "${body_file}")"

		has_test_choice=0
		if grep -qE '^[[:space:]]*-[[:space:]]*\[[xX]\][[:space:]]*(Unit test|Integration test|Manual test)' <<< "${tests_section}"; then
			has_test_choice=1
		fi

		has_no_need=0
		if grep -qE '^[[:space:]]*-[[:space:]]*\[[xX]\][[:space:]]*No need to test' <<< "${tests_section}"; then
			has_no_need=1
		fi

		if [ "${has_test_choice}" -eq 0 ] && [ "${has_no_need}" -eq 0 ]; then
			errors+=("PR body must check at least one test option under Tests (Unit/Integration/Manual test or No need to test with reason)")
		elif [ "${has_test_choice}" -eq 0 ] && [ "${has_no_need}" -eq 1 ]; then
			no_need_block="$(awk '
				/^[[:space:]]*-[[:space:]]*\[[xX]\][[:space:]]*No need to test/ {
					in_block=1
					sub(/^[[:space:]]*-[[:space:]]*\[[xX]\][[:space:]]*No need to test[[:space:]:-]*/, "")
					if (length($0) > 0) print
					next
				}
				in_block { print }
			' <<< "${tests_section}")"
			has_reason=0
			if grep -qE '^[[:space:]]*>[[:space:]]*-[[:space:]]*\[[xX]\][[:space:]]*I checked and no code files have been changed\.' <<< "${no_need_block}"; then
				has_reason=1
			elif awk '
				/^[[:space:]]*>?[[:space:]]*(<!--.*-->)?[[:space:]]*$/ { next }
				/^[[:space:]]*>[[:space:]]*-[[:space:]]*\[[[:space:]]\]/ { next }
				/[[:alnum:]]/ { found=1; exit }
				END { exit(found ? 0 : 1) }
			' <<< "${no_need_block}"; then
				has_reason=1
			fi
			if [ "${has_reason}" -eq 0 ]; then
				errors+=("PR body checked 'No need to test' without checking the no-code-change box or providing a custom reason")
			fi
		fi
	fi
fi

if [ "${#errors[@]}" -gt 0 ]; then
	for e in "${errors[@]}"; do
		echo "ERROR: ${e}" >&2
	done
	exit 1
fi
echo "PR metadata check passed."

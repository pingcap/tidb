#!/usr/bin/env bash
#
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

cd "$(dirname "$0")"
attempts=$(mktemp)
trap 'rm -f "$attempts"' EXIT

# Supply one exit code per expected attempt. The last code must reach the caller.
check() {
  local message=$1 first=$2 second=${3:-} status=0
  local expected_attempts=$(($# - 1)) expected_status=${3:-$2}
  : > "$attempts"
  bash retry-go-fetch.sh bash -c '
    echo "$2" >&2
    if [[ -s "$1" ]]; then
      echo retry >> "$1"
      exit "$4"
    fi
    echo first >> "$1"
    exit "$3"
  ' _ "$attempts" "$message" "$first" "$second" || status=$?
  local count
  count=$(wc -l < "$attempts")
  if [[ $count -ne $expected_attempts || $status -ne $expected_status ]]; then
    echo "Expected $expected_attempts attempts and status $expected_status, got $count attempts and status $status" >&2
    exit 1
  fi
}

timeout='Error in fail: org_golang_x_net: fetch_repo: golang.org/x/net@v0.62.0: Get "https://proxy.golang.org/golang.org/x/net/@v/v0.62.0.info": net/http: TLS handshake timeout'
check 'fetch_repo: golang.org/x/net@v0.62.0: unrecognized import path "golang.org/x/net": https fetch: Get "https://golang.org/x/net?go-get=1": net/http: TLS handshake timeout' 2 0
check "$timeout" 2 0
check "$timeout" 2 7
check "$timeout" 0
check 'lint failed' 2
check 'fetch_repo: checksum mismatch' 1
check 'Get "https://example.org": net/http: TLS handshake timeout' 1

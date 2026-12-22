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

log=$(mktemp)
trap 'rm -f "$log"' EXIT

if "$@" 2>&1 | tee "$log"; then
  exit 0
else
  status=$?
fi

# Go may report only the direct fetch error after the module proxy times out.
if ! grep -q 'fetch_repo: .*net/http: TLS handshake timeout' "$log"; then
  exit "$status"
fi

echo "::warning::TLS handshake timed out while fetching a Go module. Retrying once in 5 seconds."
sleep 5
"$@"

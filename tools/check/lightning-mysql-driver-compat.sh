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

# Exercise the real Lightning connection path with the newer driver used by
# consumers of the TiDB module, without changing TiDB's pinned driver.
root=$(cd "$(dirname "$0")/../.." && pwd -P)
cd "$root"

scratch=$(mktemp -d -t lightning-driver-compat.XXXXXX)
trap 'rm -r "$scratch"' EXIT
cp go.mod "$scratch/compat.mod"
cp go.sum "$scratch/compat.sum"
go mod edit -modfile="$scratch/compat.mod" -require=github.com/go-sql-driver/mysql@v1.10.1 \
    -replace="github.com/pingcap/tidb/pkg/parser=$root/pkg/parser"
./tools/check/failpoint-go-test.sh pkg/lightning/common \
    -mod=mod -modfile="$scratch/compat.mod" -run '^TestMySQLConnectParamCharset$' -count=1 -timeout=60s

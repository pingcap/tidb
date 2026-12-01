#!/usr/bin/env bash
# Copyright 2019 PingCAP, Inc.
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

# Build the static GmSSL library first: `go generate ./...` runs package
# generators in import-path order, and earlier packages (e.g. planner) spawn
# `go run` programs that compile pkg/util/pkdb_smsoft, whose cgo code needs
# the gmssl-libs headers on a fresh checkout. The step is idempotent and
# skips instantly once libgmssl.a exists.
go generate ./pkg/util/pkdb_smsoft/...
go generate ./...
pushd pkg/parser && make generate && popd
go fmt ./...
set +e
diffline=$(git status -s | awk '{print $2}' | xargs grep '^// Code generated .* DO NOT EDIT\.$' 2>/dev/null)
set -e
if [[ $diffline != "" ]]
then
  echo "Your commit is changed after running go generate ./..., it should not happen."
  exit 1
fi

// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package keyspace

import (
	"github.com/pingcap/tidb/pkg/config"
)

// ultraKeyspaceName is the magic keyspace name used by the PingKaiDB "ultra"
// fused deployment. An ultra cluster has exactly one user keyspace, with this
// name, and never runs a null-keyspace TiDB; the keyspace exists only because
// tikv-worker requires storage api-version=2. The tiup-ultra deploy template
// must use the same name.
const ultraKeyspaceName = "default_ultra"

// IsUltraSingleKeyspaceGC returns true when this TiDB instance belongs to the
// ultra magic keyspace, in which case the keyspace GC worker is responsible
// for the FULL global GC (safe point calculation, resolve locks and safe
// point upload), because an ultra cluster contains exactly one user keyspace
// and no null-keyspace TiDB exists to drive the global GC.
//
// Correctness of running global GC from inside the keyspace relies on the
// ultra single-keyspace contract: resolve-locks scans issued through the
// keyspace codec cover exactly this keyspace's key range, which in an ultra
// cluster is the entire set of transactional user data. Do NOT create
// additional keyspaces on an ultra cluster.
func IsUltraSingleKeyspaceGC() bool {
	return config.GetGlobalKeyspaceName() == ultraKeyspaceName
}

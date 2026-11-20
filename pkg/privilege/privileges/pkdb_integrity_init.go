// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package privileges

import (
	"context"
	"maps"
	"slices"

	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
)

// InitializePrivilegeIntegrity establishes missing baselines at node startup or
// after explicit key provisioning. The caller must exclusively own the session.
// Signatures present in the initial metadata snapshot are skipped. Any failure
// rolls back all signature writes.
// Until initialization succeeds, cache verification denies unsigned privileges.
// Normal writes and cache reloads never adopt missing baselines.
//
// Creating a missing baseline trusts the current row contents. It cannot detect
// tampering before the first baseline. Deleting a baseline also allows a later
// startup or explicit initialization to establish it again.
func InitializePrivilegeIntegrity(ctx context.Context, executor sqlexec.RestrictedSQLExecutor) error {
	ctx = kv.WithInternalSourceType(ctx, kv.InternalTxnPrivilege)
	opts := []sqlexec.OptionFuncAlias{sqlexec.ExecOptionUseCurSession}
	if _, _, err := executor.ExecRestrictedSQL(ctx, opts, "BEGIN PESSIMISTIC"); err != nil {
		return err
	}
	defer func() { _, _, _ = executor.ExecRestrictedSQL(ctx, opts, "ROLLBACK") }()
	metadata, err := readAllIntegrityRecords(ctx, executor)
	if err != nil {
		return err
	}
	// Keep a stable table lock order across concurrently initializing nodes.
	for _, table := range slices.Sorted(maps.Keys(privilegeRecordSchemas)) {
		rows, err := readPrivilegeRows(ctx, executor, table, "", false)
		if err != nil {
			return err
		}
		for _, row := range rows {
			if _, ok := metadata[row.key.mapKey()]; ok {
				continue
			}
			where, args, _ := row.key.predicate()
			// Re-read after acquiring the target row lock. A stale initial
			// scan must not create a signature for data already changed/deleted.
			current, err := readPrivilegeRows(ctx, executor, table, where, true, args...)
			if err != nil {
				return err
			}
			if len(current) == 0 {
				continue
			}
			row = current[0]
			if err = signAndWritePrivilegeRow(ctx, executor, &row); err != nil {
				return err
			}
		}
	}
	_, _, err = executor.ExecRestrictedSQL(ctx, opts, "COMMIT")
	return err
}

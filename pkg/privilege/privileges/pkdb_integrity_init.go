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

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
)

// InitializePrivilegeIntegrity establishes missing baselines for the explicit
// administrative initialization. The caller must exclusively own the session.
// Signatures present in the initial metadata snapshot are skipped. Any failure
// rolls back all signature writes; on success the returned keys list every
// record that received a new baseline, so the caller can audit them.
// Until initialization succeeds, cache verification denies unsigned privileges.
// Normal writes and cache reloads never adopt missing baselines.
//
// Creating a missing baseline trusts the current row contents. It cannot detect
// tampering before the first baseline, or a baseline that was deleted. Node
// startup therefore never calls this function: unsigned rows stay denied until
// an administrator runs the explicit initialization and reviews its output.
// Only bootstrap, which signs the row it has just written itself, creates
// baselines implicitly.
func InitializePrivilegeIntegrity(
	ctx context.Context,
	executor sqlexec.RestrictedSQLExecutor,
) ([]PrivilegeRecordKey, error) {
	ctx = kv.WithInternalSourceType(ctx, kv.InternalTxnPrivilege)
	opts := []sqlexec.OptionFuncAlias{sqlexec.ExecOptionUseCurSession}
	if _, _, err := executor.ExecRestrictedSQL(ctx, opts, "BEGIN PESSIMISTIC"); err != nil {
		return nil, err
	}
	defer func() { _, _, _ = executor.ExecRestrictedSQL(ctx, opts, "ROLLBACK") }()
	metadata, err := readAllIntegrityRecords(ctx, executor)
	if err != nil {
		return nil, err
	}
	signed := make([]PrivilegeRecordKey, 0)
	// Keep a stable table lock order across concurrent initializations.
	for _, table := range slices.Sorted(maps.Keys(privilegeRecordSchemas)) {
		rows, err := readPrivilegeRows(ctx, executor, table, "", false)
		if err != nil {
			return nil, err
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
				return nil, err
			}
			if len(current) == 0 {
				continue
			}
			row = current[0]
			if err = signAndWritePrivilegeRow(ctx, executor, &row); err != nil {
				return nil, err
			}
			signed = append(signed, row.key)
		}
	}
	if _, _, err = executor.ExecRestrictedSQL(ctx, opts, "COMMIT"); err != nil {
		return nil, err
	}
	return signed, nil
}

// SignPrivilegeRecords creates the baselines of the given records in the
// caller's open transaction, so they commit or roll back together with the
// rows that were written. Bootstrap uses it for the single root row it has
// just written. It never adopts rows that merely happen to be unsigned, such
// as a forged row that survives a re-run of bootstrap; those stay denied until
// the explicit initialization reviews them.
func SignPrivilegeRecords(
	ctx context.Context,
	executor sqlexec.RestrictedSQLExecutor,
	keys ...PrivilegeRecordKey,
) error {
	ctx = kv.WithInternalSourceType(ctx, kv.InternalTxnPrivilege)
	for _, key := range keys {
		where, args, err := key.predicate()
		if err != nil {
			return err
		}
		rows, err := readPrivilegeRows(ctx, executor, key.table, where, true, args...)
		if err != nil {
			return err
		}
		if len(rows) == 0 {
			return errors.Errorf("privilege record %s not found", key)
		}
		if err = signAndWritePrivilegeRow(ctx, executor, &rows[0]); err != nil {
			return err
		}
	}
	return nil
}

// CountUnsignedPrivilegeRecords counts protected privilege rows without a
// baseline. It reads one snapshot and never signs or writes, so it also works
// while the key service is unavailable.
func CountUnsignedPrivilegeRecords(
	ctx context.Context,
	executor sqlexec.RestrictedSQLExecutor,
) (unsigned, total int, err error) {
	ctx = kv.WithInternalSourceType(ctx, kv.InternalTxnPrivilege)
	opts := []sqlexec.OptionFuncAlias{sqlexec.ExecOptionUseCurSession}
	if _, _, err = executor.ExecRestrictedSQL(ctx, opts, "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ"); err != nil {
		return 0, 0, err
	}
	if _, _, err = executor.ExecRestrictedSQL(ctx, opts, "BEGIN"); err != nil {
		return 0, 0, err
	}
	defer func() { _, _, _ = executor.ExecRestrictedSQL(ctx, opts, "ROLLBACK") }()
	metadata, err := readAllIntegrityRecords(ctx, executor)
	if err != nil {
		return 0, 0, err
	}
	for table := range privilegeRecordSchemas {
		rows, err := readPrivilegeRows(ctx, executor, table, "", false)
		if err != nil {
			return 0, 0, err
		}
		total += len(rows)
		for _, row := range rows {
			if _, ok := metadata[row.key.mapKey()]; !ok {
				unsigned++
			}
		}
	}
	return unsigned, total, nil
}

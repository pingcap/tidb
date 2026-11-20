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
	"slices"
	"strings"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/sqlescape"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	"go.uber.org/zap"
)

// integrityPrivilegeWriter verifies locked target rows before signing writes.
// Deletions also allow corrupt rows to be removed with their signatures. All
// changes use the caller's transaction and sqlPrivilegeWriter's SQL forwarding.
type integrityPrivilegeWriter struct {
	// Keep this field named so new SQL methods require explicit integrity handling.
	sql      *sqlPrivilegeWriter
	session  sessionctx.Context
	firstErr error
}

var _ PrivilegeWriter = (*integrityPrivilegeWriter)(nil)

// Begin starts an explicitly selected transaction, without inspecting SQL text.
func (w *integrityPrivilegeWriter) Begin(ctx context.Context, mode PrivilegeTxnMode) error {
	if w.session.GetSessionVars().InTxn() {
		return errors.New("privilege transaction already active")
	}
	w.firstErr = nil
	return w.sql.Begin(ctx, mode)
}

// Commit never commits a partially failed protected write.
func (w *integrityPrivilegeWriter) Commit(ctx context.Context) error {
	if w.firstErr != nil {
		err := w.firstErr
		_ = w.Rollback(ctx)
		return err
	}
	return w.sql.exec(ctx, "COMMIT")
}

func (w *integrityPrivilegeWriter) Rollback(ctx context.Context) error {
	return w.sql.Rollback(ctx)
}

func (w *integrityPrivilegeWriter) setFirstError(err error) {
	if err != nil && w.firstErr == nil {
		w.firstErr = err
	}
}

// checkTransaction prevents further writes after an error and requires an
// explicit transaction so data and signatures commit atomically. Baseline
// initialization is separate; writes that retain data require valid signatures.
func (w *integrityPrivilegeWriter) checkTransaction() error {
	if w.firstErr != nil {
		return w.firstErr
	}
	if !w.session.GetSessionVars().InTxn() {
		return errors.New("privilege writes require an explicit transaction")
	}
	return nil
}

func (w *integrityPrivilegeWriter) getRecord(ctx context.Context, key PrivilegeRecordKey) (*privilegeRow, error) {
	where, args, err := key.predicate()
	if err != nil {
		return nil, err
	}
	rows, err := readPrivilegeRows(ctx, w.session.GetRestrictedSQLExecutor(), key.table, where, true, args...)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, nil
	}
	if len(rows) != 1 {
		return nil, errors.New("non-unique privilege record key")
	}
	return &rows[0], nil
}

func (w *integrityPrivilegeWriter) verify(ctx context.Context, key PrivilegeRecordKey, privilegeData *privilegeRow) error {
	if privilegeData != nil {
		key = privilegeData.key
	}
	signatures, err := readIntegrityRecords(ctx, w.session.GetRestrictedSQLExecutor(),
		integrityMetadataSQL+" WHERE record_type=%? AND record_key=%? FOR UPDATE", string(key.table), key.encoded())
	if err != nil {
		return err
	}
	persistedSignature, ok := signatures[key.mapKey()]
	if !ok {
		if privilegeData != nil {
			return errors.New("privilege integrity baseline is missing")
		}
		return nil
	}
	if privilegeData == nil {
		return errors.New("privilege integrity record was deleted")
	}
	valid, err := verifyPrivilegeRecord(ctx, persistedSignature.digest, persistedSignature.keyVersion,
		privilegeData.recordType(), privilegeData.fields...)
	if err != nil {
		return err
	}
	if !valid {
		return errors.New("privilege integrity verification failed")
	}
	return nil
}

func (w *integrityPrivilegeWriter) removeSignature(ctx context.Context, key PrivilegeRecordKey) error {
	return w.sql.exec(ctx, "DELETE FROM mysql.tidb_privilege_integrity WHERE record_type=%? AND record_key=%?", string(key.table), key.encoded())
}

type privilegeMutation int

const (
	privilegeInsert privilegeMutation = iota
	privilegeUpdate
)

func (w *integrityPrivilegeWriter) mutate(
	ctx context.Context,
	key PrivilegeRecordKey,
	kind privilegeMutation,
	write func(exists bool) error,
) (err error) {
	defer func() { w.setFirstError(err) }()
	if err = w.checkTransaction(); err != nil {
		return err
	}
	before, err := w.getRecord(ctx, key)
	if err != nil {
		return err
	}
	if err = w.verify(ctx, key, before); err != nil {
		return err
	}
	// Absent keys need not be locked (e.g. at RC). An UPDATE must not
	// touch or sign a row inserted after verification found no record.
	if before == nil && kind != privilegeInsert {
		return nil
	}
	if before != nil {
		// SQL key comparisons can match different bytes (e.g. trailing spaces
		// in CHAR values or case-insensitive database names). Use the stored
		// key for the re-read and exact identity check below.
		key = before.key
	}
	if err = write(before != nil); err != nil {
		return err
	}
	after, err := w.getRecord(ctx, key)
	if err != nil {
		return err
	}
	if after == nil {
		return errors.New("privilege write changed record identity; use RenameAccountRows")
	}
	if before != nil && !slices.Equal(key.values, after.key.values) {
		return errors.New("privilege write changed record identity; use RenameAccountRows")
	}
	return signAndWritePrivilegeRow(ctx, w.session.GetRestrictedSQLExecutor(), after)
}

// LockUser verifies a user before callers derive updates from its current
// password policy or attributes. The lock is retained until transaction end.
func (w *integrityPrivilegeWriter) LockUser(ctx context.Context, user, host string) (err error) {
	defer func() { w.setFirstError(err) }()
	if err = w.checkTransaction(); err != nil {
		return err
	}
	key := UserPrivilegeKey(user, host)
	row, err := w.getRecord(ctx, key)
	if err != nil {
		return err
	}
	return w.verify(ctx, key, row)
}

func (w *integrityPrivilegeWriter) Update(ctx context.Context, key PrivilegeRecordKey, assignments string, args ...any) error {
	return w.mutate(ctx, key, privilegeUpdate, func(_ bool) error {
		return w.sql.Update(ctx, key, assignments, args...)
	})
}

// Delete allows an authorized caller to remove corrupt data and its signature.
func (w *integrityPrivilegeWriter) Delete(ctx context.Context, key PrivilegeRecordKey) error {
	return w.DeleteIf(ctx, key, "")
}

// DeleteIf never verifies or signs data. If the predicate leaves the row in
// place, its original signature is retained, including any existing corruption.
func (w *integrityPrivilegeWriter) DeleteIf(ctx context.Context, key PrivilegeRecordKey, predicate string, args ...any) (err error) {
	defer func() { w.setFirstError(err) }()
	if err = w.checkTransaction(); err != nil {
		return err
	}
	before, err := w.getRecord(ctx, key)
	if err != nil {
		return err
	}
	if before == nil {
		// There is no privilege row to delete. Orphan signatures are handled
		// by DeleteAccountRows; do not touch a row created after this read.
		return nil
	}
	key = before.key
	if err = w.sql.DeleteIf(ctx, key, predicate, args...); err != nil {
		return err
	}
	after, err := w.getRecord(ctx, key)
	if err != nil {
		return err
	}
	if after != nil {
		return nil
	}
	return w.removeSignature(ctx, key)
}

// Insert creates a row; primary key columns must be included in columns.
func (w *integrityPrivilegeWriter) Insert(ctx context.Context, table PrivilegeTable, columns []string, values ...any) error {
	return w.insert(ctx, table, insertModeInsert, columns, values)
}

// InsertIgnore leaves an existing verified row unchanged.
func (w *integrityPrivilegeWriter) InsertIgnore(ctx context.Context, table PrivilegeTable, columns []string, values ...any) error {
	return w.insert(ctx, table, insertModeIgnore, columns, values)
}

// Replace verifies an existing row before replacing it.
func (w *integrityPrivilegeWriter) Replace(ctx context.Context, table PrivilegeTable, columns []string, values ...any) error {
	return w.insert(ctx, table, insertModeReplace, columns, values)
}

func (w *integrityPrivilegeWriter) insert(
	ctx context.Context,
	table PrivilegeTable,
	mode privilegeInsertMode,
	columns []string,
	values []any,
) (err error) {
	defer func() { w.setFirstError(err) }()
	spec := privilegeRecordSchemas[table]
	if len(columns) != len(values) {
		return errors.New("invalid privilege insert values")
	}
	key := PrivilegeRecordKey{table: table}
	for _, col := range spec.keys {
		found := false
		for i, name := range columns {
			if name == col {
				v, ok := values[i].(string)
				if !ok {
					return errors.New("privilege identity must be a string")
				}
				key.values = append(key.values, v)
				found = true
				break
			}
		}
		if !found {
			return errors.Errorf("missing privilege key column %s", col)
		}
	}
	return w.mutate(ctx, key, privilegeInsert, func(exists bool) error {
		if exists && mode == insertModeIgnore {
			return nil
		}
		writeMode := mode
		// Absent keys need not be locked (e.g. at RC). INSERT IGNORE must not
		// silently adopt a row inserted concurrently after the read: this
		// transaction would re-read it and sign the foreign values, so force
		// a duplicate-key error instead. REPLACE keeps its ordinary overwrite
		// semantics; the re-read below signs only what this transaction wrote.
		if !exists && mode == insertModeIgnore {
			writeMode = insertModeInsert
		}
		return w.sql.insert(ctx, table, writeMode, columns, values)
	})
}

// DeleteAccountRows removes the account's existing rows and their signatures,
// then cleans up its orphan signatures. Concurrent rows outside the enumeration
// are left intact; no old signature is verified or new one created.
// Unprotected account tables keep their plain DELETE.
func (w *integrityPrivilegeWriter) DeleteAccountRows(ctx context.Context, table PrivilegeTable, userColumn, hostColumn, user, host string) (err error) {
	defer func() { w.setFirstError(err) }()
	if err = w.checkTransaction(); err != nil {
		return err
	}
	if privilegeRecordSchemas[table] == nil {
		return w.sql.DeleteAccountRows(ctx, table, userColumn, hostColumn, user, host)
	}
	where := sqlescape.MustEscapeSQL("%n=%? AND %n=%?", userColumn, user, hostColumn, host)
	rows, err := readPrivilegeRows(ctx, w.session.GetRestrictedSQLExecutor(), table, where, true)
	if err != nil {
		return err
	}
	for _, row := range rows {
		if err = w.Delete(ctx, row.key); err != nil {
			return err
		}
	}
	return w.cleanupAccountOrphanSignatures(ctx, table, userColumn, hostColumn, user, host)
}

// cleanupAccountOrphanSignatures removes only signatures whose decoded key
// belongs to this account and whose privilege row is still absent. record_key
// has no account index, so discovery scans the table's keys without locking;
// unrelated or undecodable keys are left untouched. The caller owns the transaction.
func (w *integrityPrivilegeWriter) cleanupAccountOrphanSignatures(
	ctx context.Context,
	table PrivilegeTable,
	userColumn, hostColumn, user, host string,
) error {
	executor := w.session.GetRestrictedSQLExecutor()
	opts := []sqlexec.OptionFuncAlias{sqlexec.ExecOptionUseCurSession}
	// Read only the key: a corrupt digest or key version must not block deletion.
	signatures, _, err := executor.ExecRestrictedSQL(ctx, opts,
		"SELECT record_key FROM mysql.tidb_privilege_integrity WHERE record_type=%?", string(table))
	if err != nil {
		return err
	}
	spec := privilegeRecordSchemas[table]
	userIndex := slices.Index(spec.keys, userColumn)
	hostIndex := slices.Index(spec.keys, hostColumn)
	// Account columns use binary PAD SPACE collations. Match their SQL equality,
	// including CHAR trailing spaces, without folding case or interpreting '%'.
	user, host = strings.TrimRight(user, " "), strings.TrimRight(host, " ")
	for _, signature := range signatures {
		recordType, values, err := decodeCanonicalPrivilegeRecord(signature.GetBytes(0))
		if err != nil || recordType != string(table)+privilegeKeyRecordTypeSuffix || len(values) != len(spec.keys) {
			// Corrupt metadata or an unsupported encoding cannot be safely
			// attributed to this account. Preserve it for manual investigation.
			logutil.Logger(ctx).Warn("skip invalid privilege integrity key during account cleanup",
				zap.String("table", string(table)), zap.Binary("record_key", signature.GetBytes(0)),
				zap.String("encoded_type", recordType), zap.Int("key_fields", len(values)),
				zap.Int("expected_key_fields", len(spec.keys)), zap.Error(err))
			continue
		}
		if strings.TrimRight(values[userIndex], " ") != user || strings.TrimRight(values[hostIndex], " ") != host {
			continue
		}
		key := PrivilegeRecordKey{table: table, values: values}
		current, err := w.getRecord(ctx, key)
		if err != nil {
			return err
		}
		if current != nil {
			continue
		}
		// At RC an absent row is not locked. Lock its signature, then recheck
		// the data so a concurrent recreation keeps its new signature. Check
		// data first above to avoid taking a live row's locks in reverse order.
		locked, _, err := executor.ExecRestrictedSQL(ctx, opts,
			"SELECT record_key FROM mysql.tidb_privilege_integrity WHERE record_type=%? AND record_key=%? FOR UPDATE",
			string(table), key.encoded())
		if err != nil {
			return err
		}
		if len(locked) == 0 {
			continue
		}
		current, err = w.getRecord(ctx, key)
		if err != nil {
			return err
		}
		if current == nil {
			if err = w.removeSignature(ctx, key); err != nil {
				return err
			}
		}
	}
	return nil
}

// RenameAccountRows moves each verified old key and its signature together.
// Unprotected account tables keep their plain UPDATE without verification.
func (w *integrityPrivilegeWriter) RenameAccountRows(
	ctx context.Context,
	table PrivilegeTable,
	userColumn, hostColumn, oldUser, oldHost, newUser, newHost string,
) (err error) {
	defer func() { w.setFirstError(err) }()
	if err = w.checkTransaction(); err != nil {
		return err
	}
	spec := privilegeRecordSchemas[table]
	if spec == nil {
		return w.sql.RenameAccountRows(ctx, table, userColumn, hostColumn, oldUser, oldHost, newUser, newHost)
	}
	where := sqlescape.MustEscapeSQL("%n=%? AND %n=%?", userColumn, oldUser, hostColumn, oldHost)
	rows, err := readPrivilegeRows(ctx, w.session.GetRestrictedSQLExecutor(), table, where, true)
	if err != nil {
		return err
	}
	for _, row := range rows {
		if err = w.verify(ctx, row.key, &row); err != nil {
			return err
		}
		// Build the destination key from the stored key: the WHERE above may
		// have matched bytes differing from the caller's arguments.
		newKey := PrivilegeRecordKey{table: table, values: slices.Clone(row.key.values)}
		for i, col := range spec.keys {
			if col == userColumn {
				newKey.values[i] = newUser
			}
			if col == hostColumn {
				newKey.values[i] = newHost
			}
		}
		// An orphan signature left at the destination must fail the rename
		// instead of being silently absorbed when the new row is signed, and
		// an existing destination row is reported as an integrity error rather
		// than the raw duplicate-key error the UPDATE below would raise.
		target, e := w.getRecord(ctx, newKey)
		if e != nil {
			return e
		}
		if err = w.verify(ctx, newKey, target); err != nil {
			return err
		}
		predicate, keyArgs, _ := row.key.predicate()
		sql := "UPDATE mysql.%n SET %n=%?, %n=%? WHERE " + predicate
		args := append([]any{string(table), userColumn, newUser, hostColumn, newHost}, keyArgs...)
		if err = w.sql.exec(ctx, sql, args...); err != nil {
			return err
		}
		after, e := w.getRecord(ctx, newKey)
		if e != nil {
			return e
		}
		if after == nil {
			return errors.New("renamed privilege record not found")
		}
		if err = w.removeSignature(ctx, row.key); err != nil {
			return err
		}
		if err = signAndWritePrivilegeRow(ctx, w.session.GetRestrictedSQLExecutor(), after); err != nil {
			return err
		}
	}
	return nil
}

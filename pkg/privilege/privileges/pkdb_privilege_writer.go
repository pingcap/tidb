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
	"strings"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/util/sqlescape"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
)

// PrivilegeTxnMode preserves the transaction mode selected by the caller.
type PrivilegeTxnMode int

const (
	// PrivilegeTxnDefault uses the session's configured transaction mode.
	PrivilegeTxnDefault PrivilegeTxnMode = iota
	// PrivilegeTxnPessimistic explicitly starts a pessimistic transaction.
	PrivilegeTxnPessimistic
)

// PrivilegeWriter provides explicit account/grant writes on one session.
// NewPrivilegeWriter selects ordinary SQL forwarding or integrity protection.
// Callers own the transaction: use Begin/Commit/Rollback, or bind a writer to an
// existing transaction (login tracking) and roll that transaction back on error.
// Column lists and account-column arguments use lowercase names from the schema.
type PrivilegeWriter interface {
	Begin(context.Context, PrivilegeTxnMode) error
	Commit(context.Context) error
	Rollback(context.Context) error
	// LockUser verifies and locks a user before deriving updates from its fields.
	// It is a no-op when integrity protection is disabled.
	LockUser(ctx context.Context, user, host string) error
	Insert(ctx context.Context, table PrivilegeTable, columns []string, values ...any) error
	InsertIgnore(ctx context.Context, table PrivilegeTable, columns []string, values ...any) error
	Replace(ctx context.Context, table PrivilegeTable, columns []string, values ...any) error
	// Update accepts server-generated SET expressions; the writer owns WHERE.
	// Identity changes must use RenameAccountRows when integrity is active.
	Update(ctx context.Context, key PrivilegeRecordKey, assignments string, args ...any) error
	// Deletions can remove corrupt records and their signatures. DeleteIf keeps
	// the original signature when its predicate leaves the record in place.
	Delete(ctx context.Context, key PrivilegeRecordKey) error
	DeleteIf(ctx context.Context, key PrivilegeRecordKey, predicate string, args ...any) error
	// Account-row table and column names are supplied by server code. Account
	// values can come from user input and are escaped when constructing SQL.
	DeleteAccountRows(
		ctx context.Context,
		table PrivilegeTable,
		userColumn, hostColumn, user, host string,
	) error
	RenameAccountRows(
		ctx context.Context,
		table PrivilegeTable,
		userColumn, hostColumn, oldUser, oldHost, newUser, newHost string,
	) error
}

// NewPrivilegeWriter selects an implementation once, when the caller binds its session.
func NewPrivilegeWriter(session sessionctx.Context) PrivilegeWriter {
	writer := &sqlPrivilegeWriter{executor: session.GetSQLExecutor()}
	if !privilegeIntegrityEnabled() {
		return writer
	}
	return &integrityPrivilegeWriter{sql: writer, session: session}
}

// sqlPrivilegeWriter constructs SQL and forwards it to the session's executor.
type sqlPrivilegeWriter struct {
	executor sqlexec.SQLExecutor
}

var _ PrivilegeWriter = (*sqlPrivilegeWriter)(nil)

// Begin starts an explicitly selected transaction, without inspecting SQL text.
func (w *sqlPrivilegeWriter) Begin(ctx context.Context, mode PrivilegeTxnMode) error {
	sql := "BEGIN"
	switch mode {
	case PrivilegeTxnDefault:
	case PrivilegeTxnPessimistic:
		sql = "BEGIN PESSIMISTIC"
	default:
		return errors.New("unsupported privilege transaction mode")
	}
	return w.exec(ctx, sql)
}

func (w *sqlPrivilegeWriter) Commit(ctx context.Context) error   { return w.exec(ctx, "COMMIT") }
func (w *sqlPrivilegeWriter) Rollback(ctx context.Context) error { return w.exec(ctx, "ROLLBACK") }

func (*sqlPrivilegeWriter) LockUser(context.Context, string, string) error { return nil }

func (w *sqlPrivilegeWriter) exec(ctx context.Context, sql string, args ...any) error {
	rs, err := w.executor.ExecuteInternal(ctx, sql, args...)
	if rs != nil {
		closeErr := rs.Close()
		if err == nil {
			err = closeErr
		}
	}
	return err
}

// Update accepts trusted server-generated SET expressions. The writer supplies
// the table and exact WHERE key.
func (w *sqlPrivilegeWriter) Update(ctx context.Context, key PrivilegeRecordKey, assignments string, args ...any) error {
	where, keyArgs, err := key.predicate()
	if err != nil {
		return err
	}
	// Format fragments independently. Already escaped assignments can contain
	// literal %? or %n inside user values; never interpret those a second time.
	if len(args) != 0 {
		assignments = sqlescape.MustEscapeSQL(assignments, args...)
	}
	sql := "UPDATE mysql." + sqlescape.MustEscapeSQL("%n", string(key.table)) +
		" SET " + assignments + " WHERE " + sqlescape.MustEscapeSQL(where, keyArgs...)
	return w.exec(ctx, sql)
}

// Delete removes the selected record.
func (w *sqlPrivilegeWriter) Delete(ctx context.Context, key PrivilegeRecordKey) error {
	return w.DeleteIf(ctx, key, "")
}

// DeleteIf adds a trusted predicate, e.g. removal of an empty mysql.db grant.
func (w *sqlPrivilegeWriter) DeleteIf(ctx context.Context, key PrivilegeRecordKey, predicate string, args ...any) error {
	where, keyArgs, err := key.predicate()
	if err != nil {
		return err
	}
	where = sqlescape.MustEscapeSQL(where, keyArgs...)
	if predicate != "" {
		if len(args) != 0 {
			predicate = sqlescape.MustEscapeSQL(predicate, args...)
		}
		where += " AND (" + predicate + ")"
	}
	sql := "DELETE FROM mysql." + sqlescape.MustEscapeSQL("%n", string(key.table)) + " WHERE " + where
	return w.exec(ctx, sql)
}

// Insert creates a row; primary key columns must be included in columns.
func (w *sqlPrivilegeWriter) Insert(ctx context.Context, table PrivilegeTable, columns []string, values ...any) error {
	return w.insert(ctx, table, insertModeInsert, columns, values)
}

// InsertIgnore forwards INSERT IGNORE with its ordinary SQL semantics.
func (w *sqlPrivilegeWriter) InsertIgnore(ctx context.Context, table PrivilegeTable, columns []string, values ...any) error {
	return w.insert(ctx, table, insertModeIgnore, columns, values)
}

// Replace forwards REPLACE with its ordinary SQL semantics.
func (w *sqlPrivilegeWriter) Replace(ctx context.Context, table PrivilegeTable, columns []string, values ...any) error {
	return w.insert(ctx, table, insertModeReplace, columns, values)
}

type privilegeInsertMode string

const (
	insertModeInsert  privilegeInsertMode = "INSERT"
	insertModeIgnore  privilegeInsertMode = "INSERT IGNORE"
	insertModeReplace privilegeInsertMode = "REPLACE"
)

func (w *sqlPrivilegeWriter) insert(ctx context.Context, table PrivilegeTable, mode privilegeInsertMode, columns []string, values []any) error {
	var tail strings.Builder
	sqlescape.MustFormatSQL(&tail, " INTO mysql.%n (", string(table))
	for i, col := range columns {
		if i > 0 {
			tail.WriteByte(',')
		}
		sqlescape.MustFormatSQL(&tail, "%n", col)
	}
	tail.WriteString(") VALUES (")
	for i := range values {
		if i > 0 {
			tail.WriteByte(',')
		}
		tail.WriteString("%?")
	}
	tail.WriteByte(')')
	return w.exec(ctx, string(mode)+tail.String(), values...)
}

func (w *sqlPrivilegeWriter) DeleteAccountRows(ctx context.Context, table PrivilegeTable, userColumn, hostColumn, user, host string) error {
	sql := sqlescape.MustEscapeSQL("DELETE FROM mysql.%n WHERE %n=%? AND %n=%?",
		string(table), userColumn, user, hostColumn, host)
	return w.exec(ctx, sql)
}

func (w *sqlPrivilegeWriter) RenameAccountRows(ctx context.Context, table PrivilegeTable, userColumn, hostColumn, oldUser, oldHost, newUser, newHost string) error {
	sql := sqlescape.MustEscapeSQL("UPDATE mysql.%n SET %n=%?, %n=%? WHERE %n=%? AND %n=%?",
		string(table), userColumn, newUser, hostColumn, newHost, userColumn, oldUser, hostColumn, oldHost)
	return w.exec(ctx, sql)
}

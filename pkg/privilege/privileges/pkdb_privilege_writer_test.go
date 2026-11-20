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
	"testing"

	"github.com/pingcap/tidb/pkg/util/sqlescape"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	"github.com/stretchr/testify/require"
)

type recordingPrivilegeSQLExecutor struct {
	sqlexec.SQLExecutor
	statements []string
}

func (e *recordingPrivilegeSQLExecutor) ExecuteInternal(_ context.Context, sql string, args ...any) (sqlexec.RecordSet, error) {
	// Match session.ParseWithParams: expand placeholders only when arguments
	// are supplied, so already escaped SQL keeps literal %? and %n intact.
	if len(args) > 0 {
		var err error
		sql, err = sqlescape.EscapeSQL(sql, args...)
		if err != nil {
			return nil, err
		}
	}
	e.statements = append(e.statements, sql)
	return nil, nil
}

func TestSQLPrivilegeWriterSQL(t *testing.T) {
	ctx := context.Background()
	// Keep complete expected statements as literals so reviewers can inspect
	// the SQL, including key order, predicate grouping and value escaping.
	for _, tc := range []struct {
		name    string
		write   func(*sqlPrivilegeWriter) error
		wantSQL string
	}{
		{
			name: "begin",
			write: func(w *sqlPrivilegeWriter) error {
				return w.Begin(ctx, PrivilegeTxnDefault)
			},
			wantSQL: "BEGIN",
		},
		{
			name: "begin pessimistic",
			write: func(w *sqlPrivilegeWriter) error {
				return w.Begin(ctx, PrivilegeTxnPessimistic)
			},
			wantSQL: "BEGIN PESSIMISTIC",
		},
		{
			name: "commit",
			write: func(w *sqlPrivilegeWriter) error {
				return w.Commit(ctx)
			},
			wantSQL: "COMMIT",
		},
		{
			name: "rollback",
			write: func(w *sqlPrivilegeWriter) error {
				return w.Rollback(ctx)
			},
			wantSQL: "ROLLBACK",
		},
		{
			name: "insert user",
			write: func(w *sqlPrivilegeWriter) error {
				return w.Insert(ctx, UserPrivilegeTable, []string{"host", "user", "select_priv"}, "%", "alice", "N")
			},
			wantSQL: "INSERT INTO mysql.`user` (`host`,`user`,`select_priv`) VALUES ('%','alice','N')",
		},
		{
			name: "insert escaped user",
			write: func(w *sqlPrivilegeWriter) error {
				return w.Insert(ctx, UserPrivilegeTable, []string{"host", "user"}, "%", `O'Reilly\%?%n`)
			},
			wantSQL: "INSERT INTO mysql.`user` (`host`,`user`) VALUES ('%','O\\'Reilly\\\\%?%n')",
		},
		{
			name: "insert ignore dynamic grant",
			write: func(w *sqlPrivilegeWriter) error {
				return w.InsertIgnore(ctx, DynamicPrivilegeTable,
					[]string{"user", "host", "priv", "with_grant_option"}, "alice", "%", "BACKUP_ADMIN", "N")
			},
			wantSQL: "INSERT IGNORE INTO mysql.`global_grants` (`user`,`host`,`priv`,`with_grant_option`) VALUES ('alice','%','BACKUP_ADMIN','N')",
		},
		{
			name: "replace global privilege",
			write: func(w *sqlPrivilegeWriter) error {
				return w.Replace(ctx, GlobalPrivilegeTable, []string{"host", "user", "priv"}, "%", "alice", "{}")
			},
			wantSQL: "REPLACE INTO mysql.`global_priv` (`host`,`user`,`priv`) VALUES ('%','alice','{}')",
		},
		{
			name: "update with arguments",
			write: func(w *sqlPrivilegeWriter) error {
				return w.Update(ctx, UserPrivilegeKey(`O'Reilly\%?%n`, "%"),
					"Select_priv=%?, authentication_string=%?", "Y", `secret'\%?%n`)
			},
			wantSQL: "UPDATE mysql.`user` SET Select_priv='Y', authentication_string='secret\\'\\\\%?%n'" +
				" WHERE `host`='%' AND `user`='O\\'Reilly\\\\%?%n'",
		},
		{
			name: "update with preformatted assignments",
			write: func(w *sqlPrivilegeWriter) error {
				return w.Update(ctx, UserPrivilegeKey("alice", "%"), "authentication_string='literal%?%n'")
			},
			wantSQL: "UPDATE mysql.`user` SET authentication_string='literal%?%n' WHERE `host`='%' AND `user`='alice'",
		},
		{
			name: "delete dynamic grant",
			write: func(w *sqlPrivilegeWriter) error {
				return w.Delete(ctx, DynamicPrivilegeKey("alice", "%", "BACKUP_ADMIN"))
			},
			wantSQL: "DELETE FROM mysql.`global_grants` WHERE `user`='alice' AND `host`='%' AND `priv`='BACKUP_ADMIN'",
		},
		{
			name: "delete database grant with predicate arguments",
			write: func(w *sqlPrivilegeWriter) error {
				return w.DeleteIf(ctx, DBPrivilegeKey("alice", "%", "app"), "Select_priv=%? OR Update_priv=%?", "N", "N")
			},
			wantSQL: "DELETE FROM mysql.`db` WHERE `host`='%' AND `db`='app' AND `user`='alice' AND (Select_priv='N' OR Update_priv='N')",
		},
		{
			name: "delete database grant with preformatted predicate",
			write: func(w *sqlPrivilegeWriter) error {
				return w.DeleteIf(ctx, DBPrivilegeKey("alice", "%", "app%?%n"), "Select_priv='N' OR Update_priv='N'")
			},
			wantSQL: "DELETE FROM mysql.`db` WHERE `host`='%' AND `db`='app%?%n' AND `user`='alice' AND (Select_priv='N' OR Update_priv='N')",
		},
		{
			name: "delete role edge",
			write: func(w *sqlPrivilegeWriter) error {
				return w.Delete(ctx, RoleEdgePrivilegeKey("reader", "%", "alice", "localhost"))
			},
			wantSQL: "DELETE FROM mysql.`role_edges` WHERE `from_host`='%' AND `from_user`='reader' AND `to_host`='localhost' AND `to_user`='alice'",
		},
		{
			name: "delete escaped account",
			write: func(w *sqlPrivilegeWriter) error {
				return w.DeleteAccountRows(ctx, UserPrivilegeTable, "user", "host", `O'Reilly\%?%n`, "host'%?%n")
			},
			wantSQL: "DELETE FROM mysql.`user` WHERE `user`='O\\'Reilly\\\\%?%n' AND `host`='host\\'%?%n'",
		},
		{
			name: "rename escaped account",
			write: func(w *sqlPrivilegeWriter) error {
				return w.RenameAccountRows(ctx, UserPrivilegeTable, "user", "host",
					`O'Reilly\%?%n`, "host'%?%n", `new'\%?%n`, `new\host%?%n`)
			},
			wantSQL: "UPDATE mysql.`user` SET `user`='new\\'\\\\%?%n', `host`='new\\\\host%?%n'" +
				" WHERE `user`='O\\'Reilly\\\\%?%n' AND `host`='host\\'%?%n'",
		},
		{
			name: "delete outgoing role edges",
			write: func(w *sqlPrivilegeWriter) error {
				return w.DeleteAccountRows(ctx, RoleEdgePrivilegeTable, "from_user", "from_host", "reader", "%")
			},
			wantSQL: "DELETE FROM mysql.`role_edges` WHERE `from_user`='reader' AND `from_host`='%'",
		},
		{
			name: "delete incoming role edges",
			write: func(w *sqlPrivilegeWriter) error {
				return w.DeleteAccountRows(ctx, RoleEdgePrivilegeTable, "to_user", "to_host", "alice", "localhost")
			},
			wantSQL: "DELETE FROM mysql.`role_edges` WHERE `to_user`='alice' AND `to_host`='localhost'",
		},
		{
			name: "rename outgoing role edges",
			write: func(w *sqlPrivilegeWriter) error {
				return w.RenameAccountRows(ctx, RoleEdgePrivilegeTable, "from_user", "from_host", "reader", "%", "writer", "localhost")
			},
			wantSQL: "UPDATE mysql.`role_edges` SET `from_user`='writer', `from_host`='localhost' WHERE `from_user`='reader' AND `from_host`='%'",
		},
		{
			name: "rename incoming role edges",
			write: func(w *sqlPrivilegeWriter) error {
				return w.RenameAccountRows(ctx, RoleEdgePrivilegeTable, "to_user", "to_host", "alice", "localhost", "bob", "%")
			},
			wantSQL: "UPDATE mysql.`role_edges` SET `to_user`='bob', `to_host`='%' WHERE `to_user`='alice' AND `to_host`='localhost'",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			executor := &recordingPrivilegeSQLExecutor{}
			writer := &sqlPrivilegeWriter{executor: executor}
			require.NoError(t, tc.write(writer))
			require.Equal(t, []string{tc.wantSQL}, executor.statements)
			t.Log(executor.statements[0])
		})
	}
}

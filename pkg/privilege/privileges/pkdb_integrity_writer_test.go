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

package privileges_test

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/privilege/privileges"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	"github.com/stretchr/testify/require"
)

// The production writer always gets both executors from one session. This
// adapter injects failures or timing without adding test hooks to its public
// API; a nil hook falls back to the session's real executor.
type writerTestSession struct {
	sessionctx.Context
	restricted sqlexec.RestrictedSQLExecutor
	executor   sqlexec.SQLExecutor
}

func (s writerTestSession) GetRestrictedSQLExecutor() sqlexec.RestrictedSQLExecutor {
	if s.restricted != nil {
		return s.restricted
	}
	return s.Context.GetRestrictedSQLExecutor()
}

func (s writerTestSession) GetSQLExecutor() sqlexec.SQLExecutor {
	if s.executor != nil {
		return s.executor
	}
	return s.Context.GetSQLExecutor()
}

func TestPrivilegeWriterAtomicity(t *testing.T) {
	store, root := setupPrivilegeIntegrity(t)
	other := testkit.NewTestKit(t, store)
	root.MustExec("create user a@'%'")
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnPrivilege)
	before := other.MustQuery("select hex(digest) from mysql.tidb_privilege_integrity order by record_type,record_key").Rows()
	writer := privileges.NewPrivilegeWriter(writerTestSession{Context: root.Session(), restricted: hookExecutor{
		RestrictedSQLExecutor: root.Session().GetRestrictedSQLExecutor(),
		before: func(sql string) error {
			if strings.HasPrefix(sql, "REPLACE INTO mysql.tidb_privilege_integrity") {
				return errors.New("injected metadata write failure")
			}
			return nil
		},
	}})
	require.NoError(t, writer.Begin(ctx, privileges.PrivilegeTxnPessimistic))
	require.ErrorContains(t, writer.Update(ctx, privileges.UserPrivilegeKey("a", "%"), "Select_priv='Y'"), "injected metadata")
	// Even an erroneous caller trying to commit a failed mutation rolls back.
	require.ErrorContains(t, writer.Commit(ctx), "injected metadata")
	other.MustQuery("select Select_priv from mysql.user where User='a'").Check(testkit.Rows("N"))
	require.Equal(t, before, other.MustQuery("select hex(digest) from mysql.tidb_privilege_integrity order by record_type,record_key").Rows())

	writer = privileges.NewPrivilegeWriter(root.Session())
	require.NoError(t, writer.Begin(ctx, privileges.PrivilegeTxnPessimistic))
	require.NoError(t, writer.Update(ctx, privileges.UserPrivilegeKey("a", "%"), "Select_priv='Y'"))
	other.MustQuery("select Select_priv from mysql.user where User='a'").Check(testkit.Rows("N"))
	require.NoError(t, writer.Commit(ctx))
	var p privileges.MySQLPrivilege
	require.NoError(t, p.LoadAll(root.Session().GetRestrictedSQLExecutor()))
	require.True(t, p.RequestVerification(nil, "a", "%", "test", "t", "", mysql.SelectPriv))
	other.MustQuery("select User from mysql.user where User in ('a','moved')").Check(testkit.Rows("a"))
}

func TestPrivilegeWriterCurrentRows(t *testing.T) {
	// Upper-layer entry points: GRANT/REVOKE of global privileges and ALTER
	// USER both call writer.Update on mysql.user. The corruption below is
	// committed by another session after this transaction's snapshot was
	// established but before its locking read, which is exactly what the
	// pessimistic verify must catch: it validates the current row, never the
	// stale snapshot, so a tampered row cannot be re-signed by an unrelated
	// update.
	for _, isolation := range []string{"READ-COMMITTED", "REPEATABLE-READ"} {
		t.Run(isolation, func(t *testing.T) {
			store, root := setupPrivilegeIntegrity(t)
			other := testkit.NewTestKit(t, store)
			root.MustExec("create user a@'%', b@'%'")
			root.MustExec("set tx_isolation=?", isolation)
			ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnPrivilege)
			writer := privileges.NewPrivilegeWriter(root.Session())
			require.NoError(t, writer.Begin(ctx, privileges.PrivilegeTxnPessimistic))
			// Establish a snapshot, then corrupt the same row before its lock.
			root.MustQuery("select Super_priv from mysql.user where User='a'").Check(testkit.Rows("N"))
			other.MustExec("update mysql.user set Super_priv='Y' where User='a'")
			// The pessimistic locking read sees the corrupted current row and
			// rejects it before modifying anything, at either isolation level.
			require.ErrorContains(t, writer.Update(ctx, privileges.UserPrivilegeKey("a", "%"), "Select_priv='Y'"), "verification failed")
			require.Error(t, writer.Commit(ctx))
			root.MustQuery("select Super_priv,Select_priv from mysql.user where User='a'").Check(testkit.Rows("Y N"))
			require.NoError(t, writer.Begin(ctx, privileges.PrivilegeTxnPessimistic))
			require.NoError(t, writer.Update(ctx, privileges.UserPrivilegeKey("b", "%"), "Select_priv='Y'"))
			require.NoError(t, writer.Commit(ctx))
			var p privileges.MySQLPrivilege
			require.NoError(t, p.LoadAll(root.Session().GetRestrictedSQLExecutor()))
			require.False(t, p.RequestVerification(nil, "a", "%", "test", "t", "", mysql.SuperPriv))
			require.True(t, p.RequestVerification(nil, "b", "%", "test", "t", "", mysql.SelectPriv))
		})
	}
}

func TestPrivilegeWriterLocksOnlyTarget(t *testing.T) {
	store, root := setupPrivilegeIntegrity(t)
	other := testkit.NewTestKit(t, store)
	root.MustExec("create user a@'%', b@'%'")
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnPrivilege)
	writer := privileges.NewPrivilegeWriter(root.Session())
	require.NoError(t, writer.Begin(ctx, privileges.PrivilegeTxnPessimistic))
	defer func() { _ = writer.Rollback(ctx) }()
	require.NoError(t, writer.LockUser(ctx, "a", "%"))
	// An unrelated write can finish while a is locked.
	other.MustExec("update mysql.user set Super_priv='Y' where User='b'")
	done := make(chan error, 1)
	go func() { done <- other.ExecToErr("update mysql.user set Super_priv='Y' where User='a'") }()
	select {
	case err := <-done:
		t.Fatalf("target row was not locked: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	require.NoError(t, writer.Update(ctx, privileges.UserPrivilegeKey("a", "%"), "Select_priv='Y'"))
	require.NoError(t, writer.Commit(ctx))
	require.NoError(t, <-done)
	var p privileges.MySQLPrivilege
	require.NoError(t, p.LoadAll(root.Session().GetRestrictedSQLExecutor()))
	require.False(t, p.RequestVerification(nil, "a", "%", "test", "t", "", mysql.SuperPriv))
}

func TestPrivilegeWriterAbsentRowRace(t *testing.T) {
	// Upper-layer entry points: GRANT of a dynamic privilege calls Replace on
	// mysql.global_grants, CREATE USER and GRANT role call InsertIgnore, and
	// REVOKE calls Update/Delete. The hook below injects the competing row at
	// the exact race point — after the writer's verify read, before its write —
	// which two concurrent statements on the same account would have to hit.
	// The injected row is unsigned, like an out-of-band write.
	for _, operation := range []string{"insert_ignore", "replace", "update", "delete"} {
		t.Run(operation, func(t *testing.T) {
			store, root := setupPrivilegeIntegrity(t)
			other := testkit.NewTestKit(t, store)
			root.MustExec("create user a@'%'")
			root.MustExec("set tx_isolation='READ-COMMITTED'")
			before := root.MustQuery("select count(*) from mysql.tidb_privilege_integrity").Rows()
			ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnPrivilege)
			injected := false
			writer := privileges.NewPrivilegeWriter(writerTestSession{Context: root.Session(), restricted: hookExecutor{
				RestrictedSQLExecutor: root.Session().GetRestrictedSQLExecutor(),
				after: func(sql string) {
					if !injected && strings.Contains(sql, "FROM mysql.`global_grants`") && strings.HasSuffix(sql, "FOR UPDATE") {
						injected = true
						other.MustExec("insert into mysql.global_grants values ('a','%','BACKUP_ADMIN','Y')")
					}
				},
			}})
			require.NoError(t, writer.Begin(ctx, privileges.PrivilegeTxnPessimistic))
			key := privileges.DynamicPrivilegeKey("a", "%", "BACKUP_ADMIN")
			cols := []string{"user", "host", "priv", "with_grant_option"}
			var err error
			switch operation {
			case "insert_ignore":
				err = writer.InsertIgnore(ctx, privileges.DynamicPrivilegeTable, cols, "a", "%", "BACKUP_ADMIN", "N")
			case "replace":
				err = writer.Replace(ctx, privileges.DynamicPrivilegeTable, cols, "a", "%", "BACKUP_ADMIN", "N")
			case "update":
				err = writer.Update(ctx, key, "With_grant_option='N'")
			case "delete":
				err = writer.Delete(ctx, key)
			}
			require.True(t, injected)
			if operation == "replace" {
				// REPLACE keeps its ordinary overwrite semantics: this transaction
				// wins the race, and the re-read signs only its own values.
				require.NoError(t, err)
				require.NoError(t, writer.Commit(ctx))
				other.MustQuery("select With_grant_option from mysql.global_grants where User='a'").Check(testkit.Rows("N"))
				beforeCount, convErr := strconv.Atoi(before[0][0].(string))
				require.NoError(t, convErr)
				require.Equal(t, testkit.Rows(strconv.Itoa(beforeCount+1)),
					other.MustQuery("select count(*) from mysql.tidb_privilege_integrity").Rows())
				var p privileges.MySQLPrivilege
				require.NoError(t, p.LoadAll(root.Session().GetRestrictedSQLExecutor()))
				require.True(t, p.RequestDynamicVerification(nil, "a", "%", "BACKUP_ADMIN", false))
				return
			}
			if operation == "update" || operation == "delete" {
				require.NoError(t, err)
				require.NoError(t, writer.Commit(ctx))
			} else {
				require.Error(t, err)
				require.Error(t, writer.Commit(ctx))
			}
			other.MustQuery("select With_grant_option from mysql.global_grants where User='a'").Check(testkit.Rows("Y"))
			require.Equal(t, before, other.MustQuery("select count(*) from mysql.tidb_privilege_integrity").Rows())
			// Verification is read-only: it does not adopt the inserted row.
			var p privileges.MySQLPrivilege
			require.NoError(t, p.LoadAll(root.Session().GetRestrictedSQLExecutor()))
			require.False(t, p.RequestDynamicVerification(nil, "a", "%", "BACKUP_ADMIN", false))
			require.Equal(t, before, other.MustQuery("select count(*) from mysql.tidb_privilege_integrity").Rows())
		})
	}
}

func TestPrivilegeWriterSQLValuesAndRename(t *testing.T) {
	_, root := setupPrivilegeIntegrity(t)
	root.MustExec("create user 'trimmed '@'%'")
	root.MustExec("grant select on *.* to 'trimmed '@'%'")
	root.MustExec("drop user 'trimmed '@'%'")
	root.MustExec("create user 'percent%?%n'@'%' attribute '{\"literal\":\"%? %n 100%\"}'")
	root.MustExec("alter user 'percent%?%n'@'%' attribute '{\"literal\":\"%? %n quote'' 100%\"}'")
	root.MustExec("set password for 'percent%?%n'@'%'='pass%?%n'")
	root.MustExec("grant select on test.* to 'percent%?%n'@'%'")
	root.MustExec("grant backup_admin on *.* to 'percent%?%n'@'%'")
	root.MustExec("alter user 'percent%?%n'@'%' require ssl")
	root.MustExec("create role r@'%'")
	root.MustExec("grant r@'%' to 'percent%?%n'@'%'")
	root.MustExec("rename user 'percent%?%n'@'%' to renamed@'%'")
	// Plain Update refuses to change key columns: the post-write re-read
	// searches by the original key, and a moved row would strand the old key's
	// signature while the new key gets signed out of band. RENAME USER goes
	// through RenameAccountRows, which moves data, removal and re-signing together.
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnPrivilege)
	writer := privileges.NewPrivilegeWriter(root.Session())
	require.NoError(t, writer.Begin(ctx, privileges.PrivilegeTxnPessimistic))
	require.ErrorContains(t, writer.Update(ctx, privileges.UserPrivilegeKey("renamed", "%"), "User='moved'"), "identity")
	require.Error(t, writer.Commit(ctx))
	root.MustQuery("select User from mysql.user where User in ('renamed','moved')").Check(testkit.Rows("renamed"))
	// Changing the session time zone must not change a TIMESTAMP signature.
	root.MustExec("set time_zone='+11:00'")
	var p privileges.MySQLPrivilege
	require.NoError(t, p.LoadAll(root.Session().GetRestrictedSQLExecutor()))
	require.True(t, p.RequestVerification(nil, "renamed", "%", "test", "t", "", mysql.SelectPriv))
	require.True(t, p.RequestDynamicVerification(nil, "renamed", "%", "BACKUP_ADMIN", false))
	root.MustExec("revoke backup_admin on *.* from renamed@'%'")
	root.MustExec("revoke select on test.* from renamed@'%'")
	root.MustExec("drop user renamed@'%'")
	root.MustQuery("select count(*) from mysql.global_priv where User='renamed'").Check(testkit.Rows("0"))
	require.NoError(t, p.LoadAll(root.Session().GetRestrictedSQLExecutor()))
	require.True(t, p.RequestVerification(nil, "root", "%", "test", "t", "", mysql.SelectPriv))
}

func TestPrivilegeIntegrityConcurrentInitialization(t *testing.T) {
	// Concurrency is simulated with the after-hook: the moment the outer
	// initialization takes its metadata snapshot (the first SELECT over
	// mysql.tidb_privilege_integrity), the hook runs a complete second
	// initialization on another session — as if another administrator
	// finished initializing between our snapshot and our writes. REPLACE makes
	// both writers converge on identical signatures for the same rows.
	store, root := setupPrivilegeIntegrity(t)
	other := testkit.NewTestKit(t, store)
	root.MustExec("create user a@'%'")
	root.MustExec("grant select on test.* to a@'%'")
	root.MustExec("delete from mysql.tidb_privilege_integrity")
	const signaturesSQL = "select hex(digest) from mysql.tidb_privilege_integrity order by record_type,record_key"
	var concurrentSignatures [][]any
	signed, err := privileges.InitializePrivilegeIntegrity(context.Background(), hookExecutor{
		RestrictedSQLExecutor: root.Session().GetRestrictedSQLExecutor(),
		after: func(sql string) {
			if concurrentSignatures != nil || !strings.HasPrefix(sql, "SELECT record_type,") {
				return
			}
			// The other initialization lands after our metadata snapshot. Both
			// initializations must finish with valid signatures for the same rows.
			_, err := privileges.InitializePrivilegeIntegrity(context.Background(), other.Session().GetRestrictedSQLExecutor())
			require.NoError(t, err)
			concurrentSignatures = other.MustQuery(signaturesSQL).Rows()
		},
	})
	require.NoError(t, err)
	require.NotEmpty(t, signed, "both writers sign every row they found unsigned")
	require.NotEmpty(t, concurrentSignatures)
	require.Equal(t, concurrentSignatures, root.MustQuery(signaturesSQL).Rows())
	var p privileges.MySQLPrivilege
	require.NoError(t, p.LoadAll(root.Session().GetRestrictedSQLExecutor()))
	require.True(t, p.RequestVerification(nil, "a", "%", "test", "t", "", mysql.SelectPriv))
	require.False(t, p.RequestVerification(nil, "a", "%", "test", "t", "", mysql.SuperPriv))
	require.True(t, p.RequestVerification(nil, "root", "%", "test", "t", "", mysql.SelectPriv))
}

func TestPrivilegeIntegrityLoadSnapshot(t *testing.T) {
	store, root := setupPrivilegeIntegrity(t)
	other := testkit.NewTestKit(t, store)
	root.MustExec("create user a@'%'")
	root.MustExec("grant select on *.* to a@'%'")
	injected := false
	var p privileges.MySQLPrivilege
	require.NoError(t, p.LoadAll(hookExecutor{
		RestrictedSQLExecutor: root.Session().GetRestrictedSQLExecutor(),
		after: func(sql string) {
			if !injected && strings.HasPrefix(sql, "SELECT record_type,") {
				injected = true
				other.MustExec("update mysql.user set Select_priv='N' where User='a'")
			}
		},
	}))
	require.True(t, injected)
	// The hook's committed UPDATE lands mid-load. Verification and cache
	// decoding run in one repeatable-read snapshot opened before it, so the
	// first LoadAll consistently serves the old signed row — a load must never
	// mix verified and unverified versions of the same data.
	require.True(t, p.RequestVerification(nil, "a", "%", "test", "t", "", mysql.SelectPriv))
	// The next LoadAll takes a fresh snapshot: the row no longer matches its
	// signature, so the account's grant is denied until it is re-signed.
	require.NoError(t, p.LoadAll(root.Session().GetRestrictedSQLExecutor()))
	require.False(t, p.RequestVerification(nil, "a", "%", "test", "t", "", mysql.SelectPriv))
}

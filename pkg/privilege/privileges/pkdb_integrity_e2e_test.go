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
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/core/resolve"
	"github.com/pingcap/tidb/pkg/privilege"
	"github.com/pingcap/tidb/pkg/privilege/privileges"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/pkdb_smcrypto"
	"github.com/pingcap/tidb/pkg/util/pkdb_smcrypto/keytest"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	"github.com/stretchr/testify/require"
)

// hookExecutor injects failures or timing around the real restricted executor
// without adding test hooks to production APIs. before runs before each
// statement and replaces it when it returns an error; after runs after a
// successful execution.
type hookExecutor struct {
	sqlexec.RestrictedSQLExecutor
	before func(string) error
	after  func(string)
}

func (e hookExecutor) ExecRestrictedSQL(ctx context.Context, opts []sqlexec.OptionFuncAlias, sql string, args ...any) ([]chunk.Row, []*resolve.ResultField, error) {
	if e.before != nil {
		if err := e.before(sql); err != nil {
			return nil, nil, err
		}
	}
	rows, fields, err := e.RestrictedSQLExecutor.ExecRestrictedSQL(ctx, opts, sql, args...)
	if err == nil && e.after != nil {
		e.after(sql)
	}
	return rows, fields, err
}

// hookSQLExecutor is the SQLExecutor counterpart of hookExecutor.
type hookSQLExecutor struct {
	sqlexec.SQLExecutor
	before func(string) error
}

func (e hookSQLExecutor) ExecuteInternal(ctx context.Context, sql string, args ...any) (sqlexec.RecordSet, error) {
	if err := e.before(sql); err != nil {
		return nil, err
	}
	return e.SQLExecutor.ExecuteInternal(ctx, sql, args...)
}

func TestPrivilegeIntegritySchema(t *testing.T) {
	tk := testkit.NewTestKit(t, createStoreAndPrepareDB(t))
	privileges.CheckPrivilegeIntegritySchema(t, tk.Session().GetRestrictedSQLExecutor())
}

type unavailableIntegrityKeyStore struct {
	keytest.Store
	reads int
}

func (s *unavailableIntegrityKeyStore) Identifier(context.Context) ([]byte, error) {
	s.reads++
	return nil, errors.New("injected keyring failure")
}

func TestPrivilegeIntegrityStopsOnUnavailable(t *testing.T) {
	_, root := setupPrivilegeIntegrity(t)
	// Populate every protected table so the first table visited hits the failing
	// signer regardless of map iteration order. mysql.user has multiple rows.
	root.MustExec("create user a@'%', b@'%'")
	root.MustExec("alter user a@'%' require ssl")
	root.MustExec("grant select on test.* to a@'%'")
	root.MustExec("grant backup_admin on *.* to a@'%'")
	root.MustExec("create role r@'%'")
	root.MustExec("grant r@'%' to a@'%'")
	keyStore := &unavailableIntegrityKeyStore{}
	smcrypto.SetStore(keyStore)
	verificationReads := 0
	executor := hookExecutor{
		RestrictedSQLExecutor: root.Session().GetRestrictedSQLExecutor(),
		before: func(sql string) error {
			if strings.HasPrefix(sql, "SELECT HIGH_PRIORITY CAST(") {
				verificationReads++
			}
			return nil
		},
	}
	var p privileges.MySQLPrivilege
	require.NoError(t, p.LoadAll(executor))
	require.Equal(t, 1, keyStore.reads, "stop signing after the first keyring failure")
	require.Equal(t, 1, verificationReads, "stop scanning other tables after verification becomes unavailable")
	// Authentication data still loads, while all authorization is denied.
	require.Contains(t, p.UserMap, "root")
	require.Contains(t, p.UserMap, "a")
	require.False(t, p.RequestVerification(nil, "root", "%", "test", "t", "", mysql.SelectPriv))
	require.False(t, p.RequestVerification(nil, "a", "%", "test", "t", "", mysql.SelectPriv))
}

func TestPrivilegeIntegrityEndToEnd(t *testing.T) {
	store := createStoreAndPrepareDB(t)
	root := testkit.NewTestKit(t, store)
	original := *config.GetGlobalConfig()
	defer config.StoreGlobalConfig(&original)
	config.UpdateGlobal(func(c *config.Config) {
		c.Security.SMCrypto.Backend = config.SMCryptoBackendSoftware
		c.Security.SMCrypto.AutoCreate = true
	})
	keyStore := &keytest.Store{}
	smcrypto.SetStore(keyStore)
	defer smcrypto.SetStore(nil)
	// The explicit initialization reports every baseline it creates.
	require.Equal(t, []string{"mysql.user{host=%, user=root}"}, initializeBaseline(t, root))
	root.MustExec("create user a@'%', b@'%'")
	root.MustExec("create role r@'%'")
	root.MustExec("create role upstream@'%'")
	root.MustExec("grant delete on test.* to upstream@'%'")
	root.MustExec("grant upstream@'%' to r@'%'")
	root.MustExec("grant select on test.* to a@'%', b@'%'")
	root.MustExec("grant update on test.* to r@'%'")
	root.MustExec("grant r@'%' to a@'%'")
	// The baselines existed before any protected writes.
	// LoadAll itself only verifies the resulting snapshot.
	var reusable privileges.MySQLPrivilege
	require.NoError(t, reusable.LoadAll(root.Session().GetRestrictedSQLExecutor()))
	require.True(t, reusable.RequestVerification(nil, "a", "%", "test", "t", "", mysql.SelectPriv))
	baseline := root.MustQuery("select hex(digest) from mysql.tidb_privilege_integrity order by record_type, record_key").Rows()
	require.NotEmpty(t, baseline)
	smcrypto.SetStore(nil)
	require.NoError(t, reusable.LoadAll(root.Session().GetRestrictedSQLExecutor()))
	require.False(t, reusable.RequestVerification(nil, "a", "%", "test", "t", "", mysql.SelectPriv))
	smcrypto.SetStore(keyStore)
	require.NoError(t, reusable.LoadAll(root.Session().GetRestrictedSQLExecutor()))
	require.True(t, reusable.RequestVerification(nil, "a", "%", "test", "t", "", mysql.SelectPriv))
	root.MustExec("flush privileges")
	login := func(name string) *testkit.TestKit {
		tk := testkit.NewTestKit(t, store)
		require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: name, Hostname: "localhost"}, nil, nil, nil))
		return tk
	}
	a, b := login("a"), login("b")
	roles := []*auth.RoleIdentity{{Username: "r", Hostname: "%"}}
	check := func(tk *testkit.TestKit, p mysql.PrivilegeType) bool {
		return privilege.GetPrivilegeManager(tk.Session()).RequestVerification(roles, "test", "t", "", p)
	}
	require.True(t, check(a, mysql.SelectPriv))
	require.True(t, check(a, mysql.UpdatePriv))
	require.True(t, check(a, mysql.DeletePriv))
	root.MustExec("grant insert on test.* to a@'%'")
	require.True(t, check(a, mysql.InsertPriv))
	root.MustExec("revoke insert on test.* from a@'%'")
	require.False(t, check(a, mysql.InsertPriv))
	root.MustExec("create user c@'%'")
	root.MustExec("alter user c@'%' identified by 'secret'")
	root.MustExec("rename user c@'%' to d@'%'")
	root.MustExec("drop user d@'%'")
	root.MustExec("revoke r@'%' from a@'%'")
	require.False(t, check(a, mysql.UpdatePriv))
	root.MustExec("grant r@'%' to a@'%'")
	require.True(t, check(a, mysql.UpdatePriv))
	// Hardware/key infrastructure failure publishes zero authority, not an
	// empty authentication cache, and a later reload can recover.
	smcrypto.SetStore(nil)
	root.MustExec("flush privileges")
	require.False(t, check(a, mysql.SelectPriv))
	require.False(t, check(login("b"), mysql.SelectPriv))
	smcrypto.SetStore(keyStore)
	root.MustExec("flush privileges")
	require.True(t, check(a, mysql.SelectPriv))
	// A reload of unchanged data must not regenerate existing digests.
	require.Equal(t, baseline, root.MustQuery("select hex(digest) from mysql.tidb_privilege_integrity order by record_type, record_key").Rows())
	before := root.MustQuery("select hex(digest) from mysql.tidb_privilege_integrity order by record_type, record_key").Rows()
	require.Error(t, root.ExecToErr("grant select on test.* to a@'%', missing@'%'"))
	require.Equal(t, before, root.MustQuery("select hex(digest) from mysql.tidb_privilege_integrity order by record_type, record_key").Rows())
	// Tampered role privileges must not flow through an existing active role.
	root.MustExec("update mysql.db set Update_priv='N', Delete_priv='Y' where User='r'")
	root.MustExec("flush privileges")
	require.False(t, check(a, mysql.DeletePriv))
	// The valid upstream role must also be unreachable through the corrupt
	// intermediate role, even when it was active before the reload.
	require.False(t, check(a, mysql.UpdatePriv))
	require.True(t, check(a, mysql.SelectPriv))
	require.True(t, check(b, mysql.SelectPriv))
	// Deleting an edge is detected by its remaining metadata and isolates only
	// the recipient, not unrelated users.
	root.MustExec("delete from mysql.role_edges where TO_USER='a'")
	root.MustExec("flush privileges")
	require.False(t, check(a, mysql.SelectPriv))
	require.NoError(t, login("a").Session().Auth(&auth.UserIdentity{Username: "a", Hostname: "localhost"}, nil, nil, nil))
	require.True(t, check(b, mysql.SelectPriv))
	// User records remain available for authentication but all grants are isolated.
	root.MustExec("update mysql.user set Super_priv='Y' where User='a'")
	root.MustExec("flush privileges")
	require.False(t, check(a, mysql.SelectPriv))
	require.False(t, check(login("a"), mysql.SelectPriv))
	require.True(t, check(b, mysql.SelectPriv))
	root.MustExec("insert into mysql.tables_priv (Host,DB,User,Table_name,Table_priv) values ('%','test','a','t','Select')")
	root.MustExec("flush privileges")
	require.False(t, check(a, mysql.SelectPriv))
}

// initializeBaseline runs the explicit initialization and returns the names
// of the records it signed.
func initializeBaseline(t *testing.T, root *testkit.TestKit) []string {
	signed, err := privileges.InitializePrivilegeIntegrity(context.Background(), root.Session().GetRestrictedSQLExecutor())
	require.NoError(t, err)
	names := make([]string, len(signed))
	for i, key := range signed {
		names[i] = key.String()
	}
	return names
}

func setupPrivilegeIntegrity(t *testing.T) (kv.Storage, *testkit.TestKit) {
	store := createStoreAndPrepareDB(t)
	root := testkit.NewTestKit(t, store)
	original := *config.GetGlobalConfig()
	t.Cleanup(func() {
		config.StoreGlobalConfig(&original)
		smcrypto.SetStore(nil)
	})
	config.UpdateGlobal(func(c *config.Config) {
		c.Security.SMCrypto.Backend = config.SMCryptoBackendSoftware
		c.Security.SMCrypto.AutoCreate = true
	})
	smcrypto.SetStore(&keytest.Store{})
	initializeBaseline(t, root)
	return store, root
}

func TestPrivilegeIntegrityConcurrentReloads(t *testing.T) {
	_, root := setupPrivilegeIntegrity(t)
	root.MustExec("create user a@'%'")
	root.MustExec("grant select on test.* to a@'%'")
	root.MustExec("flush privileges")
	entered, resume := make(chan struct{}), make(chan struct{})
	var resumeOnce sync.Once
	unblock := func() { resumeOnce.Do(func() { close(resume) }) }
	defer unblock()
	first := true
	h := privileges.NewHandle(hookExecutor{
		RestrictedSQLExecutor: root.Session().GetRestrictedSQLExecutor(),
		before: func(sql string) error {
			if first && strings.HasPrefix(sql, "SELECT record_type,") {
				first = false
				close(entered)
				<-resume
			}
			return nil
		},
	})
	firstDone := make(chan error, 1)
	go func() { firstDone <- h.Update() }()
	<-entered // The first reload now owns an active transaction on h.sctx.
	started, secondDone := make(chan struct{}), make(chan error, 1)
	go func() {
		close(started)
		secondDone <- h.Update()
	}()
	<-started
	select {
	case err := <-secondDone:
		unblock()
		<-firstDone
		t.Fatalf("overlapping reload did not wait for the session: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	unblock()
	require.NoError(t, <-firstDone)
	require.NoError(t, <-secondDone)
	require.True(t, h.Get().RequestVerification(nil, "a", "%", "test", "t", "", mysql.SelectPriv))
}

func TestPrivilegeIntegrityLoginTracking(t *testing.T) {
	store, root := setupPrivilegeIntegrity(t)
	root.MustExec("create user tracked@'%' failed_login_attempts 3 password_lock_time 1m")
	root.MustExec("create user other@'%'")
	root.MustExec("grant select on test.* to tracked@'%'")
	root.MustExec("flush privileges")
	login := func(password []byte) error {
		tk := testkit.NewTestKit(t, store)
		return tk.Session().Auth(&auth.UserIdentity{Username: "tracked", Hostname: "localhost"}, password, nil, nil)
	}
	stateSQL := "select user_attributes->>'$.Password_locking.failed_login_count', user_attributes->>'$.Password_locking.auto_account_locked' from mysql.user where User='tracked'"
	check := func(state string) {
		root.MustQuery(stateSQL).Check(testkit.Rows(state))
		root.MustExec("flush privileges")
		var p privileges.MySQLPrivilege
		require.NoError(t, p.LoadAll(root.Session().GetRestrictedSQLExecutor()))
		require.True(t, p.RequestVerification(nil, "tracked", "%", "test", "t", "", mysql.SelectPriv))
	}
	// A normal failed login changes the row but must leave its grants valid.
	require.ErrorContains(t, login([]byte("wrong")), "Access denied")
	check("1 N")
	root.MustExec("grant insert on test.* to tracked@'%'")
	// A successful login clears the counter and updates the signature too.
	require.NoError(t, login(nil))
	check("0 N")
	for range 2 {
		require.ErrorContains(t, login([]byte("wrong")), "Access denied")
	}
	require.ErrorContains(t, login([]byte("wrong")), "Account is blocked")
	check("3 Y")

	// Seed an expired lock through a signed transaction to exercise automatic
	// unlocking without waiting for the wall-clock lock duration.
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnPrivilege)
	writer := privileges.NewPrivilegeWriter(root.Session())
	require.NoError(t, writer.Begin(ctx, privileges.PrivilegeTxnPessimistic))
	require.NoError(t, writer.Update(ctx, privileges.UserPrivilegeKey("tracked", "%"), "user_attributes=JSON_SET(user_attributes, '$.Password_locking.auto_locked_last_changed', %?)", time.Now().Add(-90*time.Second).Format(time.UnixDate)))
	require.NoError(t, writer.Commit(ctx))
	root.MustExec("flush privileges")
	require.NoError(t, login(nil))
	check("0 N")

	// An unrelated corrupt account must not break login-state updates.
	root.MustExec("update mysql.user set Super_priv='Y' where User='other'")
	root.MustExec("flush privileges")
	require.ErrorContains(t, login([]byte("wrong")), "Access denied")
	check("1 N")
	require.NoError(t, login(nil))
	check("0 N")
	// Updating a counter must never bless corruption of the same user's row.
	root.MustExec("update mysql.user set Super_priv='Y' where User='tracked'")
	require.ErrorContains(t, login([]byte("wrong")), "privilege integrity verification failed")
	root.MustQuery(stateSQL).Check(testkit.Rows("0 N"))
	var p privileges.MySQLPrivilege
	require.NoError(t, p.LoadAll(root.Session().GetRestrictedSQLExecutor()))
	require.False(t, p.RequestVerification(nil, "tracked", "%", "test", "t", "", mysql.SuperPriv))
}

func TestPrivilegeIntegrityInitializationFailure(t *testing.T) {
	_, root := setupPrivilegeIntegrity(t)
	root.MustExec("create user a@'%'")
	root.MustExec("grant select on test.* to a@'%'")
	root.MustExec("delete from mysql.tidb_privilege_integrity")
	smcrypto.SetStore(nil)
	signed, err := privileges.InitializePrivilegeIntegrity(context.Background(), root.Session().GetRestrictedSQLExecutor())
	require.Error(t, err)
	require.Empty(t, signed)
	root.MustQuery("select count(*) from mysql.tidb_privilege_integrity").Check(testkit.Rows("0"))
	// Neither cache reload nor a write may bypass failed initialization.
	root.MustExec("flush privileges")
	var p privileges.MySQLPrivilege
	require.NoError(t, p.LoadAll(root.Session().GetRestrictedSQLExecutor()))
	require.False(t, p.RequestVerification(nil, "a", "%", "test", "t", "", mysql.SelectPriv))
	require.ErrorContains(t, root.ExecToErr("grant select on *.* to a@'%'"), "baseline is missing")
	smcrypto.SetStore(&keytest.Store{})
	root.MustExec("flush privileges")
	root.MustQuery("select count(*) from mysql.tidb_privilege_integrity").Check(testkit.Rows("0"))
	// A partial initialization must roll back every signature if a later write
	// fails, including when the caller cancels its context.
	for _, canceled := range []bool{false, true} {
		ctx, cancel := context.WithCancel(context.Background())
		writes := 0
		expectedErr := errors.New("injected initialization failure")
		if canceled {
			expectedErr = context.Canceled
		}
		signed, err := privileges.InitializePrivilegeIntegrity(ctx, hookExecutor{
			RestrictedSQLExecutor: root.Session().GetRestrictedSQLExecutor(),
			before: func(sql string) error {
				if strings.HasPrefix(sql, "REPLACE INTO mysql.tidb_privilege_integrity") {
					writes++
					if writes == 2 {
						if canceled {
							cancel()
						}
						return expectedErr
					}
				}
				return nil
			},
		})
		cancel()
		require.ErrorIs(t, err, expectedErr)
		require.Empty(t, signed)
		require.Equal(t, 2, writes)
		require.False(t, root.Session().GetSessionVars().InTxn())
		root.MustQuery("select count(*) from mysql.tidb_privilege_integrity").Check(testkit.Rows("0"))
	}
	// Retrying the explicit initialization is atomic and idempotent: it keeps
	// existing signatures and reports only the records it newly signed.
	require.ElementsMatch(t, []string{
		"mysql.db{host=%, db=test, user=a}",
		"mysql.global_priv{host=%, user=a}",
		"mysql.user{host=%, user=a}",
		"mysql.user{host=%, user=root}",
	}, initializeBaseline(t, root))
	before := root.MustQuery("select hex(digest) from mysql.tidb_privilege_integrity order by record_type,record_key").Rows()
	require.NotEmpty(t, before)
	require.Empty(t, initializeBaseline(t, root))
	require.Equal(t, before, root.MustQuery("select hex(digest) from mysql.tidb_privilege_integrity order by record_type,record_key").Rows())
	require.NoError(t, p.LoadAll(root.Session().GetRestrictedSQLExecutor()))
	require.True(t, p.RequestVerification(nil, "a", "%", "test", "t", "", mysql.SelectPriv))
}

// Startup only counts unsigned rows: it never signs them, so a tampered row
// whose signature was deleted stays denied across a restart until an
// administrator runs the explicit initialization.
func TestPrivilegeIntegrityUnsignedCount(t *testing.T) {
	_, root := setupPrivilegeIntegrity(t)
	count := func() (unsigned, total int) {
		executor := root.Session().GetRestrictedSQLExecutor()
		u, total, err := privileges.CountUnsignedPrivilegeRecords(context.Background(), executor)
		require.NoError(t, err)
		return u, total
	}
	signed, total := count()
	require.Equal(t, 1, total, "root has one mysql.user row")
	require.Zero(t, signed)
	root.MustExec("create user a@'%'")
	root.MustExec("grant select on test.* to a@'%'")
	_, total = count()
	require.Equal(t, 4, total)
	require.Zero(t, signed, "protected writes sign their own rows")
	// A tampered row keeps its signature and is reported as signed: only a
	// missing baseline counts here, verification handles the rest.
	root.MustExec("update mysql.user set Super_priv='Y' where User='a'")
	unsigned, _ := count()
	require.Zero(t, unsigned)
	root.MustExec("delete from mysql.tidb_privilege_integrity where record_type='user' and record_key=unhex(?)",
		userRecordKeyHex(t, root, "a"))
	unsigned, _ = count()
	require.Equal(t, 1, unsigned)
	// Counting must not depend on the signing service.
	smcrypto.SetStore(nil)
	unsigned, _ = count()
	require.Equal(t, 1, unsigned)
}

// SignPrivilegeRecords signs exactly the requested records, inside the
// caller's transaction, and never adopts other unsigned rows.
func TestPrivilegeIntegritySignPrivilegeRecords(t *testing.T) {
	_, root := setupPrivilegeIntegrity(t)
	root.MustExec("create user a@'%'")
	root.MustExec("delete from mysql.tidb_privilege_integrity")
	executor := root.Session().GetRestrictedSQLExecutor()
	ctx := context.Background()
	count := func() (signed, total int) {
		unsigned, total, err := privileges.CountUnsignedPrivilegeRecords(ctx, executor)
		require.NoError(t, err)
		return total - unsigned, total
	}
	signed, total := count()
	require.Equal(t, 3, total, "root, a and a's global_priv rows")
	require.Zero(t, signed)

	// The signature follows the caller's transaction.
	root.MustExec("begin")
	require.NoError(t, privileges.SignPrivilegeRecords(ctx, executor, privileges.UserPrivilegeKey("a", "%")))
	root.MustExec("rollback")
	signed, _ = count()
	require.Zero(t, signed)

	require.NoError(t, privileges.SignPrivilegeRecords(ctx, executor, privileges.UserPrivilegeKey("a", "%")))
	signed, _ = count()
	require.Equal(t, 1, signed, "only a's mysql.user row is signed")
	require.Equal(t, []string{"mysql.global_priv{host=%, user=a}", "mysql.user{host=%, user=root}"},
		initializeBaseline(t, root))
	require.Error(t, privileges.SignPrivilegeRecords(ctx, executor, privileges.UserPrivilegeKey("missing", "%")))
}

// userRecordKeyHex returns the encoded record_key of a user's mysql.user
// signature. The key is the canonical encoding, whose last field is the
// length-prefixed user name.
func userRecordKeyHex(t *testing.T, root *testkit.TestKit, user string) string {
	suffix := binary.BigEndian.AppendUint64(nil, uint64(len(user)))
	suffix = append(suffix, user...)
	const userKeysSQL = "select hex(record_key) from mysql.tidb_privilege_integrity where record_type='user'"
	for _, row := range root.MustQuery(userKeysSQL).Rows() {
		key, err := hex.DecodeString(row[0].(string))
		require.NoError(t, err)
		if bytes.HasSuffix(key, suffix) {
			return row[0].(string)
		}
	}
	require.FailNow(t, "no mysql.user signature for", user)
	return ""
}

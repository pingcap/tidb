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
	"strings"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/privilege/privileges"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/util/pkdb_smcrypto"
	"github.com/stretchr/testify/require"
)

const privilegeSignaturesSQL = "SELECT record_type, HEX(record_key), HEX(digest), key_version " +
	"FROM mysql.tidb_privilege_integrity ORDER BY record_type, record_key"

// DROP USER never signs or verifies, so it must succeed while the keyring is
// unavailable even when the row's signature is corrupt: the authorized caller
// can always remove corrupt data. (The automatic cache refresh after the drop
// reads the keyring once and fails open; it does not affect the statement.)
func TestPrivilegeIntegrityDropUserWithoutKeyring(t *testing.T) {
	_, root := setupPrivilegeIntegrity(t)
	root.MustExec("CREATE USER a@'%'")
	root.MustExec("GRANT BACKUP_ADMIN ON *.* TO a@'%'")
	root.MustExec("UPDATE mysql.tidb_privilege_integrity SET digest=x'00' WHERE record_type='global_grants'")
	keyStore := &unavailableIntegrityKeyStore{}
	smcrypto.SetStore(keyStore)
	root.MustExec("DROP USER a@'%'")
	root.MustQuery("SELECT count(*) FROM mysql.global_grants").Check(testkit.Rows("0"))
	root.MustQuery("SELECT count(*) FROM mysql.tidb_privilege_integrity WHERE record_type='global_grants'").Check(testkit.Rows("0"))
}

func TestPrivilegeWriterDeleteIfPreservesSignature(t *testing.T) {
	_, root := setupPrivilegeIntegrity(t)
	root.MustExec("CREATE USER a@'%'")
	root.MustExec("GRANT SELECT ON test.* TO a@'%'")
	baseline := root.MustQuery(privilegeSignaturesSQL).Rows()
	root.MustExec("UPDATE mysql.db SET Insert_priv='Y' WHERE User='a'")
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnPrivilege)
	writer := privileges.NewPrivilegeWriter(root.Session())
	key := privileges.DBPrivilegeKey("a", "%", "test")
	require.NoError(t, writer.Begin(ctx, privileges.PrivilegeTxnPessimistic))
	require.NoError(t, writer.DeleteIf(ctx, key, "Select_priv=%?", "N"))
	require.NoError(t, writer.Commit(ctx))
	require.Equal(t, baseline, root.MustQuery(privilegeSignaturesSQL).Rows())
	root.MustQuery("SELECT Select_priv, Insert_priv FROM mysql.db WHERE User='a'").Check(testkit.Rows("Y Y"))
	var p privileges.MySQLPrivilege
	require.NoError(t, p.LoadAll(root.Session().GetRestrictedSQLExecutor()))
	require.False(t, p.RequestVerification(nil, "a", "%", "test", "t", "", mysql.InsertPriv))
	// Updates still reject the corruption; a matching deletion can remove it.
	require.NoError(t, writer.Begin(ctx, privileges.PrivilegeTxnPessimistic))
	require.ErrorContains(t, writer.Update(ctx, key, "Update_priv='Y'"), "verification failed")
	require.Error(t, writer.Commit(ctx))
	require.NoError(t, writer.Begin(ctx, privileges.PrivilegeTxnPessimistic))
	require.NoError(t, writer.DeleteIf(ctx, key, "Select_priv=%?", "Y"))
	require.NoError(t, writer.Commit(ctx))
	root.MustQuery("SELECT count(*) FROM mysql.db WHERE User='a'").Check(testkit.Rows("0"))
	root.MustQuery("SELECT count(*) FROM mysql.tidb_privilege_integrity WHERE record_type='db'").Check(testkit.Rows("0"))
}

// seedDropAccountFixture creates the unrelated account and role that must
// survive a DROP USER of account a.
func seedDropAccountFixture(root *testkit.TestKit) {
	root.MustExec("CREATE USER b@'%'")
	root.MustExec("CREATE ROLE r@'%'")
	root.MustExec("GRANT r@'%' TO b@'%'")
	root.MustExec("GRANT SELECT ON other.* TO b@'%'")
}

// createDroppableAccount creates 'a '@'%' with rows in every protected table,
// including role edges in both directions to and from b. The trailing space is
// deliberate: SQL string comparison ignores trailing spaces, so dropping
// 'a '@'%' must clean up rows that WHERE User='a' also matches, and the
// recreated account must verify under the bare name 'a'.
func createDroppableAccount(root *testkit.TestKit) {
	root.MustExec("CREATE USER 'a '@'%'")
	root.MustExec("ALTER USER a@'%' REQUIRE SSL")
	root.MustExec("GRANT SELECT ON test.* TO a@'%'")
	root.MustExec("GRANT BACKUP_ADMIN ON *.* TO a@'%'")
	root.MustExec("GRANT r@'%' TO a@'%'")
	root.MustExec("GRANT a@'%' TO b@'%'")
}

// recreateDroppedAccount recreates a@% with the same grants and returns a
// verified snapshot, proving the account is usable again after the drop.
func recreateDroppedAccount(t *testing.T, root *testkit.TestKit) privileges.MySQLPrivilege {
	t.Helper()
	createDroppableAccount(root)
	var p privileges.MySQLPrivilege
	require.NoError(t, p.LoadAll(root.Session().GetRestrictedSQLExecutor()))
	require.True(t, p.RequestVerification(nil, "a", "%", "test", "t", "", mysql.SelectPriv))
	return p
}

func TestPrivilegeIntegrityDropCorruptAccount(t *testing.T) {
	_, root := setupPrivilegeIntegrity(t)
	seedDropAccountFixture(root)
	baseline := root.MustQuery(privilegeSignaturesSQL).Rows()
	createDroppableAccount(root)
	root.MustExec("UPDATE mysql.user SET Super_priv='Y' WHERE User='a'")
	root.MustExec("UPDATE mysql.global_priv SET Priv='{}' WHERE User='a'")
	root.MustExec("UPDATE mysql.db SET Insert_priv='Y' WHERE User='a'")
	root.MustExec("UPDATE mysql.role_edges SET WITH_ADMIN_OPTION='Y' WHERE FROM_USER='a' OR TO_USER='a'")
	root.MustExec("UPDATE mysql.tidb_privilege_integrity SET digest=x'00' WHERE record_type='global_grants'")
	root.MustExec("FLUSH PRIVILEGES")
	root.MustExec("DROP USER 'a '@'%'")
	// Existing corrupt rows are deleted with their signatures, including role
	// edges in both directions; unrelated accounts and signatures survive.
	require.Equal(t, baseline, root.MustQuery(privilegeSignaturesSQL).Rows())
	root.MustQuery("SELECT count(*) FROM mysql.user WHERE User='a'").Check(testkit.Rows("0"))
	root.MustQuery("SELECT count(*) FROM mysql.global_priv WHERE User='a'").Check(testkit.Rows("0"))
	root.MustQuery("SELECT count(*) FROM mysql.global_grants WHERE User='a'").Check(testkit.Rows("0"))
	p := recreateDroppedAccount(t, root)
	require.False(t, p.RequestVerification(nil, "a", "%", "test", "t", "", mysql.SuperPriv))
}

// After the row was deleted out-of-band, a REVOKE finds nothing to delete and
// leaves the orphan signature behind: single-key deletion is not a recovery
// operation. Recreating the grant must fail until the orphan is removed.
// Account-level cleanup is covered by TestPrivilegeIntegrityDropAccountOrphanSignatures.
func TestPrivilegeIntegrityRevokeLeavesOrphanSignature(t *testing.T) {
	_, root := setupPrivilegeIntegrity(t)
	root.MustExec("CREATE USER a@'%'")
	root.MustExec("GRANT BACKUP_ADMIN ON *.* TO a@'%'")
	root.MustExec("DELETE FROM mysql.global_grants")
	signatures := root.MustQuery(privilegeSignaturesSQL).Rows()
	root.MustExec("REVOKE BACKUP_ADMIN ON *.* FROM a@'%'")
	require.Equal(t, signatures, root.MustQuery(privilegeSignaturesSQL).Rows())
	require.ErrorContains(t, root.ExecToErr("GRANT BACKUP_ADMIN ON *.* TO a@'%'"), "record was deleted")
	root.MustExec("DELETE FROM mysql.tidb_privilege_integrity WHERE record_type='global_grants'")
	root.MustExec("GRANT BACKUP_ADMIN ON *.* TO a@'%'")
	var p privileges.MySQLPrivilege
	require.NoError(t, p.LoadAll(root.Session().GetRestrictedSQLExecutor()))
	require.True(t, p.RequestDynamicVerification(nil, "a", "%", "BACKUP_ADMIN", false))
}

func TestPrivilegeIntegrityDropAccountOrphanSignatures(t *testing.T) {
	_, root := setupPrivilegeIntegrity(t)
	seedDropAccountFixture(root)
	// Keep other accounts' orphan signatures, including the same username at
	// another host and a username differing only in case.
	root.MustExec("CREATE USER a@'localhost', A@'%'")
	root.MustExec("GRANT BACKUP_ADMIN ON *.* TO b@'%', a@'localhost', A@'%'")
	root.MustExec("DELETE FROM mysql.global_grants")
	baseline := root.MustQuery(privilegeSignaturesSQL).Rows()
	createDroppableAccount(root)
	// Simulate out-of-band deletions from every protected table. Both incoming
	// and outgoing role-edge signatures must be cleaned up with this account.
	root.MustExec("DELETE FROM mysql.user WHERE User='a' AND Host='%'")
	root.MustExec("DELETE FROM mysql.global_priv WHERE User='a' AND Host='%'")
	root.MustExec("DELETE FROM mysql.db WHERE User='a' AND Host='%'")
	root.MustExec("DELETE FROM mysql.global_grants WHERE User='a' AND Host='%'")
	root.MustExec("DELETE FROM mysql.role_edges WHERE (FROM_USER='a' AND FROM_HOST='%') OR (TO_USER='a' AND TO_HOST='%')")
	root.MustExec("DROP USER IF EXISTS 'a '@'%'")
	require.Equal(t, baseline, root.MustQuery(privilegeSignaturesSQL).Rows())
	p := recreateDroppedAccount(t, root)
	require.True(t, p.RequestDynamicVerification(nil, "a", "%", "BACKUP_ADMIN", false))
}

// DROP USER's orphan cleanup only removes signatures it can attribute to the
// account. A duplicate whose record_key cannot be decoded, and one with an
// unknown record_type, must survive, and neither corrupt metadata on the
// attributable orphan nor an unavailable keyring may block the cleanup.
func TestPrivilegeIntegrityDropUserUnattributableOrphans(t *testing.T) {
	_, root := setupPrivilegeIntegrity(t)
	before := root.MustQuery(privilegeSignaturesSQL).Rows()
	root.MustExec("CREATE USER a@'%'")
	root.MustExec("GRANT BACKUP_ADMIN ON *.* TO a@'%'")
	keyHex := root.MustQuery("SELECT HEX(record_key) FROM mysql.tidb_privilege_integrity WHERE record_type='global_grants'").Rows()[0][0]
	root.MustExec("DELETE FROM mysql.global_grants")
	root.MustExec("INSERT INTO mysql.tidb_privilege_integrity SELECT record_type, x'00', digest, key_version, created_at FROM mysql.tidb_privilege_integrity WHERE record_key=UNHEX(?)", keyHex)
	root.MustExec("INSERT INTO mysql.tidb_privilege_integrity SELECT 'unknown', record_key, digest, key_version, created_at FROM mysql.tidb_privilege_integrity WHERE record_key=UNHEX(?)", keyHex)
	// Corrupt the attributable orphan's metadata as well before dropping.
	root.MustExec("UPDATE mysql.tidb_privilege_integrity SET digest=x'00', key_version=0 WHERE record_type='global_grants' AND record_key=UNHEX(?)", keyHex)
	keyStore := &unavailableIntegrityKeyStore{}
	smcrypto.SetStore(keyStore)
	root.MustExec("DROP USER a@'%'")
	// All of a's own signatures are gone; only root's remain outside the
	// unattributable duplicates, which keep the digest they were copied with.
	require.Equal(t, before, root.MustQuery("SELECT record_type, HEX(record_key), HEX(digest), key_version FROM mysql.tidb_privilege_integrity WHERE record_type NOT IN ('global_grants','unknown') ORDER BY record_type, record_key").Rows())
	kept := root.MustQuery("SELECT record_type, HEX(record_key), HEX(digest), key_version FROM mysql.tidb_privilege_integrity WHERE record_type IN ('global_grants','unknown') ORDER BY record_type, record_key").Rows()
	require.Len(t, kept, 2)
	require.Equal(t, []any{"global_grants", "00"}, kept[0][:2])
	require.Equal(t, []any{"unknown", keyHex}, kept[1][:2])
	require.Equal(t, kept[0][2], kept[1][2], "both duplicates keep the copied digest")
}

// TestPrivilegeWriterDeleteRacesGrant covers deletions racing a concurrent
// GRANT of the same privilege: the deleter's first read found no row, then the
// grant commits both the row and a valid signature before deletion finishes.
// The writer API drives the deletion because the interleaving needs the hook;
// each variant names the SQL statement it stands in for:
//   - pessimistic RC key:      REVOKE BACKUP_ADMIN ... FROM a while a runs GRANT;
//     the revoke must leave the concurrently granted row and signature intact.
//   - pessimistic RC account:  DROP USER a while another admin runs GRANT; the
//     concurrently granted row and signature must survive the drop.
//   - optimistic RC key:       REVOKE inside an optimistic transaction while a
//     runs GRANT; the commit-time conflict rolls the revocation back.
func TestPrivilegeWriterDeleteRacesGrant(t *testing.T) {
	for _, tc := range []struct {
		name, isolation string
		mode            privileges.PrivilegeTxnMode
		accountRows     bool
	}{
		{"pessimistic RC key", "READ-COMMITTED", privileges.PrivilegeTxnPessimistic, false},
		{"pessimistic RC account", "READ-COMMITTED", privileges.PrivilegeTxnPessimistic, true},
		{"optimistic RC key", "READ-COMMITTED", privileges.PrivilegeTxnDefault, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, root := setupPrivilegeIntegrity(t)
			other := testkit.NewTestKit(t, store)
			root.MustExec("CREATE USER a@'%'")
			root.MustExec("SET tx_isolation=?", tc.isolation)
			root.MustExec("SET tidb_txn_mode='optimistic'")
			ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnPrivilege)
			injected := false
			var signatures [][]any
			writer := privileges.NewPrivilegeWriter(writerTestSession{Context: root.Session(), restricted: hookExecutor{
				RestrictedSQLExecutor: root.Session().GetRestrictedSQLExecutor(),
				after: func(sql string) {
					if injected || !strings.Contains(sql, "FROM mysql.`global_grants`") {
						return
					}
					injected = true
					// The initial read found no row. A concurrent writer now
					// commits both data and a valid signature before deletion returns.
					otherWriter := privileges.NewPrivilegeWriter(other.Session())
					require.NoError(t, otherWriter.Begin(ctx, privileges.PrivilegeTxnPessimistic))
					require.NoError(t, otherWriter.Insert(ctx, privileges.DynamicPrivilegeTable,
						[]string{"user", "host", "priv", "with_grant_option"}, "a", "%", "BACKUP_ADMIN", "N"))
					require.NoError(t, otherWriter.Commit(ctx))
					signatures = other.MustQuery(privilegeSignaturesSQL).Rows()
				},
			}})
			require.NoError(t, writer.Begin(ctx, tc.mode))
			if tc.accountRows {
				require.NoError(t, writer.DeleteAccountRows(ctx, privileges.DynamicPrivilegeTable, "user", "host", "a", "%"))
			} else {
				require.NoError(t, writer.Delete(ctx, privileges.DynamicPrivilegeKey("a", "%", "BACKUP_ADMIN")))
			}
			err := writer.Commit(ctx)
			if tc.mode == privileges.PrivilegeTxnDefault && !tc.accountRows {
				// An optimistic point read of an absent key conflicts with the
				// concurrent insertion at commit; the deletion must roll back.
				require.True(t, kv.IsTxnRetryableError(err) || session.ErrForUpdateCantRetry.Equal(err), "%v", err)
			} else {
				require.NoError(t, err)
			}
			require.True(t, injected)
			require.Equal(t, signatures, other.MustQuery(privilegeSignaturesSQL).Rows())
			var p privileges.MySQLPrivilege
			require.NoError(t, p.LoadAll(other.Session().GetRestrictedSQLExecutor()))
			require.True(t, p.RequestDynamicVerification(nil, "a", "%", "BACKUP_ADMIN", false))
		})
	}
}

// TestPrivilegeWriterCleanupRacesRecreation stands in for DROP USER whose
// orphan cleanup races another operator: the account's data rows are gone
// (leaving an orphan signature), and while cleanup reads the absent row,
// the other operator deletes the orphan metadata and re-creates the grant
// with a valid signature. Cleanup must lock the signature, notice the
// recreation, and keep the new signature instead of deleting it.
func TestPrivilegeWriterCleanupRacesRecreation(t *testing.T) {
	store, root := setupPrivilegeIntegrity(t)
	other := testkit.NewTestKit(t, store)
	root.MustExec("CREATE USER a@'%'")
	root.MustExec("GRANT BACKUP_ADMIN ON *.* TO a@'%'")
	root.MustExec("DELETE FROM mysql.global_grants")
	root.MustExec("SET tx_isolation='READ-COMMITTED'")
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnPrivilege)
	reads := 0
	var signatures [][]any
	writer := privileges.NewPrivilegeWriter(writerTestSession{Context: root.Session(), restricted: hookExecutor{
		RestrictedSQLExecutor: root.Session().GetRestrictedSQLExecutor(),
		after: func(sql string) {
			if !strings.Contains(sql, "FROM mysql.`global_grants`") {
				return
			}
			reads++
			if reads != 2 {
				return
			}
			// Account enumeration and the orphan's point read both found no
			// data. Before cleanup locks the signature, another operator removes
			// the orphan metadata and recreates the grant with a valid signature.
			other.MustExec("DELETE FROM mysql.tidb_privilege_integrity WHERE record_type='global_grants'")
			otherWriter := privileges.NewPrivilegeWriter(other.Session())
			require.NoError(t, otherWriter.Begin(ctx, privileges.PrivilegeTxnPessimistic))
			require.NoError(t, otherWriter.Insert(ctx, privileges.DynamicPrivilegeTable,
				[]string{"user", "host", "priv", "with_grant_option"}, "a", "%", "BACKUP_ADMIN", "N"))
			require.NoError(t, otherWriter.Commit(ctx))
			signatures = other.MustQuery(privilegeSignaturesSQL).Rows()
		},
	}})
	require.NoError(t, writer.Begin(ctx, privileges.PrivilegeTxnPessimistic))
	defer func() { _ = writer.Rollback(ctx) }()
	require.NoError(t, writer.DeleteAccountRows(ctx, privileges.DynamicPrivilegeTable, "user", "host", "a", "%"))
	require.NoError(t, writer.Commit(ctx))
	require.Equal(t, 3, reads, "recheck the privilege row after locking its signature")
	require.Equal(t, signatures, other.MustQuery(privilegeSignaturesSQL).Rows())
	var p privileges.MySQLPrivilege
	require.NoError(t, p.LoadAll(other.Session().GetRestrictedSQLExecutor()))
	require.True(t, p.RequestDynamicVerification(nil, "a", "%", "BACKUP_ADMIN", false))
}

// TestPrivilegeWriterDeleteLocksAbsentKey stands in for a pessimistic REVOKE
// of a not-yet-granted privilege: the revoker's read locks even the absent
// key, so a concurrent GRANT of that privilege blocks until the revocation
// transaction finishes, then persists its own row and signature.
func TestPrivilegeWriterDeleteLocksAbsentKey(t *testing.T) {
	store, root := setupPrivilegeIntegrity(t)
	other := testkit.NewTestKit(t, store)
	root.MustExec("CREATE USER a@'%'")
	root.MustExec("SET tx_isolation='REPEATABLE-READ'")
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnPrivilege)
	done := make(chan error, 1)
	injected := false
	writer := privileges.NewPrivilegeWriter(writerTestSession{Context: root.Session(), restricted: hookExecutor{
		RestrictedSQLExecutor: root.Session().GetRestrictedSQLExecutor(),
		after: func(sql string) {
			if injected || !strings.Contains(sql, "FROM mysql.`global_grants`") {
				return
			}
			injected = true
			go func() { done <- other.ExecToErr("GRANT BACKUP_ADMIN ON *.* TO a@'%'") }()
			// A pessimistic RR point read locks even an absent key. Creation
			// must wait until deletion finishes, then persist its own signature.
			select {
			case err := <-done:
				t.Fatalf("concurrent creation did not wait for the key lock: %v", err)
			case <-time.After(100 * time.Millisecond):
			}
		},
	}})
	require.NoError(t, writer.Begin(ctx, privileges.PrivilegeTxnPessimistic))
	defer func() { _ = writer.Rollback(ctx) }()
	require.NoError(t, writer.Delete(ctx, privileges.DynamicPrivilegeKey("a", "%", "BACKUP_ADMIN")))
	require.NoError(t, writer.Commit(ctx))
	require.True(t, injected)
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("concurrent creation did not finish after releasing the key lock")
	}
	var p privileges.MySQLPrivilege
	require.NoError(t, p.LoadAll(root.Session().GetRestrictedSQLExecutor()))
	require.True(t, p.RequestDynamicVerification(nil, "a", "%", "BACKUP_ADMIN", false))
}

// signatureDeleteFailureWriter returns a writer whose signature deletions
// fail with the injected error, like hookExecutor does for restricted reads.
func signatureDeleteFailureWriter(root *testkit.TestKit, deleteErr error) privileges.PrivilegeWriter {
	return privileges.NewPrivilegeWriter(writerTestSession{
		Context: root.Session(),
		executor: hookSQLExecutor{
			SQLExecutor: root.Session().GetSQLExecutor(),
			before: func(sql string) error {
				if strings.HasPrefix(sql, "DELETE FROM mysql.tidb_privilege_integrity") {
					return deleteErr
				}
				return nil
			},
		},
	})
}

// TestPrivilegeWriterCleanupRollback covers the transaction atomicity of all
// writer mutations, key deletion included: a failure while removing a
// signature must roll back the caller's earlier data and signature changes.
func TestPrivilegeWriterCleanupRollback(t *testing.T) {
	_, root := setupPrivilegeIntegrity(t)
	root.MustExec("CREATE USER a@'%'")
	root.MustExec("GRANT BACKUP_ADMIN ON *.* TO a@'%'")
	root.MustExec("DELETE FROM mysql.global_grants")
	signatures := root.MustQuery(privilegeSignaturesSQL).Rows()
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnPrivilege)
	deleteErr := errors.New("injected orphan signature delete failure")
	writer := signatureDeleteFailureWriter(root, deleteErr)
	require.NoError(t, writer.Begin(ctx, privileges.PrivilegeTxnPessimistic))
	require.NoError(t, writer.Update(ctx, privileges.UserPrivilegeKey("a", "%"), "Account_locked='Y'"))
	require.ErrorIs(t, writer.DeleteAccountRows(ctx, privileges.DynamicPrivilegeTable, "user", "host", "a", "%"), deleteErr)
	require.ErrorIs(t, writer.Commit(ctx), deleteErr)
	// A cleanup failure rolls back the caller's earlier data and signature changes.
	root.MustQuery("SELECT Account_locked FROM mysql.user WHERE User='a'").Check(testkit.Rows("N"))
	require.Equal(t, signatures, root.MustQuery(privilegeSignaturesSQL).Rows())
}

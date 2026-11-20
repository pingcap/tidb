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

package session

import (
	"context"
	"testing"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/util/pkdb_smcrypto"
	"github.com/pingcap/tidb/pkg/util/pkdb_smcrypto/keytest"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	"github.com/stretchr/testify/require"
)

type unavailableStartupKeyring struct {
	keytest.Store
	reads int
}

func (s *unavailableStartupKeyring) Key(context.Context, uint32) (*smcrypto.Record, error) {
	s.reads++
	return nil, smcrypto.ErrNoStore
}

// With the backend enabled and the keyring unavailable, startup completes
// after exactly one signing attempt, writes no signatures, and unsigned
// privileges must not authorize.
func TestBootstrapPrivilegeIntegrityInitialization(t *testing.T) {
	original := *config.GetGlobalConfig()
	defer config.StoreGlobalConfig(&original)
	defer smcrypto.SetStore(nil)
	config.UpdateGlobal(func(c *config.Config) {
		c.Security.SMCrypto.Backend = config.SMCryptoBackendSoftware
		c.Security.SMCrypto.AutoCreate = true
	})
	store, err := mockstore.NewMockStore()
	require.NoError(t, err)
	defer func() { require.NoError(t, store.Close()) }()
	var startupDomain *domain.Domain
	var se *session
	keyring := &unavailableStartupKeyring{}
	dom, err := bootstrapSessionImpl(context.Background(), store, func(store kv.Storage, cnt int) ([]*session, error) {
		sessions, err := createSessions(store, cnt)
		if err == nil {
			se = sessions[0]
			startupDomain = domain.GetDomain(se)
			// Simulate unavailable signing infrastructure after domain setup,
			// before startup initializes the baselines and privilege cache.
			smcrypto.SetStore(keyring)
		}
		return sessions, err
	})
	require.NotNil(t, startupDomain)
	defer startupDomain.Close()
	require.NoError(t, err)
	require.Same(t, startupDomain, dom)
	require.NotNil(t, dom.PrivilegeHandle())
	require.False(t, dom.PrivilegeHandle().Get().RequestVerification(
		nil, "root", "%", "test", "t", "", mysql.SelectPriv))
	require.Equal(t, 1, keyring.reads, "startup must attempt baseline signing before loading unsigned rows")
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnPrivilege)
	rows, _, err := se.ExecRestrictedSQL(ctx, []sqlexec.OptionFuncAlias{sqlexec.ExecOptionUseCurSession},
		"SELECT count(*) FROM mysql.tidb_privilege_integrity")
	require.NoError(t, err)
	require.Zero(t, rows[0].GetInt64(0))
}

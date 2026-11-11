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

package domain_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/util/pkdb_smcrypto"
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/tests/v3/integration"
)

func TestSMKeyringManagedHMAC(t *testing.T) {
	integration.BeforeTestExternal(t)
	cluster := integration.NewClusterV3(t, &integration.ClusterConfig{Size: 1})
	defer cluster.Terminate(t)
	store, err := mockstore.NewMockStore()
	require.NoError(t, err)
	defer func() { require.NoError(t, store.Close()) }()

	original := config.GetGlobalConfig().Security.SMCrypto
	config.GetGlobalConfig().Security.SMCrypto.Backend = config.SMCryptoBackendSoftware
	config.GetGlobalConfig().Security.SMCrypto.AutoCreate = true
	defer func() {
		config.GetGlobalConfig().Security.SMCrypto = original
	}()

	session.SetSchemaLease(50 * time.Millisecond)
	dom, err := session.BootstrapSession(store)
	require.NoError(t, err)
	defer dom.Close()
	// Mockstore supplies no etcd client; use the real backend for identifier IO.
	cli, err := clientv3.New(clientv3.Config{Endpoints: cluster.RandClient().Endpoints()})
	require.NoError(t, err)
	domain.SetSMKeyringEtcdClientForTest(dom, cli)

	ctx := context.Background()
	tag1, version1, err := smcrypto.HMACSM3Managed(ctx, []byte("keyring test"))
	require.NoError(t, err)
	require.Equal(t, uint32(1), version1)

	tag2, version2, err := smcrypto.HMACSM3Managed(ctx, []byte("keyring test"))
	require.NoError(t, err)
	require.Equal(t, tag1, tag2)
	require.Equal(t, version1, version2)

	tk := testkit.NewTestKit(t, store)
	tk.MustQuery("select version from mysql.tidb_keyring").Check(
		testkit.Rows("1"))

	// Concurrent duplicate inserts must preserve the authoritative wrapped row.
	keyring := domain.SMKeyringStoreForTest(dom)
	expected, err := keyring.Key(ctx, version1)
	require.NoError(t, err)
	require.NotNil(t, expected)
	errs := make(chan error, 8)
	records := make(chan *smcrypto.Record, 8)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			record, err := keyring.PutKeyIfAbsent(ctx, &smcrypto.Record{Version: version1, KEKVersion: 1})
			errs <- err
			records <- record
		})
	}
	wg.Wait()
	close(errs)
	close(records)
	for err := range errs {
		require.NoError(t, err)
	}
	for record := range records {
		require.Equal(t, expected, record)
	}
	tk.MustQuery("select count(*) from mysql.tidb_keyring").Check(
		testkit.Rows("1"))
}

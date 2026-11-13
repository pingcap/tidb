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
	"os"
	"path/filepath"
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

func TestSMCryptoSelfCheck(t *testing.T) {
	integration.BeforeTestExternal(t)
	cluster := integration.NewClusterV3(t, &integration.ClusterConfig{Size: 1})
	defer cluster.Terminate(t)
	store, err := mockstore.NewMockStore()
	require.NoError(t, err)
	defer func() { require.NoError(t, store.Close()) }()

	session.SetSchemaLease(50 * time.Millisecond)
	// The software backend must be selected before bootstrap so that domain
	// init installs the keyring store, mirroring production startup order.
	original := config.GetGlobalConfig().Security.SMCrypto
	config.GetGlobalConfig().Security.SMCrypto.Backend = config.SMCryptoBackendSoftware
	config.GetGlobalConfig().Security.SMCrypto.AutoCreate = true
	defer func() {
		config.GetGlobalConfig().Security.SMCrypto = original
	}()
	dom, err := session.BootstrapSession(store)
	require.NoError(t, err)
	defer dom.Close()
	// Mockstore supplies no etcd client; use the real backend for identifier IO.
	cli, err := clientv3.New(clientv3.Config{Endpoints: cluster.RandClient().Endpoints()})
	require.NoError(t, err)
	domain.SetSMKeyringEtcdClientForTest(dom, cli)

	image := filepath.Join(t.TempDir(), "tidb-server")
	require.NoError(t, os.WriteFile(image, []byte("image v9.1.0"), 0o600))
	ctx := context.Background()

	// First run records the baseline.
	require.NoError(t, dom.SMCryptoSelfCheck(ctx, "v9.1.0", image))
	// Second run of the same image passes.
	require.NoError(t, dom.SMCryptoSelfCheck(ctx, "v9.1.0", image))

	tk := testkit.NewTestKit(t, store)
	tk.MustQuery("select count(*) from mysql.tidb_code_integrity").Check(testkit.Rows("1"))
	tk.MustQuery("select version, key_version, file_size from mysql.tidb_code_integrity").
		Check(testkit.Rows("v9.1.0 1 12"))

	// A rebuilt image with the same build version must be rejected.
	require.NoError(t, os.WriteFile(image, []byte("image v9.1.0 rebuilt"), 0o600))
	err = dom.SMCryptoSelfCheck(ctx, "v9.1.0", image)
	require.ErrorIs(t, err, smcrypto.ErrSelfIntegrityMismatch)

	// A different build version records its own baseline (rolling upgrade).
	upgraded := filepath.Join(t.TempDir(), "tidb-server-new")
	require.NoError(t, os.WriteFile(upgraded, []byte("image v9.1.1"), 0o600))
	require.NoError(t, dom.SMCryptoSelfCheck(ctx, "v9.1.1", upgraded))
	tk.MustQuery("select count(*) from mysql.tidb_code_integrity").Check(testkit.Rows("2"))
}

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

package server

import (
	"fmt"
	"os"
	"testing"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/util/pkdb_smcrypto"
	"github.com/pingcap/tidb/pkg/util/pkdb_smcrypto/keytest"
	"github.com/pingcap/tidb/pkg/util/printer"
	"github.com/stretchr/testify/require"
)

func TestRunSMCryptoSelfCheckSkipped(t *testing.T) {
	srv := &Server{}
	// Disabled backend: no check, no domain needed.
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(cfg *config.Config) {
		cfg.Security.SMCrypto.Backend = ""
	})
	require.NoError(t, srv.runSMCryptoSelfCheck(nil))
}

func TestRunSMCryptoSelfCheckUsesReleaseVersion(t *testing.T) {
	defer config.RestoreFunc()()
	defer smcrypto.SetStore(nil)
	config.UpdateGlobal(func(cfg *config.Config) {
		cfg.Security.SMCrypto.Backend = config.SMCryptoBackendSoftware
	})
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	srv := &Server{}
	smcrypto.SetStore(&keytest.Store{})
	dom := domain.GetDomain(tk.Session())

	// The first run records the running image under the release version
	// shown by tidb_version(), and the second run of the image passes.
	require.NoError(t, srv.runSMCryptoSelfCheck(dom))
	require.NoError(t, srv.runSMCryptoSelfCheck(dom))

	path, err := smcrypto.RunningImagePath()
	require.NoError(t, err)
	info, err := os.Stat(path)
	require.NoError(t, err)
	tk.MustQuery("select version, file_size from mysql.tidb_code_integrity").
		Check(testkit.Rows(fmt.Sprintf("%s %d", printer.GetTiDBReleaseVersion(), info.Size())))
}

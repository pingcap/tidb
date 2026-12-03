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
	"testing"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

func TestDutySeparationFatalLog(t *testing.T) {
	original := *config.GetGlobalConfig()
	t.Cleanup(func() { config.StoreGlobalConfig(&original) })
	config.UpdateGlobal(func(c *config.Config) { c.Security.SMCrypto.Backend = "" })

	const sql = "create role IF NOT EXISTS system_admin"
	msg, fields := dutySeparationFatalLog(sql)
	require.Contains(t, msg, "TiDB exits during startup because creating or granting a duty separation admin role failed")
	require.Contains(t, msg, "Fix the cause and restart TiDB; startup resumes with the admin roles that are still missing")
	require.NotContains(t, msg, "SM crypto")
	require.Equal(t, []zap.Field{
		zap.String("config", "security.tidb-enable-duty-separation-mode"),
		zap.String("sql", sql),
	}, fields)

	for _, backend := range []string{config.SMCryptoBackendSoftware, config.SMCryptoBackendFisecCryptoCard} {
		config.UpdateGlobal(func(c *config.Config) { c.Security.SMCrypto.Backend = backend })
		msg, fields = dutySeparationFatalLog(sql)
		require.Contains(t, msg, "SM crypto is enabled", backend)
		require.Contains(t, msg, "check that the key is available on this node", backend)
		require.Equal(t, zap.String("sm-crypto-backend", backend), fields[2])
		if backend == config.SMCryptoBackendFisecCryptoCard {
			require.Len(t, fields, 4)
			require.Equal(t, zap.Uint32("hmac-sm3-key-index", config.DefaultSMCryptoHMACSM3KeyIndex), fields[3])
		} else {
			require.Len(t, fields, 3)
		}
	}
}

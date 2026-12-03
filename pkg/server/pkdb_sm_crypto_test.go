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
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/util/pkdb_smcrypto"
	"github.com/pingcap/tidb/pkg/util/pkdb_smcrypto/keytest"
	"github.com/stretchr/testify/require"
)

func TestSMCryptoCheckDisabledWithoutLibraries(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(cfg *config.Config) {
		cfg.Security.SMCrypto.Backend = ""
		cfg.Security.SMCrypto.FisecCryptoCard.SDFLibraryPath = "/missing/libsgd.so"
		cfg.Security.SMCrypto.FisecCryptoCard.CPCLibraryPath = "/missing/libfmpcie7api.so"
	})
	w := httptest.NewRecorder()
	handleSMCryptoCheck(w, httptest.NewRequest(http.MethodGet, "/sm-crypto/check", nil))
	require.Equal(t, http.StatusOK, w.Code)
	require.JSONEq(t, `{"enabled":false,"status":"disabled"}`, w.Body.String())
}

func TestSMCryptoCheckEnabledWithoutLibraries(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(cfg *config.Config) {
		cfg.Security.SMCrypto.Backend = config.SMCryptoBackendFisecCryptoCard
		cfg.Security.SMCrypto.FisecCryptoCard.SDFLibraryPath = "/missing/libsgd.so"
		cfg.Security.SMCrypto.FisecCryptoCard.CPCLibraryPath = "/missing/libfmpcie7api.so"
	})
	w := httptest.NewRecorder()
	handleSMCryptoCheck(w, httptest.NewRequest(http.MethodGet, "/sm-crypto/check", nil))
	require.Equal(t, http.StatusServiceUnavailable, w.Code)
	require.Contains(t, w.Body.String(), `"status":"error"`)
	// Repeated attempts also return an error without terminating the process.
	w = httptest.NewRecorder()
	handleSMCryptoCheck(w, httptest.NewRequest(http.MethodGet, "/sm-crypto/check", nil))
	require.Equal(t, http.StatusServiceUnavailable, w.Code)
}

func TestSMCryptoCheckSoftware(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(cfg *config.Config) {
		cfg.Security.SMCrypto.Backend = config.SMCryptoBackendSoftware
	})
	w := httptest.NewRecorder()
	handleSMCryptoCheck(w, httptest.NewRequest(http.MethodGet, "/sm-crypto/check", nil))
	require.Equal(t, http.StatusOK, w.Code)
	require.JSONEq(t, `{"enabled":true,"backend":"software","status":"ok"}`, w.Body.String())
}

func TestSMCryptoKeyringInitPrivilegeIntegrity(t *testing.T) {
	defer config.RestoreFunc()()
	defer smcrypto.SetStore(nil)
	config.UpdateGlobal(func(cfg *config.Config) {
		cfg.Security.SMCrypto.Backend = config.SMCryptoBackendSoftware
		cfg.Security.SMCrypto.AutoCreate = false
	})
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	srv := &Server{dom: domain.GetDomain(tk.Session())}
	smcrypto.SetStore(&keytest.Store{})
	authorized := func() bool {
		return srv.dom.PrivilegeHandle().Get().RequestVerification(nil, "root", "%", "test", "t", "", mysql.SelectPriv)
	}
	tk.MustQuery("select count(*) from mysql.tidb_privilege_integrity").Check(testkit.Rows("0"))
	require.False(t, authorized(), "startup without a key must deny unsigned privileges")
	// The response lists every record whose baseline the call created.
	initialize := func(signed ...string) {
		if signed == nil {
			signed = []string{}
		}
		w := httptest.NewRecorder()
		srv.handleSMCryptoKeyringInit(w, httptest.NewRequest(http.MethodPost, "/api/v1/admin/sm-crypto/keyring/init", nil))
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		expected, err := json.Marshal(signed)
		require.NoError(t, err)
		require.JSONEq(t, `{"result":"ok","version":1,"privilege-baselines":`+string(expected)+`}`, w.Body.String())
	}
	initialize("mysql.user{host=%, user=root}")
	require.True(t, authorized(), "explicit initialization must refresh the privilege cache")
	tk.MustExec("create user signed@'%'")
	signatures := tk.MustQuery("select hex(digest) from mysql.tidb_privilege_integrity order by record_type,record_key").Rows()
	require.NotEmpty(t, signatures)
	// Repeating key initialization must not replace existing signatures, even
	// when their rows were modified outside the protected writer.
	tk.MustExec("update mysql.user set Super_priv='N' where User='root'")
	initialize()
	require.False(t, authorized())
	require.Equal(t, signatures, tk.MustQuery("select hex(digest) from mysql.tidb_privilege_integrity order by record_type,record_key").Rows())
	// Deleted baselines are created again and reported, so a review of the
	// output reveals rows that appeared without the protected writer.
	tk.MustExec("delete from mysql.tidb_privilege_integrity where record_type='global_priv'")
	initialize("mysql.global_priv{host=%, user=signed}")
	tk.MustQuery("select count(*) from mysql.tidb_privilege_integrity").Check(testkit.Rows("3"))
}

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
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/pingcap/tidb/pkg/config"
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

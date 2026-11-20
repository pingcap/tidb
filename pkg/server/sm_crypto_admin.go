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
	"context"
	"encoding/json"
	"net/http"
	"time"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/privilege/privileges"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/util/pkdb_smcrypto"
)

const smCryptoKeyringInitTimeout = 10 * time.Second

// handleSMCryptoKeyringInit creates the cluster managed SM crypto key when it
// does not exist yet. It is the explicit initialization path for deployments
// that disable security.sm-crypto.auto-create.
func (s *Server) handleSMCryptoKeyringInit(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if backend := config.GetGlobalConfig().Security.SMCrypto.Backend; backend != config.SMCryptoBackendSoftware {
		http.Error(w, "SM crypto keyring requires the software backend", http.StatusServiceUnavailable)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), smCryptoKeyringInitTimeout)
	defer cancel()
	version, err := smcrypto.InitializeKeyring(ctx)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if err := s.initializePrivilegeIntegrity(ctx); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"result":  "ok",
		"version": version,
	})
}

// handleSMCryptoHardwareKeyInit creates the hardware HMAC-SM3 key at the
// configured device key index when it does not exist yet. It is the explicit
// initialization path for deployments that disable auto creation.
func (s *Server) handleSMCryptoHardwareKeyInit(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if backend := config.GetGlobalConfig().Security.SMCrypto.Backend; backend != config.SMCryptoBackendFisecCryptoCard {
		http.Error(w, "SM crypto hardware key requires the crypto card backend", http.StatusServiceUnavailable)
		return
	}
	keyIndex, err := smcrypto.InitializeHardwareKey()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), smCryptoKeyringInitTimeout)
	defer cancel()
	if err := s.initializePrivilegeIntegrity(ctx); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"result":    "ok",
		"key-index": keyIndex,
	})
}

// Explicit key provisioning also finishes baselines that could not be created
// at startup. Ordinary privilege reloads remain read-only, including when the
// key service recovers, so they cannot silently bless unsigned rows.
func (s *Server) initializePrivilegeIntegrity(ctx context.Context) error {
	pool := s.dom.SysSessionPool()
	se, err := pool.Get()
	if err != nil {
		return err
	}
	defer pool.Put(se)
	if err := privileges.InitializePrivilegeIntegrity(ctx, se.(sessionctx.Context).GetRestrictedSQLExecutor()); err != nil {
		return err
	}
	return s.dom.NotifyUpdatePrivilege()
}

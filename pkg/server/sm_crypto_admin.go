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
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/pkdb_smcrypto"
	"go.uber.org/zap"
)

const (
	smCryptoKeyringInitTimeout = 10 * time.Second
	// smCryptoPrivilegeBaselineTimeout bounds the explicit baseline creation,
	// which signs every unsigned privilege row in one transaction at a few
	// milliseconds per row.
	smCryptoPrivilegeBaselineTimeout = 10 * time.Minute
)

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
	signed, err := s.initializePrivilegeIntegrity(r.Context())
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeSMCryptoInitResult(w, map[string]any{"version": version}, signed)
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
	signed, err := s.initializePrivilegeIntegrity(r.Context())
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeSMCryptoInitResult(w, map[string]any{"key-index": keyIndex}, signed)
}

func writeSMCryptoInitResult(w http.ResponseWriter, fields map[string]any, signed []string) {
	fields["result"] = "ok"
	fields["privilege-baselines"] = signed
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(fields)
}

// Explicit key provisioning is the only path that creates baselines for rows
// the protected writers did not sign: node startup and ordinary privilege
// reloads stay read-only, even when the key service recovers, so a restart or
// a reload can never silently bless unsigned rows. Because creating a baseline
// trusts the current row contents, every signed record is logged and returned
// for review. The returned names are empty when every row already has a baseline.
func (s *Server) initializePrivilegeIntegrity(ctx context.Context) ([]string, error) {
	ctx, cancel := context.WithTimeout(ctx, smCryptoPrivilegeBaselineTimeout)
	defer cancel()
	pool := s.dom.SysSessionPool()
	se, err := pool.Get()
	if err != nil {
		return nil, err
	}
	defer pool.Put(se)
	signed, err := privileges.InitializePrivilegeIntegrity(ctx, se.(sessionctx.Context).GetRestrictedSQLExecutor())
	if err != nil {
		logutil.BgLogger().Warn("explicit privilege integrity initialization failed", zap.Error(err))
		return nil, err
	}
	names := make([]string, len(signed))
	for i, key := range signed {
		names[i] = key.String()
	}
	// Log before reloading, so the audit entry exists even if the reload fails.
	if len(names) == 0 {
		logutil.BgLogger().Info("explicit privilege integrity initialization found no unsigned records")
	} else {
		logutil.BgLogger().Warn("explicit privilege integrity initialization created baselines; review the signed records",
			zap.Int("count", len(names)), zap.Strings("records", names))
	}
	if err := s.dom.NotifyUpdatePrivilege(); err != nil {
		return nil, err
	}
	return names, nil
}

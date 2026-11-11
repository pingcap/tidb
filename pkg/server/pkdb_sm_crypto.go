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

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/parser/terror"
	encryptionselfcheck "github.com/pingcap/tidb/pkg/util/encryption-self-check"
)

func handleSMCryptoCheck(w http.ResponseWriter, _ *http.Request) {
	result := struct {
		Enabled bool   `json:"enabled"`
		Backend string `json:"backend,omitempty"`
		Status  string `json:"status"`
		Random  string `json:"random,omitempty"`
		Error   string `json:"error,omitempty"`
	}{
		Enabled: encryptionselfcheck.SMCryptoEnabled(),
		Backend: encryptionselfcheck.SMCryptoBackend(),
		Status:  "disabled",
	}
	statusCode := http.StatusOK
	switch result.Backend {
	case config.SMCryptoBackendSoftware:
		if err := encryptionselfcheck.LoadSMCrypto(); err != nil {
			result.Status = "error"
			result.Error = err.Error()
			statusCode = http.StatusServiceUnavailable
		} else {
			result.Status = "ok"
		}
	case config.SMCryptoBackendFisecCryptoCard:
		random, err := encryptionselfcheck.ProbeSMCrypto()
		if err != nil {
			result.Status = "error"
			result.Error = err.Error()
			statusCode = http.StatusServiceUnavailable
		} else {
			result.Status = "ok"
			result.Random = random
		}
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(statusCode)
	terror.Log(json.NewEncoder(w).Encode(result))
}

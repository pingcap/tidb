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
	"errors"
	"time"

	"github.com/pingcap/tidb/pkg/domain"
	encryptionselfcheck "github.com/pingcap/tidb/pkg/util/encryption-self-check"
	"github.com/pingcap/tidb/pkg/util/pkdb_smcrypto"
	"github.com/pingcap/tidb/pkg/util/printer"
)

// smCryptoSelfCheckTimeout bounds the whole startup self check, including
// hashing the executable and the baseline table IO.
const smCryptoSelfCheckTimeout = 120 * time.Second

// runSMCryptoSelfCheck verifies the running tidb-server image against its
// first-run baseline when an SM crypto backend is enabled. A mismatch or
// infrastructure failure refuses startup; the check cannot be turned off
// independently of the backend selection.
//
// The baseline is keyed by the release version of the build, the "Release
// Version" line of tidb_version(). Every build of a new version records its
// own baseline, so an upgrade is not compared with the previous version's
// image, while a replaced image claiming a version that already ran is.
func (s *Server) runSMCryptoSelfCheck(dom *domain.Domain) error {
	if !encryptionselfcheck.SMCryptoEnabled() {
		return nil
	}
	if dom == nil {
		return errors.New("sm crypto self check requires an initialized domain")
	}
	path, err := smcrypto.RunningImagePath()
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(dom.Context(), smCryptoSelfCheckTimeout)
	defer cancel()
	return dom.SMCryptoSelfCheck(ctx, printer.GetTiDBReleaseVersion(), path)
}

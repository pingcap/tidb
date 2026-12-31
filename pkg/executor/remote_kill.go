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

package executor

import (
	"context"
	"encoding/json"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/util/globalconn"
)

const (
	remoteKillRequestVersion = 1
	remoteKillTimeout        = 15 * time.Second
)

type remoteKillRequest struct {
	Version       uint8
	KeyspaceID    *uint32
	Authorization remoteKillAuthorization
}

type remoteKillAuthorization struct {
	ConnID             uint64
	Query              bool
	IssuerAuthUsername string `json:"Username"`
	IssuerAuthHostname string `json:"Hostname"`
	// Both checks use the issuer's active roles. The restricted privilege
	// must also be explicitly granted, regardless of the issuer's SEM setting.
	ConnectionAdmin           bool
	RestrictedConnectionAdmin bool
}

// This RPC relies on the deployment restricting access to callers trusted to
// assert SQL session privileges. The target still checks authorization locally.
func handleRemoteKillRequest(ctx context.Context, sctx sessionctx.Context, data []byte) error {
	if !config.GetGlobalConfig().EnableGlobalKill {
		return errors.New("remote KILL is disabled")
	}
	var request remoteKillRequest
	if err := json.Unmarshal(data, &request); err != nil {
		return errors.New("invalid remote KILL authorization")
	}
	if request.Version != remoteKillRequestVersion {
		return errors.New("unsupported remote KILL authorization version")
	}
	sm := sctx.GetSessionManager()
	keyspaceID, ok := remoteKillKeyspaceID(sctx)
	if sm == nil || !ok || request.KeyspaceID == nil || *request.KeyspaceID != keyspaceID {
		return errors.New("invalid remote KILL authorization")
	}
	serverID := sm.ServerID()
	if serverID == 0 {
		return errors.New("remote KILL target TiDB is unavailable")
	}
	authorization := request.Authorization
	connID, truncated, err := globalconn.ParseConnID(authorization.ConnID)
	if err != nil || truncated || connID.ServerID != serverID || (authorization.IssuerAuthUsername == "" && authorization.IssuerAuthHostname == "") {
		return errors.New("invalid remote KILL authorization")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return executeRemoteKill(ctx, sctx, authorization)
}

func remoteKillKeyspaceID(sctx sessionctx.Context) (uint32, bool) {
	if store := sctx.GetStore(); store != nil {
		if codec := store.GetCodec(); codec != nil {
			return uint32(codec.GetKeyspaceID()), true
		}
	}
	return 0, false
}

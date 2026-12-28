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
	cryptorand "crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/util/globalconn"
	clientv3 "go.etcd.io/etcd/client/v3"
)

const (
	remoteKillTTL       = 15 // Seconds, matching the lease grant unit.
	remoteKillTokenSize = 16
)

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

// The status port can submit a token. Only the cluster's keyspace-scoped
// control plane can supply the corresponding authorization. Store its digest
// so clients with read-only access to the control plane cannot submit it.
func remoteKillKey(serverID uint64, token []byte) string {
	return fmt.Sprintf("/tidb/server/remote-kill/%d/%x", serverID, sha256.Sum256(token))
}

func publishRemoteKill(ctx context.Context, sctx sessionctx.Context, serverID uint64, authorization remoteKillAuthorization) ([]byte, error) {
	client := remoteKillClient(sctx)
	if client == nil {
		return nil, errors.New("remote KILL requires the cluster control plane")
	}
	token := make([]byte, remoteKillTokenSize)
	if _, err := cryptorand.Read(token); err != nil {
		return nil, err
	}
	data, err := json.Marshal(authorization)
	if err != nil {
		return nil, err
	}
	lease, err := client.Grant(ctx, remoteKillTTL)
	if err != nil {
		return nil, err
	}
	_, err = client.Put(ctx, remoteKillKey(serverID, token), string(data), clientv3.WithLease(lease.ID))
	return token, err
}

func consumeRemoteKill(ctx context.Context, sctx sessionctx.Context, token []byte) error {
	if !config.GetGlobalConfig().EnableGlobalKill {
		return errors.New("remote KILL is disabled")
	}
	sm := sctx.GetSessionManager()
	client := remoteKillClient(sctx)
	if len(token) != remoteKillTokenSize || client == nil || sm == nil {
		return errors.New("invalid remote KILL authorization")
	}
	serverID := sm.ServerID()
	if serverID == 0 {
		return errors.New("remote KILL target TiDB is unavailable")
	}
	ctx, cancel := context.WithTimeout(ctx, remoteKillTTL*time.Second)
	defer cancel()
	key := remoteKillKey(serverID, token)
	// Unknown tokens should not cause a control-plane write.
	pending, err := client.Get(ctx, key, clientv3.WithCountOnly())
	if err != nil {
		return err
	}
	if pending.Count == 0 {
		return errors.New("invalid remote KILL authorization")
	}
	// Reading the previous value and deleting it in one operation gives each
	// authorization at most one execution, even if the RPC is retried.
	response, err := client.Delete(ctx, key, clientv3.WithPrevKV())
	if err != nil {
		return err
	}
	var authorization remoteKillAuthorization
	if len(response.PrevKvs) != 1 || json.Unmarshal(response.PrevKvs[0].Value, &authorization) != nil {
		return errors.New("invalid remote KILL authorization")
	}
	connID, truncated, err := globalconn.ParseConnID(authorization.ConnID)
	if err != nil || truncated || connID.ServerID != serverID || (authorization.IssuerAuthUsername == "" && authorization.IssuerAuthHostname == "") {
		return errors.New("invalid remote KILL authorization")
	}
	return executeRemoteKill(ctx, sctx, authorization)
}

func remoteKillClient(sctx sessionctx.Context) *clientv3.Client {
	if dom := domain.GetDomain(sctx); dom != nil {
		return dom.GetEtcdClient()
	}
	return nil
}

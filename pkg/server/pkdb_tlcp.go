// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package server

import (
	"gitee.com/Trisia/gotlcp/tlcp"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"go.uber.org/zap"
)

func tlcpCipherNames(cfg *tlcp.Config) []string {
	names := make([]string, 0, len(cfg.CipherSuites))
	for _, suite := range cfg.CipherSuites {
		names = append(names, util.TLCPCipher2String(suite))
	}
	return names
}

func (cc *clientConn) logTLCPConnection(state tlcp.ConnectionState) {
	fields := []zap.Field{
		zap.Uint64("conn", cc.connectionID), zap.Uint16("version", state.Version),
		zap.String("cipher", util.TLCPCipher2String(state.CipherSuite)),
		zap.Bool("resumed", state.DidResume),
	}
	if len(state.VerifiedChains) > 0 && len(state.VerifiedChains[0]) > 0 {
		leaf := state.VerifiedChains[0][0]
		fields = append(fields, zap.String("verified subject", util.X509NameOnline(leaf.Subject)),
			zap.String("verified issuer", util.X509NameOnline(leaf.Issuer)))
	}
	logutil.BgLogger().Debug("TLCP handshake completed", fields...)
}

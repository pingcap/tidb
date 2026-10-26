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

package config

import (
	"testing"

	"gitee.com/Trisia/gotlcp/tlcp"
	"github.com/stretchr/testify/require"
)

func TestTLCPPolicy(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*Security)
		want   string
	}{
		{"strict", func(*Security) {}, ""},
		{"unknown-mode", func(s *Security) { s.TLCPClientAuth = "request" }, "tlcp-client-auth"},
		{"missing-ca", func(s *Security) { s.TLCPCA = "" }, "requires security.tlcp-ca"},
		{"partial-key-pairs", func(s *Security) { s.TLCPEncKey = "" }, "certificate/key pairs"},
		{"unknown-suite", func(s *Security) { s.TLCPCipherSuites = []string{"AES128-GCM-SHA256"} }, "tlcp-cipher-suites"},
		{"duplicate-suite", func(s *Security) { s.TLCPCipherSuites = []string{"ECC_SM4_GCM_SM3", "ECC_SM4_GCM_SM3"} }, "duplicate"},
		{"policy-without-certificates", func(s *Security) { *s = Security{TLCPClientAuth: "require-and-verify", TLCPCA: "ca"} }, "certificate/key pairs"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := NewConfig()
			cfg.Security.TLCPCA = "ca"
			cfg.Security.TLCPSigCert, cfg.Security.TLCPSigKey = "sign.pem", "sign.key"
			cfg.Security.TLCPEncCert, cfg.Security.TLCPEncKey = "enc.pem", "enc.key"
			cfg.Security.TLCPClientAuth = "require-and-verify"
			tc.change(&cfg.Security)
			err := cfg.Valid()
			if tc.want != "" {
				require.ErrorContains(t, err, tc.want)
			} else {
				require.NoError(t, err)
				mode, suites, err := cfg.Security.TLCPPolicy()
				require.NoError(t, err)
				require.Equal(t, tlcp.RequireAndVerifyClientCert, mode)
				require.Len(t, suites, 4)
			}
		})
	}
	mode, _, err := (&Security{}).TLCPPolicy()
	require.NoError(t, err)
	require.Equal(t, tlcp.NoClientCert, mode)
}

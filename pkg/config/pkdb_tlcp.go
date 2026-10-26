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
	"fmt"

	"gitee.com/Trisia/gotlcp/tlcp"
)

// TLCPPolicy validates the server's client authentication and SM4 suite allowlist.
// An empty policy preserves one-way authentication; TLCP itself is fixed at 1.1.
func (s *Security) TLCPPolicy() (tlcp.ClientAuthType, []uint16, error) {
	var clientAuth tlcp.ClientAuthType
	switch s.TLCPClientAuth {
	case "", "none":
		clientAuth = tlcp.NoClientCert
	case "verify-if-given":
		clientAuth = tlcp.VerifyClientCertIfGiven
	case "require-and-verify":
		clientAuth = tlcp.RequireAndVerifyClientCert
	default:
		return 0, nil, fmt.Errorf("invalid security.tlcp-client-auth %q: expected none, verify-if-given or require-and-verify", s.TLCPClientAuth)
	}
	paths := []string{s.TLCPSigCert, s.TLCPSigKey, s.TLCPEncCert, s.TLCPEncKey}
	configured := 0
	for _, path := range paths {
		if path != "" {
			configured++
		}
	}
	if configured != 0 && configured != len(paths) {
		return 0, nil, fmt.Errorf("security.tlcp requires both signature and encryption certificate/key pairs")
	}
	if configured == 0 && (clientAuth != tlcp.NoClientCert || s.TLCPCA != "" || len(s.TLCPCipherSuites) > 0) {
		return 0, nil, fmt.Errorf("security.tlcp policy requires signature and encryption certificate/key pairs")
	}
	if clientAuth != tlcp.NoClientCert && s.TLCPCA == "" {
		return 0, nil, fmt.Errorf("security.tlcp-client-auth %q requires security.tlcp-ca", s.TLCPClientAuth)
	}
	names := s.TLCPCipherSuites
	if len(names) == 0 {
		names = []string{"ECC_SM4_GCM_SM3", "ECC_SM4_CBC_SM3", "ECDHE_SM4_GCM_SM3", "ECDHE_SM4_CBC_SM3"}
	}
	var suites []uint16
	seen := make(map[string]bool)
	for _, name := range names {
		var id uint16
		switch name {
		case "ECC_SM4_GCM_SM3":
			id = tlcp.ECC_SM4_GCM_SM3
		case "ECC_SM4_CBC_SM3":
			id = tlcp.ECC_SM4_CBC_SM3
		case "ECDHE_SM4_GCM_SM3":
			id = tlcp.ECDHE_SM4_GCM_SM3
		case "ECDHE_SM4_CBC_SM3":
			id = tlcp.ECDHE_SM4_CBC_SM3
		default:
			return 0, nil, fmt.Errorf("invalid security.tlcp-cipher-suites entry %q", name)
		}
		if seen[name] {
			return 0, nil, fmt.Errorf("duplicate security.tlcp-cipher-suites entry %q", name)
		}
		seen[name] = true
		suites = append(suites, id)
	}
	return clientAuth, suites, nil
}

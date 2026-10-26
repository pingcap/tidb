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

package util

import (
	"fmt"
	"os"
	"time"

	"gitee.com/Trisia/gotlcp/tlcp"
	"github.com/emmansun/gmsm/smx509"
	"github.com/pingcap/tidb/pkg/config"
)

// LoadTLCPConfig loads the server certificates and the explicit client policy.
// An invalid or incomplete policy fails startup rather than disabling TLCP.
func LoadTLCPConfig(security config.Security) (*tlcp.Config, error) {
	clientAuth, suites, err := security.TLCPPolicy()
	if err != nil {
		return nil, err
	}
	if security.TLCPSigCert == "" {
		return nil, nil
	}
	sig, err := tlcp.LoadX509KeyPair(security.TLCPSigCert, security.TLCPSigKey)
	if err != nil {
		return nil, fmt.Errorf("load TLCP signature certificate/key: %w", err)
	}
	enc, err := tlcp.LoadX509KeyPair(security.TLCPEncCert, security.TLCPEncKey)
	if err != nil {
		return nil, fmt.Errorf("load TLCP encryption certificate/key: %w", err)
	}
	pool := smx509.NewCertPool()
	if security.TLCPCA != "" {
		pem, err := os.ReadFile(security.TLCPCA)
		if err != nil {
			return nil, fmt.Errorf("read TLCP client CA bundle: %w", err)
		}
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("TLCP client CA bundle contains no certificates")
		}
	}
	cfg := &tlcp.Config{
		Certificates: []tlcp.Certificate{sig, enc},
		ClientAuth:   clientAuth, ClientCAs: pool, CipherSuites: suites,
		MinVersion: tlcp.VersionTLCP, MaxVersion: tlcp.VersionTLCP,
		// gotlcp does not restore VerifiedChains when resuming server sessions.
		// Keep resumption disabled so each connection verifies the current policy.
		SessionCache: nil,
	}
	if clientAuth != tlcp.NoClientCert {
		cfg.VerifyConnection = func(state tlcp.ConnectionState) error {
			return verifyTLCPClient(state, cfg)
		}
	}
	return cfg, nil
}

func verifyTLCPClient(state tlcp.ConnectionState, cfg *tlcp.Config) error {
	if len(state.PeerCertificates) == 0 {
		if cfg.ClientAuth == tlcp.RequireAndVerifyClientCert {
			return fmt.Errorf("TLCP requires a verified client certificate")
		}
		return nil
	}
	if len(state.VerifiedChains) == 0 || state.DidResume {
		return fmt.Errorf("TLCP client identity has no freshly verified chain")
	}
	count := 1
	if state.CipherSuite == tlcp.ECDHE_SM4_GCM_SM3 || state.CipherSuite == tlcp.ECDHE_SM4_CBC_SM3 {
		count = 2
	}
	if len(state.PeerCertificates) < count {
		return fmt.Errorf("TLCP ECDHE requires signing and encryption client certificates")
	}
	intermediates := smx509.NewCertPool()
	for _, cert := range state.PeerCertificates[count:] {
		intermediates.AddCert(cert)
	}
	now := time.Now()
	if cfg.Time != nil {
		now = cfg.Time()
	}
	for i, cert := range state.PeerCertificates[:count] {
		usage := smx509.KeyUsageDigitalSignature
		if i == 1 {
			usage = smx509.KeyUsageKeyAgreement
		}
		if cert.KeyUsage&usage == 0 {
			return fmt.Errorf("TLCP client certificate %d has incompatible key usage", i)
		}
		// The provider accepts clientAuth OR serverAuth. Restrict both leaf roles
		// to clientAuth, including EKU constraints imposed by intermediate CAs.
		if _, err := cert.Verify(smx509.VerifyOptions{
			Roots: cfg.ClientCAs, Intermediates: intermediates, CurrentTime: now,
			KeyUsages: []smx509.ExtKeyUsage{smx509.ExtKeyUsageClientAuth},
		}); err != nil {
			return fmt.Errorf("verify TLCP client certificate %d for clientAuth: %w", i, err)
		}
	}
	return nil
}

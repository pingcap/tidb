// Copyright 2026 PingCAP, Inc.

package server

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/json"

	"github.com/pingcap/errors"
)

const dispatcherTLSAttr = "tidbx_tls"

// readDispatcherTLSState restores the TLS state of the public connection. Rust
// terminates TLS and verifies client certificates; the internal UDS is plaintext.
// Only the protected fused socket may supply this state, before normal SQL auth.
func (cc *clientConn) readDispatcherTLSState() error {
	encoded, present := cc.attrs[dispatcherTLSAttr]
	delete(cc.attrs, dispatcherTLSAttr)
	if !present || !cc.isProtectedSQLDispatcherSocket() || cc.tlsConn != nil {
		return nil
	}
	var state struct {
		Version        uint16     `json:"version"`
		CipherSuite    uint16     `json:"cipher_suite"`
		VerifiedChains [][][]byte `json:"verified_chains"`
	}
	if err := json.Unmarshal([]byte(encoded), &state); err != nil {
		return errors.New("invalid Dispatcher TLS state")
	}
	if state.Version < tls.VersionTLS10 || state.Version > tls.VersionTLS13 || state.CipherSuite == 0 {
		return errors.New("invalid Dispatcher TLS version or cipher")
	}
	chains := make([][]*x509.Certificate, 0, len(state.VerifiedChains))
	for _, chain := range state.VerifiedChains {
		if len(chain) == 0 {
			return errors.New("empty Dispatcher TLS certificate chain")
		}
		certificates := make([]*x509.Certificate, 0, len(chain))
		for _, der := range chain {
			cert, err := x509.ParseCertificate(der)
			if err != nil {
				return errors.New("invalid Dispatcher TLS certificate")
			}
			certificates = append(certificates, cert)
		}
		chains = append(chains, certificates)
	}
	cc.dispatcherTLSState = &tls.ConnectionState{
		Version: state.Version, CipherSuite: state.CipherSuite,
		HandshakeComplete: true, VerifiedChains: chains,
	}
	return nil
}

// tlsConnectionState keeps authentication, status, reset and change-user on the
// same public TLS state. Direct Go TLS keeps its original source of truth.
func (cc *clientConn) tlsConnectionState() *tls.ConnectionState {
	if cc.tlsConn != nil {
		state := cc.tlsConn.ConnectionState()
		return &state
	}
	return cc.dispatcherTLSState
}

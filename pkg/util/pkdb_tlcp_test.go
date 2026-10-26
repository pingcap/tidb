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

package util_test

import (
	"crypto/rand"
	"crypto/tls"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"gitee.com/Trisia/gotlcp/tlcp"
	"github.com/emmansun/gmsm/sm2"
	"github.com/emmansun/gmsm/smx509"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/stretchr/testify/require"
)

type tlcpTestCA struct {
	cert *smx509.Certificate
	key  *sm2.PrivateKey
}

func newTLCPTestCA(t *testing.T, name string) tlcpTestCA {
	t.Helper()
	key, err := sm2.GenerateKey(rand.Reader)
	require.NoError(t, err)
	template := &smx509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: name},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true,
		KeyUsage: smx509.KeyUsageCertSign | smx509.KeyUsageCRLSign,
	}
	der, err := smx509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)
	cert, err := smx509.ParseCertificate(der)
	require.NoError(t, err)
	return tlcpTestCA{cert, key}
}

func (ca tlcpTestCA) leaf(t *testing.T, signing, client bool, change func(*smx509.Certificate)) tlcp.Certificate {
	t.Helper()
	key, err := sm2.GenerateKey(rand.Reader)
	require.NoError(t, err)
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 100))
	require.NoError(t, err)
	template := &smx509.Certificate{
		SerialNumber: serial, Subject: pkix.Name{CommonName: "localhost"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		BasicConstraintsValid: true, DNSNames: []string{"localhost"},
		KeyUsage:    smx509.KeyUsageDigitalSignature,
		ExtKeyUsage: []smx509.ExtKeyUsage{smx509.ExtKeyUsageServerAuth},
	}
	if !signing {
		template.KeyUsage = smx509.KeyUsageKeyEncipherment | smx509.KeyUsageDataEncipherment | smx509.KeyUsageKeyAgreement
	}
	if client {
		template.ExtKeyUsage = []smx509.ExtKeyUsage{smx509.ExtKeyUsageClientAuth}
	}
	if change != nil {
		change(template)
	}
	der, err := smx509.CreateCertificate(rand.Reader, template, ca.cert, &key.PublicKey, ca.key)
	require.NoError(t, err)
	return tlcp.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

func writeTLCPCertificate(t *testing.T, dir, name string, cert tlcp.Certificate) (string, string) {
	t.Helper()
	certPath, keyPath := filepath.Join(dir, name+".pem"), filepath.Join(dir, name+".key")
	key, err := smx509.MarshalPKCS8PrivateKey(cert.PrivateKey)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Certificate[0]}), 0600))
	require.NoError(t, os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key}), 0600))
	return certPath, keyPath
}

// Both endpoints complete a real handshake and exchange authenticated application
// data. Checking only the verification callback would miss key possession errors.
func tlcpTestHandshake(t *testing.T, server, client *tlcp.Config) (*tlcp.ConnectionState, error) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()
	type result struct {
		state tlcp.ConnectionState
		err   error
	}
	done := make(chan result, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			done <- result{err: err}
			return
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
		secure := tlcp.Server(conn, server)
		err = secure.Handshake()
		if err == nil {
			_, err = secure.Write([]byte{42})
		}
		done <- result{secure.ConnectionState(), err}
	}()
	raw, err := net.Dial("tcp", listener.Addr().String())
	require.NoError(t, err)
	defer raw.Close()
	require.NoError(t, raw.SetDeadline(time.Now().Add(3*time.Second)))
	secure := tlcp.Client(raw, client)
	clientErr := secure.Handshake()
	if clientErr == nil {
		var data [1]byte
		_, clientErr = secure.Read(data[:])
		if clientErr == nil {
			require.Equal(t, byte(42), data[0])
		}
	}
	res := <-done
	if res.err != nil {
		return &res.state, res.err
	}
	return &res.state, clientErr
}

func TestTLCPClientCertificatePolicy(t *testing.T) {
	ca := newTLCPTestCA(t, "server-ca")
	clientCA := newTLCPTestCA(t, "client-ca")
	untrusted := newTLCPTestCA(t, "untrusted")
	dir := t.TempDir()
	sigPath, sigKey := writeTLCPCertificate(t, dir, "server-sign", ca.leaf(t, true, false, nil))
	encPath, encKey := writeTLCPCertificate(t, dir, "server-enc", ca.leaf(t, false, false, nil))
	caPath := filepath.Join(dir, "ca.pem")
	bundle := append(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ca.cert.Raw}),
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: clientCA.cert.Raw})...)
	require.NoError(t, os.WriteFile(caPath, bundle, 0600))
	security := config.Security{
		TLCPCA: caPath, TLCPSigCert: sigPath, TLCPSigKey: sigKey,
		TLCPEncCert: encPath, TLCPEncKey: encKey, TLCPClientAuth: "require-and-verify",
	}
	roots := smx509.NewCertPool()
	roots.AddCert(ca.cert)
	goodSign, goodEnc := clientCA.leaf(t, true, true, nil), clientCA.leaf(t, false, true, nil)
	for _, tc := range []struct {
		name      string
		sign, enc tlcp.Certificate
		want      bool
	}{
		{"valid", goodSign, goodEnc, true},
		{"missing", tlcp.Certificate{}, tlcp.Certificate{}, false},
		{"untrusted-sign", untrusted.leaf(t, true, true, nil), goodEnc, false},
		{"expired-sign", clientCA.leaf(t, true, true, func(c *smx509.Certificate) { c.NotAfter = time.Now().Add(-time.Minute) }), goodEnc, false},
		{"future-sign", clientCA.leaf(t, true, true, func(c *smx509.Certificate) { c.NotBefore = time.Now().Add(time.Minute) }), goodEnc, false},
		{"server-only-sign", clientCA.leaf(t, true, false, nil), goodEnc, false},
		{"wrong-sign-key-usage", clientCA.leaf(t, true, true, func(c *smx509.Certificate) { c.KeyUsage = smx509.KeyUsageKeyEncipherment }), goodEnc, false},
		{"mismatched-sign-key", tlcp.Certificate{Certificate: goodSign.Certificate, PrivateKey: goodEnc.PrivateKey}, goodEnc, false},
	} {
		for _, suite := range []uint16{tlcp.ECC_SM4_CBC_SM3, tlcp.ECC_SM4_GCM_SM3, tlcp.ECDHE_SM4_CBC_SM3, tlcp.ECDHE_SM4_GCM_SM3} {
			t.Run(tc.name+"/"+util.TLCPCipher2String(suite), func(t *testing.T) {
				cfg, err := util.LoadTLCPConfig(security)
				require.NoError(t, err)
				require.Nil(t, cfg.SessionCache)
				cfg.CipherSuites = []uint16{suite}
				client := &tlcp.Config{RootCAs: roots, ServerName: "localhost", CipherSuites: []uint16{suite}}
				if len(tc.sign.Certificate) > 0 {
					client.Certificates = []tlcp.Certificate{tc.sign, tc.enc}
				}
				state, err := tlcpTestHandshake(t, cfg, client)
				if tc.want {
					require.NoError(t, err)
					require.True(t, state.HandshakeComplete)
					require.Equal(t, tlcp.VersionTLCP, int(state.Version))
					require.Equal(t, suite, state.CipherSuite)
					require.NotEmpty(t, state.VerifiedChains)
				} else {
					require.Error(t, err)
				}
			})
		}
	}
	for _, tc := range []struct {
		name string
		enc  tlcp.Certificate
	}{
		{"untrusted-enc", untrusted.leaf(t, false, true, nil)},
		{"expired-enc", clientCA.leaf(t, false, true, func(c *smx509.Certificate) { c.NotAfter = time.Now().Add(-time.Minute) })},
		{"server-only-enc", clientCA.leaf(t, false, false, nil)},
		{"wrong-enc-key-usage", clientCA.leaf(t, false, true, func(c *smx509.Certificate) { c.KeyUsage = smx509.KeyUsageDigitalSignature })},
		{"mismatched-enc-key", tlcp.Certificate{Certificate: goodEnc.Certificate, PrivateKey: goodSign.PrivateKey}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := util.LoadTLCPConfig(security)
			require.NoError(t, err)
			client := &tlcp.Config{RootCAs: roots, ServerName: "localhost",
				Certificates: []tlcp.Certificate{goodSign, tc.enc}, CipherSuites: []uint16{tlcp.ECDHE_SM4_GCM_SM3}}
			_, err = tlcpTestHandshake(t, cfg, client)
			require.Error(t, err)
		})
	}
	t.Run("no-suite-intersection", func(t *testing.T) {
		limited := security
		limited.TLCPCipherSuites = []string{"ECC_SM4_GCM_SM3"}
		cfg, err := util.LoadTLCPConfig(limited)
		require.NoError(t, err)
		_, err = tlcpTestHandshake(t, cfg, &tlcp.Config{RootCAs: roots, ServerName: "localhost",
			Certificates: []tlcp.Certificate{goodSign}, CipherSuites: []uint16{tlcp.ECC_SM4_CBC_SM3}})
		require.ErrorContains(t, err, "no cipher suite")
	})
	t.Run("reject-TLS-without-fallback", func(t *testing.T) {
		cfg, err := util.LoadTLCPConfig(security)
		require.NoError(t, err)
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		defer listener.Close()
		done := make(chan error, 1)
		go func() {
			conn, err := listener.Accept()
			if err == nil {
				defer conn.Close()
				_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
				err = tlcp.Server(conn, cfg).Handshake()
			}
			done <- err
		}()
		conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 3 * time.Second}, "tcp", listener.Addr().String(),
			&tls.Config{ServerName: "localhost", MinVersion: tls.VersionTLS12})
		if conn != nil {
			conn.Close()
		}
		require.Error(t, err)
		require.Error(t, <-done)
	})
	t.Run("verify-if-given", func(t *testing.T) {
		optional := security
		optional.TLCPClientAuth = "verify-if-given"
		cfg, err := util.LoadTLCPConfig(optional)
		require.NoError(t, err)
		client := &tlcp.Config{RootCAs: roots, ServerName: "localhost", CipherSuites: []uint16{tlcp.ECC_SM4_GCM_SM3}}
		state, err := tlcpTestHandshake(t, cfg, client)
		require.NoError(t, err)
		require.Empty(t, state.VerifiedChains)
		badCert := untrusted.leaf(t, true, true, nil)
		client.GetClientCertificate = func(*tlcp.CertificateRequestInfo) (*tlcp.Certificate, error) {
			return &badCert, nil
		}
		_, err = tlcpTestHandshake(t, cfg, client)
		require.Error(t, err)
	})
	t.Run("server-key-mismatch", func(t *testing.T) {
		invalid := security
		invalid.TLCPSigKey = encKey
		_, err := util.LoadTLCPConfig(invalid)
		require.Error(t, err)
		invalid = security
		invalid.TLCPEncKey = sigKey
		_, err = util.LoadTLCPConfig(invalid)
		require.Error(t, err)
	})
	t.Run("session-offer-reverifies-certificates", func(t *testing.T) {
		cfg, err := util.LoadTLCPConfig(security)
		require.NoError(t, err)
		client := &tlcp.Config{RootCAs: roots, ServerName: "localhost",
			Certificates: []tlcp.Certificate{goodSign}, CipherSuites: []uint16{tlcp.ECC_SM4_GCM_SM3},
			SessionCache: tlcp.NewLRUSessionCache(1)}
		for range 2 {
			state, err := tlcpTestHandshake(t, cfg, client)
			require.NoError(t, err)
			require.False(t, state.DidResume)
			require.NotEmpty(t, state.VerifiedChains)
		}
		cfg.Time = func() time.Time { return time.Now().Add(2 * time.Hour) }
		_, err = tlcpTestHandshake(t, cfg, client)
		require.Error(t, err)
	})
	t.Run("invalid-ca", func(t *testing.T) {
		invalid := security
		invalid.TLCPCA = filepath.Join(dir, "empty-ca.pem")
		require.NoError(t, os.WriteFile(invalid.TLCPCA, []byte("invalid"), 0600))
		_, err := util.LoadTLCPConfig(invalid)
		require.ErrorContains(t, err, "no certificates")
	})
}

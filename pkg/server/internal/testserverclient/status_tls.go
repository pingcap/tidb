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

package testserverclient

import (
	crand "crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/stretchr/testify/require"
)

// StatusTLSArtifacts contains certificates for a test status listener.
type StatusTLSArtifacts struct {
	caCert     string
	serverCert string
	serverKey  string
	clientCert string
	clientKey  string
}

// NewStatusTLSArtifacts creates a test CA and certificates for both peers.
func NewStatusTLSArtifacts(t *testing.T) StatusTLSArtifacts {
	t.Helper()
	dir := t.TempDir()
	caKeyPath := filepath.Join(dir, "ca-key.pem")
	caCertPath := filepath.Join(dir, "ca-cert.pem")
	serverKeyPath := filepath.Join(dir, "server-key.pem")
	serverCertPath := filepath.Join(dir, "server-cert.pem")
	clientKeyPath := filepath.Join(dir, "client-key.pem")
	clientCertPath := filepath.Join(dir, "client-cert.pem")

	caCert, caKey := generateTestCert(t, 1, "tidb-ca", nil, nil, caKeyPath, caCertPath)
	generateTestCert(t, 2, "localhost", caCert, caKey, serverKeyPath, serverCertPath, func(c *x509.Certificate) {
		c.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
		c.DNSNames = []string{"localhost"}
	})
	generateTestCert(t, 3, "tidb-client", caCert, caKey, clientKeyPath, clientCertPath, func(c *x509.Certificate) {
		c.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
	})

	return StatusTLSArtifacts{
		caCert:     caCertPath,
		serverCert: serverCertPath,
		serverKey:  serverKeyPath,
		clientCert: clientCertPath,
		clientKey:  clientKeyPath,
	}
}

func generateTestCert(
	t *testing.T,
	serial int64,
	commonName string,
	parentCert *x509.Certificate,
	parentKey *rsa.PrivateKey,
	keyPath string,
	certPath string,
	opts ...func(*x509.Certificate),
) (*x509.Certificate, *rsa.PrivateKey) {
	privateKey, err := rsa.GenerateKey(crand.Reader, 1024)
	require.NoError(t, err)

	now := time.Now().UTC()
	template := x509.Certificate{
		SerialNumber:          big.NewInt(serial),
		Subject:               pkix.Name{CommonName: commonName},
		DNSNames:              []string{commonName},
		NotBefore:             now.Add(-10 * time.Minute),
		NotAfter:              now.Add(2 * time.Hour),
		KeyUsage:              x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
	}
	for _, opt := range opts {
		opt(&template)
	}

	if parentCert == nil || parentKey == nil {
		template.IsCA = true
		template.KeyUsage |= x509.KeyUsageCertSign
		parentCert = &template
		parentKey = privateKey
	}

	derBytes, err := x509.CreateCertificate(crand.Reader, &template, parentCert, &privateKey.PublicKey, parentKey)
	require.NoError(t, err)

	cert, err := x509.ParseCertificate(derBytes)
	require.NoError(t, err)

	certOut, err := os.Create(certPath)
	require.NoError(t, err)
	err = pem.Encode(certOut, &pem.Block{Type: "CERTIFICATE", Bytes: derBytes})
	require.NoError(t, err)
	require.NoError(t, certOut.Close())

	keyOut, err := os.OpenFile(keyPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0600)
	require.NoError(t, err)
	err = pem.Encode(keyOut, &pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(privateKey)})
	require.NoError(t, err)
	require.NoError(t, keyOut.Close())

	return cert, privateKey
}

// ConfigureMTLS configures the status listener to require the test client certificate.
func (a StatusTLSArtifacts) ConfigureMTLS(cfg *config.Config) {
	cfg.Security.ClusterSSLCA = a.caCert
	cfg.Security.ClusterSSLCert = a.serverCert
	cfg.Security.ClusterSSLKey = a.serverKey
	cfg.Security.ClusterVerifyCN = []string{"tidb-client"}
}

// HTTPClient trusts the test CA and optionally presents the test client certificate.
func (a StatusTLSArtifacts) HTTPClient(t *testing.T, withClientCertificate bool) *http.Client {
	t.Helper()
	caBytes, err := os.ReadFile(a.caCert)
	require.NoError(t, err)
	caPool := x509.NewCertPool()
	require.True(t, caPool.AppendCertsFromPEM(caBytes))

	tlsConfig := &tls.Config{RootCAs: caPool}
	if withClientCertificate {
		cert, err := tls.LoadX509KeyPair(a.clientCert, a.clientKey)
		require.NoError(t, err)
		tlsConfig.Certificates = []tls.Certificate{cert}
	}
	client := &http.Client{
		Timeout:   5 * time.Second,
		Transport: &http.Transport{TLSClientConfig: tlsConfig},
	}
	t.Cleanup(client.CloseIdleConnections)
	return client
}

// EnableStatusMTLS configures the listener and this client's status requests.
func (cli *TestServerClient) EnableStatusMTLS(t *testing.T, cfg *config.Config) {
	t.Helper()
	artifacts := NewStatusTLSArtifacts(t)
	artifacts.ConfigureMTLS(cfg)
	cli.StatusScheme = "https"
	cli.statusClient = artifacts.HTTPClient(t, true)
}

// Copyright 2023 PingCAP, Inc.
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

package globalkilltest

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/log"
	"github.com/pingcap/tidb/pkg/server"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

const (
	timeoutCheckPDStatus   = 10 * time.Second
	timeoutCheckTiKVStatus = 30 * time.Second
	timeoutCheckTiDBStatus = 60 * time.Second // First start up of TiDB would take a long time.

	retryInterval = 500 * time.Millisecond
)

func withRetry[T any](fn func() (T, error), timeout time.Duration) (resp T, err error) {
	startTime := time.Now()
	retry := 0
	for time.Since(startTime) < timeout {
		retry += 1
		resp, err = fn()
		if err == nil {
			break
		}
		log.Debug("withRetry", zap.Error(err), zap.Int("retry", retry))
		time.Sleep(retryInterval)
	}
	return resp, errors.Trace(err)
}

func clusterTestCertificates(t *testing.T, dir string) (caPath, certPath, keyPath string, tlsConfig *tls.Config) {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	now := time.Now()
	ca := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "globalkilltest CA"},
		NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, ca, ca, &caKey.PublicKey, caKey)
	require.NoError(t, err)
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{
		SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "globalkilltest"},
		NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour),
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)},
		KeyUsage:    x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, ca, &key.PublicKey, caKey)
	require.NoError(t, err)
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	caPath = filepath.Join(dir, "cluster-ca.pem")
	certPath, keyPath = filepath.Join(dir, "cluster-cert.pem"), filepath.Join(dir, "cluster-key.pem")
	require.NoError(t, os.WriteFile(caPath, caPEM, 0600))
	require.NoError(t, os.WriteFile(certPath, certPEM, 0600))
	require.NoError(t, os.WriteFile(keyPath, keyPEM, 0600))
	certificate, err := tls.X509KeyPair(certPEM, keyPEM)
	require.NoError(t, err)
	roots := x509.NewCertPool()
	require.True(t, roots.AppendCertsFromPEM(caPEM))
	return caPath, certPath, keyPath, &tls.Config{RootCAs: roots, Certificates: []tls.Certificate{certificate}, MinVersion: tls.VersionTLS12}
}

func clusterHTTPClient(tlsConfig *tls.Config) *http.Client {
	return &http.Client{Transport: &http.Transport{TLSClientConfig: tlsConfig}, Timeout: time.Second}
}

func clusterURL(host string, tlsConfig *tls.Config) string {
	if tlsConfig == nil {
		return "http://" + host
	}
	return "https://" + host
}

func checkPDHealth(host string, tlsConfig *tls.Config) error {
	url := clusterURL(host, tlsConfig) + "/health"
	client := clusterHTTPClient(tlsConfig)
	defer client.CloseIdleConnections()

	request := func() (any, error) {
		resp, err := client.Get(url)
		if err != nil {
			return nil, errors.Trace(err)
		}

		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("PD health status code %d", resp.StatusCode)
		}
		defer resp.Body.Close()
		var health struct {
			Health string `json:"health"`
		}
		dec := json.NewDecoder(resp.Body)
		err = dec.Decode(&health)
		if err != nil {
			return nil, errors.Trace(err)
		}

		log.Info("PD health", zap.Any("health", health))
		if health.Health != "true" {
			return nil, fmt.Errorf("PD not healthy %v", health.Health)
		}
		return nil, nil
	}

	_, err := withRetry(request, timeoutCheckPDStatus)
	return errors.Trace(err)
}

func checkTiKVStatus(tlsConfig *tls.Config) error {
	url := clusterURL("127.0.0.1:20180", tlsConfig) + "/status"
	client := clusterHTTPClient(tlsConfig)
	defer client.CloseIdleConnections()

	request := func() (any, error) {
		resp, err := client.Get(url)
		if err != nil {
			return nil, errors.Trace(err)
		}

		log.Info("TiKV status", zap.Int("status", resp.StatusCode))
		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("TiKV status code %d", resp.StatusCode)
		}
		resp.Body.Close()
		return nil, nil
	}

	_, err := withRetry(request, timeoutCheckTiKVStatus)
	return errors.Trace(err)
}

func checkTiDBStatus(statusPort int, tlsConfig *tls.Config) error {
	url := clusterURL(fmt.Sprintf("127.0.0.1:%d", statusPort), tlsConfig) + "/status"
	client := clusterHTTPClient(tlsConfig)
	defer client.CloseIdleConnections()

	request := func() (any, error) {
		resp, err := client.Get(url)
		if err != nil {
			return nil, errors.Trace(err)
		}

		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("TiDB status code %d", resp.StatusCode)
		}
		defer resp.Body.Close()
		var status server.Status
		dec := json.NewDecoder(resp.Body)
		err = dec.Decode(&status)
		if err != nil {
			return nil, errors.Trace(err)
		}

		log.Info("TiDB status", zap.Any("status", status))
		return nil, nil
	}

	_, err := withRetry(request, timeoutCheckTiDBStatus)
	return errors.Trace(err)
}

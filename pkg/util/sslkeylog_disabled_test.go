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

//go:build !sslkeylog

package util

import (
	"crypto/x509"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// Regular builds must never write TLS secrets to disk, even when SSLKEYLOGFILE
// is set.
func TestSSLKeyLogFileIgnoredInDefaultBuild(t *testing.T) {
	dir := t.TempDir()
	keyLogPath := filepath.Join(dir, "keylog.txt")
	t.Setenv("SSLKEYLOGFILE", keyLogPath)

	certPath := filepath.Join(dir, "cert.pem")
	keyPath := filepath.Join(dir, "key.pem")
	require.NoError(t, CreateCertificates(certPath, keyPath, 2048, x509.RSA, x509.UnknownSignatureAlgorithm))

	tlsConfig, _, err := LoadTLSCertificates("", keyPath, certPath, false, 2048)
	require.NoError(t, err)
	require.NotNil(t, tlsConfig)
	require.Nil(t, tlsConfig.KeyLogWriter)
	require.NoFileExists(t, keyLogPath)
}

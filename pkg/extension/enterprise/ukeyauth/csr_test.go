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

package ukeyauth

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"testing"

	"github.com/pingcap/tidb/pkg/util/pkdb_smsoft/gmx509"
	"github.com/stretchr/testify/require"
)

func TestCreateCSRAndSignCSR(t *testing.T) {
	caKeyPath, caCertPath := newTestCA(t)
	priv, err := gmx509.GenerateSM2KeyPair()
	require.NoError(t, err)

	csrDER, err := CreateCSR(priv.SignMessage, priv.PubXY(), DeviceCertSubject("K1426230902B1477", 3))
	require.NoError(t, err)
	// Parsing the request checks its self-signature: the request is signed
	// with the key it asks to certify, which is the proof of possession a
	// CA checks before issuing.
	csr, err := gmx509.ParseCertificateRequest(csrDER)
	require.NoError(t, err)
	require.Equal(t, "K1426230902B1477", csr.Subject.CommonName)
	require.Equal(t, "key slot 3", csr.Subject.OrganizationalUnit)

	certDER, err := SignCSR(csrDER, caKeyPath, caCertPath)
	require.NoError(t, err)
	cert, err := gmx509.ParseCertificate(certDER)
	require.NoError(t, err)
	// The local CA keeps the CSR subject, so locally issued and externally
	// issued certificates describe the slot the same way.
	require.Equal(t, csr.Subject, cert.Subject)
	require.Equal(t, "K1426230902B1477", cert.Subject.CommonName)
	require.Equal(t, "key slot 3", cert.Subject.OrganizationalUnit)
}

func TestSignCSRRejectsTamperedRequest(t *testing.T) {
	caKeyPath, caCertPath := newTestCA(t)
	priv, err := gmx509.GenerateSM2KeyPair()
	require.NoError(t, err)
	csrDER, err := CreateCSR(priv.SignMessage, priv.PubXY(), DeviceCertSubject("K1426230902B1477", 0))
	require.NoError(t, err)
	// Corrupt the signature value (the trailing bytes of the DER structure).
	csrDER[len(csrDER)-1] ^= 0xff
	_, err = SignCSR(csrDER, caKeyPath, caCertPath)
	require.ErrorContains(t, err, "self-signature is invalid")
}

func TestSignCSRRejectsNonSM2Request(t *testing.T) {
	caKeyPath, caCertPath := newTestCA(t)
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	csrDER, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{}, priv)
	require.NoError(t, err)
	_, err = SignCSR(csrDER, caKeyPath, caCertPath)
	require.ErrorContains(t, err, "SM2 public key")
}

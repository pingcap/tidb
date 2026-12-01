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
	"encoding/asn1"
	"encoding/base64"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/util/pkdb_smsoft/gmx509"
	"github.com/stretchr/testify/require"
)

// newTestCA writes an SM2 root CA with arbitrary file names, the way
// tidb-ukey enroll consumes it via -ca-cert/-ca-key. The CA is created
// through the gmx509 layer, so the active backend (pure-Go or GmSSL) is the
// one under test.
func newTestCA(t *testing.T) (keyPath, certPath string) {
	t.Helper()
	dir := t.TempDir()
	key, err := gmx509.GenerateSM2KeyPair()
	require.NoError(t, err)
	serial, err := randomSerial()
	require.NoError(t, err)
	now := time.Now()
	template := gmx509.CertTemplate{
		SerialNumber: serial,
		Subject:      gmx509.Subject{CommonName: "TiDB UKey Test Root CA"},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(10 * 365 * 24 * time.Hour),
		IsCA:         true,
		KeyUsage:     gmx509.KeyUsageCertSign | gmx509.KeyUsageDigitalSignature,
	}
	der, err := gmx509.SignCertificate(template, key.PubXY(), key, template.Subject)
	require.NoError(t, err)
	keyDER, err := key.PKCS8DER()
	require.NoError(t, err)
	keyPath = filepath.Join(dir, "tls-ca.key")
	certPath = filepath.Join(dir, "tls-ca.pem")
	require.NoError(t, os.WriteFile(keyPath,
		pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}), 0o600))
	require.NoError(t, os.WriteFile(certPath,
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o644))
	return keyPath, certPath
}

func TestInitRootCA(t *testing.T) {
	dir := t.TempDir()
	keyPath := filepath.Join(dir, "ca.key")
	certPath := filepath.Join(dir, "ca.crt")

	require.NoError(t, InitRootCA(keyPath, certPath))
	// Existing files must not be clobbered.
	require.ErrorContains(t, InitRootCA(keyPath, certPath), "already exists")
	require.ErrorContains(t, InitRootCA(filepath.Join(dir, "k2"), certPath), "already exists")

	// The generated CA must round-trip through loadRootCA and issue device
	// certificates that verify against it, the way enroll consumes it.
	key, cert, err := loadRootCA(keyPath, certPath)
	require.NoError(t, err)
	require.Equal(t, "TiDB UKey SM2 CA", cert.Subject.CommonName)
	csrDER, err := CreateCSR(key.SignMessage, key.PubXY(), DeviceCertSubject("K1426230902B1477", 1))
	require.NoError(t, err)
	deviceDER, err := SignCSR(csrDER, keyPath, certPath)
	require.NoError(t, err)
	// The issued certificate must parse and verify against the CA that
	// issued it through the active backend.
	deviceCert, err := gmx509.ParseCertificate(deviceDER)
	require.NoError(t, err)
	certPEM, err := os.ReadFile(certPath)
	require.NoError(t, err)
	certBlock, _ := pem.Decode(certPEM)
	require.NotNil(t, certBlock)
	require.NoError(t, gmx509.VerifyChain(deviceCert, [][]byte{certBlock.Bytes}, time.Now()))
}

// If the certificate cannot be written, the half-created key must be rolled
// back so the next run is not blocked by a leftover key file. A path with a
// NUL byte fails every write regardless of permissions.
func TestInitRootCARollsBackOnCertFailure(t *testing.T) {
	dir := t.TempDir()
	keyPath := filepath.Join(dir, "ca.key")
	certPath := filepath.Join(dir, "ca\x00.crt")

	err := InitRootCA(keyPath, certPath)
	require.ErrorContains(t, err, "removed the half-created")
	require.NoFileExists(t, keyPath)
}

// A plain P-256 ECDSA root key must be rejected at load time, so the failure
// surfaces at enroll instead of at every login.
func TestLoadRootCARejectsNonSM2Key(t *testing.T) {
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	der, err := x509.MarshalPKCS8PrivateKey(priv)
	require.NoError(t, err)
	dir := t.TempDir()
	keyPath := filepath.Join(dir, "p256.key")
	require.NoError(t, os.WriteFile(keyPath,
		pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), 0o600))
	_, certPath := newTestCA(t)

	_, _, err = loadRootCA(keyPath, certPath)
	require.ErrorContains(t, err, "not an SM2")
}

// testBinding returns a valid binding for an arbitrary certificate fingerprint;
// the device is not involved.
func testBinding(t *testing.T, serial string, keyIndex uint32) string {
	t.Helper()
	fp := make([]byte, 32)
	_, err := rand.Read(fp)
	require.NoError(t, err)
	b, err := FormatBinding(serial, keyIndex, fp)
	require.NoError(t, err)
	return b
}

// signChallenge produces the r||s signature layout returned by the vendor SDK,
// which signs the challenge directly as the SM2 e-value.
func signChallenge(t *testing.T, priv *gmx509.PrivateKey, challenge []byte) []byte {
	t.Helper()
	sigDER, err := priv.SignDigest(challenge)
	require.NoError(t, err)
	var rs struct {
		R, S *big.Int
	}
	_, err = asn1.Unmarshal(sigDER, &rs)
	require.NoError(t, err)
	out := make([]byte, 64)
	rs.R.FillBytes(out[:32])
	rs.S.FillBytes(out[32:])
	return out
}

// testDeviceCert issues a device certificate for a fresh key and returns the
// certificate, matching binding string and private key. The key signs the
// PKCS#10 request itself, the way the UKey does at enrollment.
func testDeviceCert(t *testing.T, keyPath, certPath, serial string, keyIndex uint32) ([]byte, string, *gmx509.PrivateKey) {
	t.Helper()
	priv, err := gmx509.GenerateSM2KeyPair()
	require.NoError(t, err)
	csrDER, err := CreateCSR(priv.SignMessage, priv.PubXY(), DeviceCertSubject(serial, keyIndex))
	require.NoError(t, err)
	certDER, err := SignCSR(csrDER, keyPath, certPath)
	require.NoError(t, err)
	binding, err := FormatBinding(serial, keyIndex, CertFingerprint(certDER))
	require.NoError(t, err)
	return certDER, binding, priv
}

func TestIssueDeviceCertAndVerify(t *testing.T) {
	caKeyPath, caCertPath := newTestCA(t)
	certDER, binding, priv := testDeviceCert(t, caKeyPath, caCertPath, "K1426230902B1477", 1)

	b, err := parseBinding(binding)
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(binding, "ukey1:"))
	require.Equal(t, "K1426230902B1477", b.serial)
	require.Equal(t, uint32(1), b.keyIndex)
	require.True(t, validateAuthString(binding))

	pubXY, err := verifyDeviceCert(caCertPath, b, certDER)
	require.NoError(t, err)
	require.Equal(t, priv.PubXY(), pubXY)

	challenge := make([]byte, challengeLength)
	_, err = rand.Read(challenge)
	require.NoError(t, err)
	sig := signChallenge(t, priv, challenge)
	require.NoError(t, VerifyCertSignature(binding, certDER, challenge, sig))

	// A signature from another key must not verify against the certificate.
	_, otherBinding, otherPriv := testDeviceCert(t, caKeyPath, caCertPath, "K1426230902B1477", 1)
	require.NotEqual(t, binding, otherBinding)
	require.ErrorContains(t, VerifyCertSignature(binding, certDER, challenge, signChallenge(t, otherPriv, challenge)), "does not match")
}

func TestVerifyDeviceCertRejectsForeignCA(t *testing.T) {
	caKeyPath, caCertPath := newTestCA(t)
	certDER, binding, _ := testDeviceCert(t, caKeyPath, caCertPath, "K1426230902B1477", 1)
	_, otherCertPath := newTestCA(t)

	b, err := parseBinding(binding)
	require.NoError(t, err)
	_, err = verifyDeviceCert(otherCertPath, b, certDER)
	require.ErrorContains(t, err, "not trusted")
}

func TestVerifyDeviceCertRejectsWrongCertificate(t *testing.T) {
	caKeyPath, caCertPath := newTestCA(t)
	certDER, binding, _ := testDeviceCert(t, caKeyPath, caCertPath, "K1426230902B1477", 1)
	otherDER, _, _ := testDeviceCert(t, caKeyPath, caCertPath, "K1426230902B1477", 1)
	require.NotEqual(t, certDER, otherDER)

	b, err := parseBinding(binding)
	require.NoError(t, err)
	_, err = verifyDeviceCert(caCertPath, b, otherDER)
	require.ErrorContains(t, err, "does not match the fingerprint")
}

func TestVerifyDeviceCertRejectsExpiredCertificate(t *testing.T) {
	caKeyPath, caCertPath := newTestCA(t)
	caKey, caCert, err := loadRootCA(caKeyPath, caCertPath)
	require.NoError(t, err)
	priv, err := gmx509.GenerateSM2KeyPair()
	require.NoError(t, err)
	now := time.Now()
	template := gmx509.CertTemplate{
		SerialNumber: []byte{42},
		Subject:      gmx509.Subject{CommonName: "expired"},
		NotBefore:    now.Add(-48 * time.Hour),
		NotAfter:     now.Add(-24 * time.Hour),
		KeyUsage:     gmx509.KeyUsageDigitalSignature,
	}
	certDER, err := gmx509.SignCertificate(template, priv.PubXY(), caKey, caCert.Subject)
	require.NoError(t, err)
	binding, err := FormatBinding("K1426230902B1477", 1, CertFingerprint(certDER))
	require.NoError(t, err)
	b, err := parseBinding(binding)
	require.NoError(t, err)
	_, err = verifyDeviceCert(caCertPath, b, certDER)
	require.ErrorContains(t, err, "not trusted")
}

func TestVerifyDeviceCertNeedsRootCert(t *testing.T) {
	caKeyPath, caCertPath := newTestCA(t)
	certDER, binding, _ := testDeviceCert(t, caKeyPath, caCertPath, "K1426230902B1477", 1)
	b, err := parseBinding(binding)
	require.NoError(t, err)
	_, err = verifyDeviceCert("", b, certDER)
	require.ErrorContains(t, err, "ukey-auth.sm2-ca-cert")
	_, err = verifyDeviceCert(filepath.Join(t.TempDir(), "missing.crt"), b, certDER)
	require.ErrorContains(t, err, "root certificate")
}

func TestVerifyDeviceCertNeedsCertificateBinding(t *testing.T) {
	_, err := verifyDeviceCert("unused", &binding{serial: "X", keyIndex: 0}, nil)
	require.ErrorContains(t, err, "certificate fingerprint")
}

func TestCertContainerName(t *testing.T) {
	require.Equal(t, "tidb-cert-0", CertContainerName(0))
	require.Equal(t, "tidb-cert-12", CertContainerName(12))
	require.LessOrEqual(t, len(CertContainerName(65535)), 32)
}

// SM3("abc") from GB/T 32905-2016 Appendix A. A fixed vector ties the
// account binding to SM3 instead of accepting any 32-byte digest function.
func TestCertFingerprintUsesSM3(t *testing.T) {
	want := []byte{
		0x66, 0xc7, 0xf0, 0xf4, 0x62, 0xee, 0xed, 0xd9,
		0xd1, 0xf2, 0xd4, 0x6b, 0xdc, 0x10, 0xe4, 0xe2,
		0x41, 0x67, 0xc4, 0x87, 0x5c, 0xf2, 0xf7, 0xa2,
		0x29, 0x7d, 0xa0, 0x2b, 0x8f, 0x4b, 0xa8, 0xe0,
	}
	require.Equal(t, want, CertFingerprint([]byte("abc")))
}

func TestFormatAndParseBinding(t *testing.T) {
	fp := make([]byte, 32)
	_, err := rand.Read(fp)
	require.NoError(t, err)
	binding, err := FormatBinding("K1426230902B1477", 7, fp)
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(binding, "ukey1:"))

	parsed, err := parseBinding(binding)
	require.NoError(t, err)
	require.Equal(t, "K1426230902B1477", parsed.serial)
	require.Equal(t, uint32(7), parsed.keyIndex)
	require.Equal(t, fp, parsed.certFP)
	require.True(t, validateAuthString(binding))
}

func TestParseBindingRejectsInvalidStrings(t *testing.T) {
	fp := base64.RawURLEncoding.EncodeToString(make([]byte, 32))
	for _, invalid := range []string{
		"",
		"K1426230902B1477",
		"ukey2:K1426230902B1477:0:" + fp,
		"ukey1::0:" + fp,
		"ukey1:K1426230902B1477:0",
		"ukey1:K1426230902B1477:-1:" + fp,
		"ukey1:K1426230902B1477:70000:" + fp,
		"ukey1:K1426230902B1477:0:not-base64!",
		"ukey1:UK EY:0:" + fp,
		"ukey1:K1426230902B1477:0:" + fp + ":extra",
		"ukey1:K1426230902B1477:0:" + base64.RawURLEncoding.EncodeToString([]byte("short")),
	} {
		require.False(t, validateAuthString(invalid), "input %q", invalid)
	}
}

func TestFormatBindingRejectsBadInput(t *testing.T) {
	_, err := FormatBinding("", 0, make([]byte, 32))
	require.ErrorContains(t, err, "serial")

	_, err = FormatBinding("UKEY:1", 0, make([]byte, 32))
	require.ErrorContains(t, err, "unsupported character")

	_, err = FormatBinding("UKEY0001", maxKeyIndex+1, make([]byte, 32))
	require.ErrorContains(t, err, "key index")

	_, err = FormatBinding("UKEY0001", 0, make([]byte, 16))
	require.ErrorContains(t, err, "fingerprint")

	binding, err := FormatBinding("K1426230902B1477", 65535, make([]byte, 32))
	require.NoError(t, err)
	require.LessOrEqual(t, len(binding), maxBindingLength)
}

func TestSignCSRWithSEC1CAKey(t *testing.T) {
	caKeyPath, caCertPath := newTestCA(t)
	keyPEM, err := os.ReadFile(caKeyPath)
	require.NoError(t, err)
	block, _ := pem.Decode(keyPEM)
	require.NotNil(t, block)
	// Re-wrap the PKCS #8 key as a legacy SEC 1 ECPrivateKey: the wrapper
	// carries the curve in its algorithm field, while SEC 1 needs it inside
	// the structure, so some tools write this format.
	sm2Curve := asn1.ObjectIdentifier{1, 2, 156, 10197, 1, 301}
	var pkcs8 struct {
		Version   int
		Algorithm struct {
			Algorithm  asn1.ObjectIdentifier
			Parameters asn1.ObjectIdentifier `asn1:"optional"`
		}
		PrivateKey []byte
	}
	_, err = asn1.Unmarshal(block.Bytes, &pkcs8)
	require.NoError(t, err)
	require.Equal(t, sm2Curve, pkcs8.Algorithm.Parameters)
	var inner struct {
		Version    int
		PrivateKey []byte
		PublicKey  asn1.BitString `asn1:"optional,explicit,tag:1"`
	}
	_, err = asn1.Unmarshal(pkcs8.PrivateKey, &inner)
	require.NoError(t, err)
	sec1, err := asn1.Marshal(struct {
		Version    int
		PrivateKey []byte
		NamedCurve asn1.ObjectIdentifier `asn1:"optional,explicit,tag:0"`
		PublicKey  asn1.BitString        `asn1:"optional,explicit,tag:1"`
	}{inner.Version, inner.PrivateKey, pkcs8.Algorithm.Parameters, inner.PublicKey})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(caKeyPath,
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: sec1}), 0o600))

	priv, err := gmx509.GenerateSM2KeyPair()
	require.NoError(t, err)
	csrDER, err := CreateCSR(priv.SignMessage, priv.PubXY(), DeviceCertSubject("K1426230902B1477", 1))
	require.NoError(t, err)
	_, err = SignCSR(csrDER, caKeyPath, caCertPath)
	require.NoError(t, err)
}

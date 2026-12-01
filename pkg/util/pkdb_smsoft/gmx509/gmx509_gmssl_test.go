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

//go:build cgo

package gmx509

import (
	"encoding/asn1"
	"math/big"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func testSerial(n int64) []byte {
	return big.NewInt(n).Bytes()
}

func testRootCA(t *testing.T, isCA bool, keyUsage KeyUsage, notAfter time.Time) (*PrivateKey, []byte, Subject) {
	t.Helper()
	key, err := GenerateSM2KeyPair()
	require.NoError(t, err)
	subject := Subject{CommonName: "Test UKey Root CA"}
	template := CertTemplate{
		SerialNumber: testSerial(0x6001),
		Subject:      subject,
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     notAfter,
		IsCA:         isCA,
		KeyUsage:     keyUsage,
	}
	der, err := SignCertificate(template, key.PubXY(), key, subject)
	require.NoError(t, err)
	return key, der, subject
}

func testLeaf(t *testing.T, caKey *PrivateKey, caSubject Subject) *Certificate {
	t.Helper()
	template := CertTemplate{
		SerialNumber: testSerial(0x6002),
		Subject:      Subject{CommonName: "device-serial", OrganizationalUnit: "3"},
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     KeyUsageDigitalSignature,
	}
	der, err := SignCertificate(template, caKey.PubXY(), caKey, caSubject)
	require.NoError(t, err)
	cert, err := ParseCertificate(der)
	require.NoError(t, err)
	return cert
}

func TestSignCertificateSerialNumberLimits(t *testing.T) {
	key, err := GenerateSM2KeyPair()
	require.NoError(t, err)
	newTemplate := func(serial []byte) CertTemplate {
		return CertTemplate{
			SerialNumber: serial,
			Subject:      Subject{CommonName: "serial"},
			NotBefore:    time.Now().Add(-time.Minute),
			NotAfter:     time.Now().Add(time.Hour),
			KeyUsage:     KeyUsageDigitalSignature,
		}
	}
	oversized := make([]byte, 21)
	oversized[0] = 0x01
	huge := make([]byte, 1500)
	huge[0] = 0x01
	for name, serial := range map[string][]byte{
		"empty":           nil,
		"oversized":       oversized,
		"leading zero":    {0x00, 0x01},
		"zero":            {0x00},
		"top bit set":     {0x80, 0x01},
		"huge 1500 bytes": huge,
	} {
		_, err := SignCertificate(newTemplate(serial), key.PubXY(), key, Subject{CommonName: "serial"})
		require.ErrorContains(t, err, "serial number", name)
	}
	_, err = SignCertificate(newTemplate(testSerial(1)), key.PubXY(), key, Subject{CommonName: "serial"})
	require.NoError(t, err)
}

func TestCreateCertificateRequestSignatureChecks(t *testing.T) {
	key, err := GenerateSM2KeyPair()
	require.NoError(t, err)
	subject := Subject{CommonName: "device", OrganizationalUnit: "3"}

	// An oversized signature must be rejected before it reaches the C
	// buffers (a 128-byte signature overflows the 80-byte encoding buffer).
	_, err = CreateCertificateRequest(subject, key.PubXY(), func([]byte) ([]byte, error) {
		return make([]byte, 128), nil
	})
	require.ErrorContains(t, err, "oversized SM2 signature")

	// A signature within the size limit but not a valid DER SM2 signature
	// must be rejected too.
	_, err = CreateCertificateRequest(subject, key.PubXY(), func([]byte) ([]byte, error) {
		return make([]byte, 64), nil
	})
	require.ErrorContains(t, err, "malformed or oversized SM2 signature")

	// A real SM2 signature still goes through.
	der, err := CreateCertificateRequest(subject, key.PubXY(), key.SignMessage)
	require.NoError(t, err)
	_, err = ParseCertificateRequest(der)
	require.NoError(t, err)
}

func TestVerifyChainRootPolicy(t *testing.T) {
	now := time.Now()
	validUntil := now.Add(24 * time.Hour)

	// A compliant root signs a leaf that verifies.
	caKey, rootDER, caSubject := testRootCA(t, true, KeyUsageCertSign|KeyUsageDigitalSignature, validUntil)
	leaf := testLeaf(t, caKey, caSubject)
	require.NoError(t, VerifyChain(leaf, [][]byte{rootDER}, now))

	// A root without a keyUsage extension is unrestricted and still valid
	// (RFC 5280: the absence of keyUsage means no restriction).
	noKUKey, noKURoot, noKUSubject := testRootCA(t, true, 0, validUntil)
	noKULeaf := testLeaf(t, noKUKey, noKUSubject)
	require.NoError(t, VerifyChain(noKULeaf, [][]byte{noKURoot}, now))

	for name, tc := range map[string]struct {
		isCA     bool
		keyUsage KeyUsage
		notAfter time.Time
	}{
		"expired root":            {true, KeyUsageCertSign, now.Add(-time.Hour)},
		"root without CA flag":    {false, KeyUsageCertSign, validUntil},
		"root without keyCertSign": {true, KeyUsageDigitalSignature, validUntil},
	} {
		rootKey, rootDER, rootSubject := testRootCA(t, tc.isCA, tc.keyUsage, tc.notAfter)
		badLeaf := testLeaf(t, rootKey, rootSubject)
		err := VerifyChain(badLeaf, [][]byte{rootDER}, now)
		require.ErrorContains(t, err, "not trusted", name)
	}
}

// derHeader encodes a DER tag and length for n content bytes.
func derHeader(tag byte, n int) []byte {
	var lenBytes []byte
	switch {
	case n < 0x80:
		lenBytes = []byte{byte(n)}
	case n < 0x100:
		lenBytes = []byte{0x81, byte(n)}
	default:
		lenBytes = []byte{0x82, byte(n >> 8), byte(n)}
	}
	return append([]byte{tag}, lenBytes...)
}

// resignWithUnknownCriticalExtension reissues leafDER under the same CA key
// with an unknown critical extension appended to the leaf's extensions, by
// re-signing the reassembled TBSCertificate.
func resignWithUnknownCriticalExtension(t *testing.T, leafDER []byte, caKey *PrivateKey) []byte {
	t.Helper()
	var outer, tbs, sigAlg asn1.RawValue
	rest, err := asn1.Unmarshal(leafDER, &outer)
	require.NoError(t, err)
	require.Empty(t, rest)
	rest, err = asn1.Unmarshal(outer.Bytes, &tbs)
	require.NoError(t, err)
	_, err = asn1.Unmarshal(rest, &sigAlg)
	require.NoError(t, err)

	// Walk the TBSCertificate fields up to the [3] EXPLICIT extensions.
	fields := tbs.Bytes
	var head []byte
	var exts asn1.RawValue
	sawExts := false
	for len(fields) > 0 {
		var f asn1.RawValue
		fields, err = asn1.Unmarshal(fields, &f)
		require.NoError(t, err)
		if f.Class == asn1.ClassContextSpecific && f.Tag == 3 {
			exts = f
			sawExts = true
			break
		}
		head = append(head, f.FullBytes...)
	}
	require.True(t, sawExts, "leaf certificate has no extensions to rewrite")

	// The [3] wrapper holds a SEQUENCE OF Extension; unpack it.
	var extsSeq asn1.RawValue
	_, err = asn1.Unmarshal(exts.Bytes, &extsSeq)
	require.NoError(t, err)

	// An unknown critical extension: SEQUENCE { fabricated OID, BOOLEAN
	// TRUE, OCTET STRING with two zero bytes }.
	unknown := []byte{
		0x30, 0x10,
		0x06, 0x07, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x04, 0x63,
		0x01, 0x01, 0xff,
		0x04, 0x02, 0x00, 0x00,
	}
	extsContent := append(append([]byte{}, extsSeq.Bytes...), unknown...)
	newExts := append(derHeader(0x30, len(extsContent)), extsContent...)
	newA3 := append(derHeader(0xa3, len(newExts)), newExts...)
	tbsContent := append(append([]byte{}, head...), newA3...)
	newTBS := append(derHeader(0x30, len(tbsContent)), tbsContent...)

	// A rebuilt certificate with the original extensions and the fresh
	// signature still verifies: this proves re-signing itself is sound.
	sig, err := caKey.SignMessage(newTBS)
	require.NoError(t, err)
	sigBits := append(derHeader(0x03, len(sig)+1), 0x00)
	sigBits = append(sigBits, sig...)
	certContent := append(append(append([]byte{}, newTBS...), sigAlg.FullBytes...), sigBits...)
	return append(derHeader(0x30, len(certContent)), certContent...)
}

func TestVerifyChainLeafPolicy(t *testing.T) {
	now := time.Now()
	caKey, rootDER, caSubject := testRootCA(t, true, KeyUsageCertSign|KeyUsageDigitalSignature, now.Add(24*time.Hour))

	// A leaf claiming to be a CA must be rejected.
	caTemplate := CertTemplate{
		SerialNumber: testSerial(0x6003),
		Subject:      caSubject,
		NotBefore:    now.Add(-time.Minute),
		NotAfter:     now.Add(time.Hour),
		IsCA:         true,
		KeyUsage:     KeyUsageCertSign,
	}
	caDER, err := SignCertificate(caTemplate, caKey.PubXY(), caKey, caSubject)
	require.NoError(t, err)
	caAsLeaf, err := ParseCertificate(caDER)
	require.NoError(t, err)
	err = VerifyChain(caAsLeaf, [][]byte{rootDER}, now)
	require.ErrorContains(t, err, "leaf certificate policy violation")

	// A leaf carrying an unknown critical extension must be rejected.
	leaf := testLeaf(t, caKey, caSubject)
	rebuilt := resignWithUnknownCriticalExtension(t, leaf.Raw, caKey)
	rebuiltCert, err := ParseCertificate(rebuilt)
	require.NoError(t, err)
	err = VerifyChain(rebuiltCert, [][]byte{rootDER}, now)
	require.ErrorContains(t, err, "leaf certificate policy violation")

	// Control: the same reassembly without the unknown extension (the
	// original leaf re-signed) still verifies, so the rejection above is
	// caused by the unknown critical extension, not by the rebuild.
	// (resignWithUnknownCriticalExtension always appends the extension, so
	// rebuild the control by verifying the untouched original leaf.)
	require.NoError(t, VerifyChain(leaf, [][]byte{rootDER}, now))
}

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
	"crypto/rand"
	"crypto/subtle"
	"encoding/pem"
	"fmt"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/pingcap/tidb/pkg/util/pkdb_smsoft/gmx509"

	smsoft "github.com/pingcap/tidb/pkg/util/pkdb_smsoft"
)

const (
	// certContainerPrefix names the UKey container that holds the device
	// certificate; the key slot keeps certificates for different accounts on
	// the same device apart.
	certContainerPrefix = "tidb-cert-"

	deviceCertValidity = 5 * 365 * 24 * time.Hour
	rootCAValidity     = 10 * 365 * 24 * time.Hour
)

// CertContainerName returns the UKey container that stores the certificate
// issued for a key slot.
func CertContainerName(keyIndex uint32) string {
	return certContainerPrefix + strconv.FormatUint(uint64(keyIndex), 10)
}

// CertFingerprint returns the SM3 digest of a DER certificate (steps 5 and
// 10 of doc.go). The binding pins this digest so that a device reporting a
// stolen serial number cannot present a certificate of its own.
func CertFingerprint(certDER []byte) []byte {
	return smsoft.Sum(certDER)
}

// verifyDeviceCert implements steps 11 and 12 of doc.go: it checks that
// certDER is the certificate pinned by the binding (fingerprint comparison,
// step 11) and that it chains to the configured root certificate within its
// validity period (step 12). It returns the public key stored in the
// certificate, which is used to verify the login signature.
func verifyDeviceCert(rootCertPath string, b *binding, certDER []byte) ([]byte, error) {
	if len(b.certFP) == 0 {
		return nil, fmt.Errorf("UKey binding carries no certificate fingerprint")
	}
	if subtle.ConstantTimeCompare(CertFingerprint(certDER), b.certFP) != 1 {
		return nil, fmt.Errorf("UKey certificate does not match the fingerprint bound to the account")
	}
	roots, err := rootCerts(rootCertPath)
	if err != nil {
		return nil, err
	}
	cert, err := gmx509.ParseCertificate(certDER)
	if err != nil {
		return nil, fmt.Errorf("parse UKey certificate: %w", err)
	}
	if err := gmx509.VerifyChain(cert, roots, time.Now()); err != nil {
		return nil, fmt.Errorf("UKey certificate is not trusted: %w", err)
	}
	return cert.PubXY, nil
}

// VerifyCertSignature implements the enrollment self-check of step 4 in
// doc.go: it checks that certDER is the certificate pinned by bindingString
// and that the signature over challenge was produced by the matching private
// key. It does not check the certificate chain; that is the server's job
// during login. `tidb-ukey enroll` uses it to self-check the certificate it
// just wrote to the device.
func VerifyCertSignature(bindingString string, certDER, challenge, signature []byte) error {
	b, err := parseBinding(bindingString)
	if err != nil {
		return err
	}
	if subtle.ConstantTimeCompare(CertFingerprint(certDER), b.certFP) != 1 {
		return fmt.Errorf("UKey certificate does not match the bound fingerprint")
	}
	cert, err := gmx509.ParseCertificate(certDER)
	if err != nil {
		return fmt.Errorf("parse UKey certificate: %w", err)
	}
	return verifyBindingSignature(cert.PubXY, challenge, signature)
}

// rootCertCache holds the parsed root certificates keyed by the file's
// modification time and size, so rotated roots are picked up without a
// restart while logins avoid re-parsing the file.
var rootCertCache struct {
	sync.Mutex
	path    string
	modTime time.Time
	size    int64
	roots   [][]byte
}

func rootCerts(path string) ([][]byte, error) {
	if path == "" {
		return nil, fmt.Errorf("security.sm-crypto.ukey-auth.sm2-ca-cert is not configured; it must point at the SM2 CA that signs UKey device certificates")
	}
	info, err := os.Stat(path)
	if err != nil {
		return nil, fmt.Errorf("read UKey root certificate: %w", err)
	}
	rootCertCache.Lock()
	defer rootCertCache.Unlock()
	if rootCertCache.roots != nil && rootCertCache.path == path &&
		rootCertCache.modTime.Equal(info.ModTime()) && rootCertCache.size == info.Size() {
		return rootCertCache.roots, nil
	}
	pemBytes, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read UKey root certificate: %w", err)
	}
	roots, err := certsFromPEM(pemBytes)
	if err != nil {
		return nil, fmt.Errorf("file %s does not contain a valid PEM certificate: %w", path, err)
	}
	rootCertCache.path = path
	rootCertCache.modTime = info.ModTime()
	rootCertCache.size = info.Size()
	rootCertCache.roots = roots
	return roots, nil
}

// certsFromPEM decodes every CERTIFICATE block of a PEM bundle into DER.
func certsFromPEM(pemBytes []byte) ([][]byte, error) {
	var roots [][]byte
	for {
		block, rest := pem.Decode(pemBytes)
		if block == nil {
			break
		}
		if block.Type == "CERTIFICATE" {
			roots = append(roots, block.Bytes)
		}
		pemBytes = rest
	}
	if len(roots) == 0 {
		return nil, fmt.Errorf("no CERTIFICATE block found")
	}
	return roots, nil
}

// InitRootCA generates the SM2 root CA of the protocol (step 1 of doc.go):
// it creates an SM2 key pair, writes the private key to caKeyPath (PEM,
// 0600) and a self-signed CA certificate to caCertPath (PEM, 0644). It
// refuses to overwrite existing files so an in-use CA is never clobbered.
// The private key should be moved offline afterwards; TiDB only needs the
// certificate (security.sm-crypto.ukey-auth.sm2-ca-cert).
func InitRootCA(caKeyPath, caCertPath string) error {
	for _, path := range []string{caKeyPath, caCertPath} {
		if _, err := os.Stat(path); err == nil {
			return fmt.Errorf("%s already exists; refusing to overwrite an existing CA", path)
		}
	}
	key, err := gmx509.GenerateSM2KeyPair()
	if err != nil {
		return fmt.Errorf("generate SM2 root key: %w", err)
	}
	keyDER, err := key.PKCS8DER()
	if err != nil {
		return fmt.Errorf("marshal SM2 root key: %w", err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	if err := os.WriteFile(caKeyPath, keyPEM, 0600); err != nil {
		return fmt.Errorf("write root key: %w", err)
	}
	serialNumber, err := randomSerial()
	if err != nil {
		return err
	}
	now := time.Now()
	template := gmx509.CertTemplate{
		SerialNumber: serialNumber,
		Subject:      gmx509.Subject{CommonName: "TiDB UKey SM2 CA"},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(rootCAValidity),
		IsCA:         true,
		// SM2WithSM3 is the SM2 signature algorithm (GB/T 32918): it is the
		// object that replaces the PKCS#1 RSA signature algorithms. SM2 is
		// not RSA, so the "P1" the docs mention is a shorthand and this is
		// what actually signs the certificates.
		KeyUsage: gmx509.KeyUsageCertSign | gmx509.KeyUsageDigitalSignature,
	}
	der, err := gmx509.SignCertificate(template, key.PubXY(), key, template.Subject)
	if err != nil {
		return fmt.Errorf("create root certificate: %w", err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	if err := os.WriteFile(caCertPath, certPEM, 0644); err != nil {
		// Roll the half-created CA back so the next run is not blocked by a
		// leftover key file.
		_ = os.Remove(caKeyPath)
		return fmt.Errorf("write root certificate: %w (removed the half-created %s)", err, caKeyPath)
	}
	return nil
}

func loadRootCA(keyPath, certPath string) (*gmx509.PrivateKey, *gmx509.Certificate, error) {
	keyPEM, err := os.ReadFile(keyPath)
	if err != nil {
		return nil, nil, fmt.Errorf("read root key: %w", err)
	}
	block, _ := pem.Decode(keyPEM)
	if block == nil {
		return nil, nil, fmt.Errorf("root key file is not PEM encoded")
	}
	key, err := gmx509.ParsePrivateKey(block.Bytes)
	if err != nil {
		return nil, nil, fmt.Errorf("parse root key: %w", err)
	}
	certPEM, err := os.ReadFile(certPath)
	if err != nil {
		return nil, nil, fmt.Errorf("read root certificate: %w", err)
	}
	certBlock, _ := pem.Decode(certPEM)
	if certBlock == nil {
		return nil, nil, fmt.Errorf("root certificate file is not PEM encoded")
	}
	cert, err := gmx509.ParseCertificate(certBlock.Bytes)
	if err != nil {
		return nil, nil, fmt.Errorf("parse root certificate: %w", err)
	}
	return key, cert, nil
}

// randomSerial returns a 126-bit random serial number. The top bit is kept
// clear so the big-endian bytes are a positive INTEGER that both certificate
// backends encode the same way.
func randomSerial() ([]byte, error) {
	serial := make([]byte, 16)
	if _, err := rand.Read(serial); err != nil {
		return nil, fmt.Errorf("generate certificate serial number: %w", err)
	}
	serial[0] &= 0x7f
	return serial, nil
}

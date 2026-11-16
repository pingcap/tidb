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
	"crypto/rand"
	"crypto/subtle"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/emmansun/gmsm/sm2"
	"github.com/emmansun/gmsm/sm3"
	"github.com/emmansun/gmsm/smx509"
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
	sum := sm3.Sum(certDER)
	return sum[:]
}

// verifyDeviceCert implements steps 10 and 11 of doc.go: it checks that
// certDER is the certificate pinned by the binding (fingerprint comparison,
// step 10) and that it chains to the configured root certificate within its
// validity period (step 11). It returns the public key stored in the
// certificate, which is used to verify the login signature.
func verifyDeviceCert(rootCertPath string, b *binding, certDER []byte) (*ecdsa.PublicKey, error) {
	if len(b.certFP) == 0 {
		return nil, fmt.Errorf("UKey binding carries no certificate fingerprint")
	}
	if subtle.ConstantTimeCompare(CertFingerprint(certDER), b.certFP) != 1 {
		return nil, fmt.Errorf("UKey certificate does not match the fingerprint bound to the account")
	}
	pool, err := rootCertPool(rootCertPath)
	if err != nil {
		return nil, err
	}
	cert, err := smx509.ParseCertificate(certDER)
	if err != nil {
		return nil, fmt.Errorf("parse UKey certificate: %w", err)
	}
	if _, err := cert.Verify(smx509.VerifyOptions{Roots: pool, CurrentTime: time.Now()}); err != nil {
		return nil, fmt.Errorf("UKey certificate is not trusted: %w", err)
	}
	pub, ok := cert.PublicKey.(*ecdsa.PublicKey)
	if !ok {
		return nil, fmt.Errorf("UKey certificate does not carry an SM2 public key")
	}
	return pub, nil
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
	cert, err := smx509.ParseCertificate(certDER)
	if err != nil {
		return fmt.Errorf("parse UKey certificate: %w", err)
	}
	pub, ok := cert.PublicKey.(*ecdsa.PublicKey)
	if !ok {
		return fmt.Errorf("UKey certificate does not carry an SM2 public key")
	}
	return verifyBindingSignature(pub, challenge, signature)
}

// rootCertPool caches the parsed root certificate pool keyed by the file's
// modification time and size, so rotated roots are picked up without a
// restart while logins avoid re-parsing the file.
var rootCertPoolCache struct {
	sync.Mutex
	path    string
	modTime time.Time
	size    int64
	pool    *smx509.CertPool
}

func rootCertPool(path string) (*smx509.CertPool, error) {
	if path == "" {
		return nil, fmt.Errorf("security.sm-crypto.ukey-auth.sm2-ca-cert is not configured; it must point at the SM2 CA that signs UKey device certificates")
	}
	info, err := os.Stat(path)
	if err != nil {
		return nil, fmt.Errorf("read UKey root certificate: %w", err)
	}
	rootCertPoolCache.Lock()
	defer rootCertPoolCache.Unlock()
	if rootCertPoolCache.pool != nil && rootCertPoolCache.path == path &&
		rootCertPoolCache.modTime.Equal(info.ModTime()) && rootCertPoolCache.size == info.Size() {
		return rootCertPoolCache.pool, nil
	}
	pemBytes, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read UKey root certificate: %w", err)
	}
	pool := smx509.NewCertPool()
	if !pool.AppendCertsFromPEM(pemBytes) {
		return nil, fmt.Errorf("file %s does not contain a PEM certificate", path)
	}
	rootCertPoolCache.path = path
	rootCertPoolCache.modTime = info.ModTime()
	rootCertPoolCache.size = info.Size()
	rootCertPoolCache.pool = pool
	return pool, nil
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
	key, err := sm2.GenerateKey(rand.Reader)
	if err != nil {
		return fmt.Errorf("generate SM2 root key: %w", err)
	}
	keyDER, err := smx509.MarshalPKCS8PrivateKey(key)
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
	template := &smx509.Certificate{
		SerialNumber:          serialNumber,
		Subject:               pkix.Name{CommonName: "TiDB UKey SM2 CA"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(rootCAValidity),
		SignatureAlgorithm:    smx509.SM2WithSM3,
		BasicConstraintsValid: true,
		IsCA:                  true,
		KeyUsage:              smx509.KeyUsageCertSign | smx509.KeyUsageDigitalSignature,
	}
	der, err := smx509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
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

// IssueDeviceCert implements step 3 of doc.go: it signs a certificate for
// the UKey public key in pubXY using the root CA read from
// caKeyPath/caCertPath. The public key is exported from the device, so no
// certificate signing request is needed: the CA signs it directly.
func IssueDeviceCert(caKeyPath, caCertPath, serial string, keyIndex uint32, pubXY []byte) ([]byte, error) {
	if err := validateSerial(serial); err != nil {
		return nil, err
	}
	pub, err := parseSM2PublicKey(pubXY)
	if err != nil {
		return nil, err
	}
	caKey, caCert, err := loadRootCA(caKeyPath, caCertPath)
	if err != nil {
		return nil, err
	}
	serialNumber, err := randomSerial()
	if err != nil {
		return nil, err
	}
	now := time.Now()
	template := &smx509.Certificate{
		SerialNumber:          serialNumber,
		Subject:               pkix.Name{CommonName: serial, OrganizationalUnit: []string{"key slot " + strconv.FormatUint(uint64(keyIndex), 10)}},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(deviceCertValidity),
		SignatureAlgorithm:    smx509.SM2WithSM3,
		BasicConstraintsValid: true,
		KeyUsage:              smx509.KeyUsageDigitalSignature,
	}
	der, err := smx509.CreateCertificate(rand.Reader, template, caCert, pub, caKey)
	if err != nil {
		return nil, fmt.Errorf("sign device certificate: %w", err)
	}
	return der, nil
}

func loadRootCA(keyPath, certPath string) (*sm2.PrivateKey, *smx509.Certificate, error) {
	keyPEM, err := os.ReadFile(keyPath)
	if err != nil {
		return nil, nil, fmt.Errorf("read root key: %w", err)
	}
	block, _ := pem.Decode(keyPEM)
	if block == nil {
		return nil, nil, fmt.Errorf("root key file is not PEM encoded")
	}
	keyAny, err := smx509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		sec1Key, sec1Err := smx509.ParseECPrivateKey(block.Bytes)
		if sec1Err != nil {
			return nil, nil, fmt.Errorf("parse root key: %w", err)
		}
		keyAny = sec1Key
	}
	key, err := toSM2PrivateKey(keyAny)
	if err != nil {
		return nil, nil, err
	}
	certPEM, err := os.ReadFile(certPath)
	if err != nil {
		return nil, nil, fmt.Errorf("read root certificate: %w", err)
	}
	certBlock, _ := pem.Decode(certPEM)
	if certBlock == nil {
		return nil, nil, fmt.Errorf("root certificate file is not PEM encoded")
	}
	cert, err := smx509.ParseCertificate(certBlock.Bytes)
	if err != nil {
		return nil, nil, fmt.Errorf("parse root certificate: %w", err)
	}
	return key, cert, nil
}

func toSM2PrivateKey(key any) (*sm2.PrivateKey, error) {
	switch k := key.(type) {
	case *sm2.PrivateKey:
		return k, nil
	case *ecdsa.PrivateKey:
		sm2Key, err := new(sm2.PrivateKey).FromECPrivateKey(k)
		if err != nil {
			return nil, fmt.Errorf("root key is not an SM2 private key: %w", err)
		}
		return sm2Key, nil
	default:
		return nil, fmt.Errorf("root key is not an SM2 private key")
	}
}

func randomSerial() (*big.Int, error) {
	limit := new(big.Int).Lsh(big.NewInt(1), 128)
	serial, err := rand.Int(rand.Reader, limit)
	if err != nil {
		return nil, fmt.Errorf("generate certificate serial number: %w", err)
	}
	return serial, nil
}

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
	"crypto"
	"crypto/ecdsa"
	"crypto/rand"
	"crypto/x509/pkix"
	"fmt"
	"strconv"
	"time"

	"github.com/emmansun/gmsm/sm2/sm2ec"
	"github.com/emmansun/gmsm/smx509"
)

// DeviceCertSubject returns the subject shared by the CSR built for a key
// slot and by the device certificate issued for it. Keeping both in one
// helper makes the local CA and an external CA describe the slot the same way.
func DeviceCertSubject(serial string, keyIndex uint32) pkix.Name {
	return pkix.Name{
		CommonName:         serial,
		OrganizationalUnit: []string{"key slot " + strconv.FormatUint(uint64(keyIndex), 10)},
	}
}

// CreateCSR builds a PKCS#10 certification request for the signer's public
// key and signs the CertificationRequestInfo with the same key (SM2 with
// SM3). The signer must implement crypto.Signer for an SM2 key; the device
// signer in hardware.go hands the SM2 e-value to the UKey, so the CSR carries
// the standard SM2 user ID and can be submitted to any external CA.
func CreateCSR(signer crypto.Signer, subject pkix.Name) ([]byte, error) {
	if signer == nil {
		return nil, fmt.Errorf("CSR signer is required")
	}
	template := &smx509.CertificateRequest{
		Subject:            subject,
		SignatureAlgorithm: smx509.SM2WithSM3,
	}
	der, err := smx509.CreateCertificateRequest(rand.Reader, template, signer)
	if err != nil {
		return nil, fmt.Errorf("create UKey CSR: %w", err)
	}
	return der, nil
}

// SignCSR issues a device certificate for a PKCS#10 request. It verifies the
// request's self-signature first, which is the proof of possession of the
// private key: the certificate is only issued when the requester can sign
// with the key it asks to certify. The CSR subject is kept, matching what
// external CAs do, so a certificate issued locally and one issued by an
// external CA describe the slot identically.
func SignCSR(csrDER []byte, caKeyPath, caCertPath string) ([]byte, error) {
	csr, err := smx509.ParseCertificateRequest(csrDER)
	if err != nil {
		return nil, fmt.Errorf("parse UKey CSR: %w", err)
	}
	if err := csr.CheckSignature(); err != nil {
		return nil, fmt.Errorf("UKey CSR self-signature is invalid: %w", err)
	}
	pub, ok := csr.PublicKey.(*ecdsa.PublicKey)
	if !ok || pub.Curve != sm2ec.P256() {
		return nil, fmt.Errorf("UKey CSR does not carry an SM2 public key")
	}
	caKey, caCert, err := loadRootCA(caKeyPath, caCertPath)
	if err != nil {
		return nil, err
	}
	serialNumber, err := randomSerial()
	if err != nil {
		return nil, err
	}
	subject := csr.Subject
	if subject.CommonName == "" && len(subject.OrganizationalUnit) == 0 {
		subject = pkix.Name{CommonName: "TiDB UKey device"}
	}
	now := time.Now()
	template := &smx509.Certificate{
		SerialNumber:          serialNumber,
		Subject:               subject,
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(deviceCertValidity),
		SignatureAlgorithm:    smx509.SM2WithSM3,
		BasicConstraintsValid: true,
		KeyUsage:              smx509.KeyUsageDigitalSignature,
	}
	der, err := smx509.CreateCertificate(rand.Reader, template, caCert, pub, caKey)
	if err != nil {
		return nil, fmt.Errorf("sign UKey CSR: %w", err)
	}
	return der, nil
}

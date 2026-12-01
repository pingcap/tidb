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
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/pingcap/tidb/pkg/util/pkdb_smsoft/gmx509"
)

// DeviceCertSubject returns the subject shared by the CSR built for a key
// slot and by the device certificate issued for it. Keeping both in one
// helper makes the local CA and an external CA describe the slot the same way.
func DeviceCertSubject(serial string, keyIndex uint32) gmx509.Subject {
	return gmx509.Subject{
		CommonName:         serial,
		OrganizationalUnit: "key slot " + strconv.FormatUint(uint64(keyIndex), 10),
	}
}

// CreateCSR builds a PKCS#10 certification request for pubXY and signs the
// CertificationRequestInfo with sign (SM2 with SM3), which must be the
// private key matching pubXY: the device signer in hardware.go hands the SM2
// e-value to the UKey, so the CSR carries the standard SM2 user ID and can
// be submitted to any external CA.
func CreateCSR(sign gmx509.SignerFunc, pubXY []byte, subject gmx509.Subject) ([]byte, error) {
	der, err := gmx509.CreateCertificateRequest(subject, pubXY, sign)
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
	csr, err := gmx509.ParseCertificateRequest(csrDER)
	if err != nil {
		switch {
		case errors.Is(err, gmx509.ErrSelfSignature):
			return nil, fmt.Errorf("UKey CSR self-signature is invalid: %w", err)
		case errors.Is(err, gmx509.ErrNotSM2Key):
			return nil, fmt.Errorf("UKey CSR does not carry an SM2 public key: %w", err)
		}
		return nil, fmt.Errorf("parse UKey CSR: %w", err)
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
	if subject.CommonName == "" && subject.OrganizationalUnit == "" {
		subject = gmx509.Subject{CommonName: "TiDB UKey device"}
	}
	now := time.Now()
	template := gmx509.CertTemplate{
		SerialNumber: serialNumber,
		Subject:      subject,
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(deviceCertValidity),
		KeyUsage:     gmx509.KeyUsageDigitalSignature,
	}
	der, err := gmx509.SignCertificate(template, csr.PubXY, caKey, caCert.Subject)
	if err != nil {
		return nil, fmt.Errorf("sign UKey CSR: %w", err)
	}
	return der, nil
}

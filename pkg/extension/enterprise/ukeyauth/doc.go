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

// Package ukeyauth implements server-side smart-key (UKey) authentication:
// the UKey is attached to the TiDB server, clients only send the user PIN,
// and the server proves each login with a challenge-response against the key
// slot pinned in the account binding.
//
// The login signature is a bare P1 signature: the device certificate travels
// outside the signature as the value attached to the message (an attached
// certificate), read from the device container for each login and never
// persisted. "P1" is shorthand for PKCS#1, an RSA signature encoding; SM2 is
// not RSA, so the object that replaces PKCS#1 here is the SM2WithSM3
// signature algorithm (GB/T 32918) with a bare r||s value, produced on the
// device by the SDF SDF_InternalSign_ECC / UKeyECCSign operation. The two
// verification stages therefore work on one proof: first the attached
// certificate (chain and validity period), then the P1 signature with its
// public key.
//
// The protocol has 13 steps, split into initialization (per CA / per UKey)
// and login (per connection). Each step states where it runs and what it
// prevents.
//
// # Initialization
//
// Step 1: on the server, generate the SM2 root CA: private key file ca.key
// and self-signed certificate ca.crt (tidb-ukey init-ca).
//
// Step 2: plug the UKey into the server; an administrator uses the PIN and
// the tool to generate a key pair inside the UKey and build a PKCS#10
// certification request for it, signed by the device itself
// (CreateUKeyCSR; tidb-ukey enroll, or tidb-ukey csr for an external CA).
// The private key never leaves the device, which prevents copies of it from
// being used to forge signatures elsewhere, and the request signature proves
// possession of that private key.
//
// Step 3: the CA verifies the request's self-signature and signs the request
// into a device certificate (SignCSR; tidb-ukey sign-csr). A CSR also lets an
// external CA issue the certificate: the server runs tidb-ukey csr, the CA
// signs the file offline and tidb-ukey install-cert writes the result back.
// Only someone holding a CA key can issue a certificate that passes
// verification.
//
// Step 4: the device certificate is written into a UKey container; the tool
// reads it back for a byte comparison and asks the UKey to sign, verifying
// that the certificate public key matches the private key (VerifyCertSignature).
// This catches mismatched credentials at enrollment time.
//
// Step 5: the server computes the SM3 digest of the device certificate and
// persists it, together with the serial number and key slot, as the account's
// authentication_string (CertFingerprint, FormatBinding). This is the only
// value stored in the database; the PIN is never stored or logged, so a
// database leak exposes no login secret.
//
// Step 6: the CA private key ca.key is moved away from the server, which
// keeps only ca.crt (security.sm-crypto.ukey-auth.sm2-ca-cert). A compromised
// server cannot issue new device certificates.
//
// # Login
//
// Step 7: the server parses authentication_string into the serial number,
// key slot and expected SM3 digest (parseBinding).
//
// Step 8: the server generates a random challenge (proveWithUKey). Every
// verification uses fresh input, which prevents replaying old signatures.
//
// Step 9: the server opens the UKey with the PIN and reads the device
// certificate from its container (UKeyContainerRead). This certificate is the
// value attached to the login message; it is not trusted yet and is not
// stored anywhere. A wrong PIN fails the login and consumes one retry;
// repeated failures lock the device, which prevents unauthorized use.
//
// Step 10: the UKey signs the random challenge of step 8 with its internal
// private key and returns a bare P1 signature (UKeyECCSign). The signature can
// only be produced by the UKey holding the corresponding private key.
//
// Step 11: the server computes the SM3 digest of the attached certificate
// from step 9 and compares it with the digest from step 7
// (verifyDeviceCert). This prevents device substitution: devices with forged
// serial numbers and other users' legitimate UKeys present certificates whose
// digests do not match.
//
// Step 12: the server verifies the chain and validity period of the attached
// certificate against ca.crt (verifyDeviceCert). This prevents certificates
// issued by other CAs, including forged or self-signed ones, as well as
// expired certificates, from being used.
//
// Step 13: the server verifies the P1 signature with the public key in the
// attached certificate (verifyBindingSignature). Together with steps 11 and
// 12 this checks one login proof, the P1 signature plus the certificate
// attached to the message (loginProof.verify). It stops impostors who have a
// copy of the certificate but not the private key: certificates are public,
// copyable data, so an emulated device can pass steps 11 and 12, but it
// cannot sign the fresh challenge.
//
// # Function map
//
//	InitRootCA                 step 1
//	CreateUKeyCSR, UKeyGenECCKeyPair    step 2
//	SignCSR                    step 3 (local CA; external CA signs the CSR)
//	InstallDeviceCert          steps 4 and 5 (container write and binding)
//	VerifyCertSignature        step 4 (enrollment self-check)
//	CertFingerprint, FormatBinding    steps 5, 10
//	parseBinding               step 7
//	proveWithUKey              steps 8, 9 and 10 (login driver)
//	loginProof.verify          steps 11, 12 and 13 (P1 signature + attached cert)
//	verifyDeviceCert           steps 11 and 12 (attached certificate: fingerprint, chain, validity)
//	verifyBindingSignature     step 13
//
// Step 6 is an operational procedure, and UKeyContainerRead (step 9) and
// UKeyECCSign (step 10) live in cryptographic-card/lib.
package ukeyauth

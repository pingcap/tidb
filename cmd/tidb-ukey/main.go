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

// tidb-ukey manages server-side UKey credentials. `tidb-ukey enroll` writes a
// device certificate, signed by the cluster CA, to the UKey attached to the
// server and prints the authentication string to store in mysql.user.
package main

import (
	"bytes"
	"crypto/rand"
	"encoding/pem"
	"flag"
	"fmt"
	"io"
	"os"
	"unsafe"

	"golang.org/x/term"

	"github.com/pingcap/tidb/pkg/extension/enterprise/ukeyauth"
	"github.com/pingcap/tidb/pkg/util/sqlescape"

	sdfapi "github.com/pingcap/tidb/cryptographic-card/lib"
)

const usage = `usage:
  tidb-ukey init-ca -ca-cert <pem> -ca-key <pem>
  tidb-ukey enroll -serial <serial> -key-index <slot> -ca-cert <pem> -ca-key <pem> [flags]

init-ca generates the SM2 root CA: an SM2 key pair written as a PKCS#8 PEM
private key (0600) and a self-signed CA certificate (PEM). Move the key file
offline afterwards; TiDB only needs the certificate, configured in
security.sm-crypto.ukey-auth.sm2-ca-cert.

enroll unlocks the UKey with the serial number, exports the public key of one
key slot, signs a device certificate for it with the SM2 CA, writes the
certificate into the UKey container and prints the binding to use in
  CREATE USER ... IDENTIFIED WITH 'tidb_server_side_ukey_sm2' AS '<binding>';

The CA is given as two explicit files matching the CA configured in
security.sm-crypto.ukey-auth.sm2-ca-cert.
`

func main() {
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "init-ca":
		err = initCA(os.Args[2:])
	case "enroll":
		err = enroll(os.Args[2:])
	case "-h", "--help", "help":
		fmt.Fprint(os.Stdout, usage)
		return
	default:
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "tidb-ukey:", err)
		os.Exit(1)
	}
}

func initCA(args []string) error {
	fs := flag.NewFlagSet("init-ca", flag.ExitOnError)
	fs.Usage = func() { fmt.Fprint(os.Stderr, usage) }
	caCert := fs.String("ca-cert", "", "root CA certificate file to create (PEM, required)")
	caKey := fs.String("ca-key", "", "root CA private key file to create (PEM, required)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *caCert == "" || *caKey == "" {
		return fmt.Errorf("both -ca-cert <pem> and -ca-key <pem> are required")
	}
	if err := ukeyauth.InitRootCA(*caKey, *caCert); err != nil {
		return err
	}
	fmt.Printf("wrote %s (private key, 0600; keep it offline) and %s (certificate; point security.sm-crypto.ukey-auth.sm2-ca-cert at it)\n", *caKey, *caCert)
	return nil
}

func enroll(args []string) error {
	fs := flag.NewFlagSet("enroll", flag.ExitOnError)
	fs.Usage = func() { fmt.Fprint(os.Stderr, usage) }
	serial := fs.String("serial", "", "serial number of the UKey to pin")
	keyIndex := fs.Uint("key-index", 0, "key slot to pin (0-65535)")
	caCert := fs.String("ca-cert", "", "root CA certificate file (PEM, required)")
	caKey := fs.String("ca-key", "", "root CA private key file (PEM, required)")
	certOut := fs.String("cert-out", "", "also write the issued device certificate (PEM) to this file")
	libraryPath := fs.String("library-path", "libUSBKEYapi.so", "vendor UKey library")
	generate := fs.Bool("gen", false, "generate a new key pair in the slot (invalidates accounts already bound to that slot)")
	user := fs.String("user", "", "print a CREATE USER statement for this account")
	host := fs.String("host", "%", "host of the account printed with -user")
	pinStdin := fs.Bool("pin-stdin", false, "read the PIN from stdin instead of the terminal")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *serial == "" {
		return fmt.Errorf("-serial is required")
	}
	if *keyIndex > 0xffff {
		return fmt.Errorf("-key-index must be between 0 and 65535")
	}
	// The CA is configured as an explicit file path
	// (security.sm-crypto.ukey-auth.sm2-ca-cert), so it is passed as two explicit
	// file paths here as well.
	if *caCert == "" || *caKey == "" {
		return fmt.Errorf("both -ca-cert <pem> and -ca-key <pem> are required")
	}
	caKeyPath, caCertPath := *caKey, *caCert
	if *libraryPath == "" {
		return fmt.Errorf("-library-path must not be empty")
	}
	if err := sdfapi.LoadUSBKeyLibrary(*libraryPath); err != nil {
		return err
	}

	handle, err := sdfapi.UKeyOpenBySerial(*serial)
	if err != nil {
		return err
	}
	defer func() { _ = sdfapi.UKeyCloseDevice(handle) }()

	pin, err := readPIN(*pinStdin)
	if err != nil {
		return err
	}
	defer sdfapi.ZeroBytes(pin)

	hUser, _, err := sdfapi.UKeyLogin(handle, sdfapi.UKeyPINTypeUser, pin)
	if err != nil {
		return fmt.Errorf("UKey login failed: %w", err)
	}
	defer func() { _ = sdfapi.UKeyLogout(handle, hUser) }()

	index := uint32(*keyIndex)
	if *generate {
		if _, err := sdfapi.UKeyGenECCKeypair(handle, index); err != nil {
			return err
		}
	}
	pubXY, err := sdfapi.UKeyExportECCPublicKeyXY(handle, index)
	if err != nil {
		return err
	}

	binding, certDER, err := buildBinding(handle, *serial, index, pubXY, caKeyPath, caCertPath, *certOut)
	if err != nil {
		return err
	}
	// The self-check is a challenge-response with this tool as the verifier,
	// so the challenge comes from the host RNG, not the device.
	challenge := make([]byte, 32)
	if _, err := rand.Read(challenge); err != nil {
		return fmt.Errorf("generate self-check challenge: %w", err)
	}
	signature, err := sdfapi.UKeyECCSign(handle, index, challenge)
	if err != nil {
		return err
	}
	if err := ukeyauth.VerifyCertSignature(binding, certDER, challenge, signature); err != nil {
		return fmt.Errorf("self-check of the exported key failed, refusing to print the binding: %w", err)
	}

	fmt.Printf("binding: %s\n", binding)
	fmt.Printf("container: %s\n", ukeyauth.CertContainerName(index))
	if *user == "" {
		return nil
	}
	// The binding embeds the device-reported serial number, which is
	// untrusted input: build the statements with the standard SQL escaper so
	// a hostile serial cannot inject SQL when an administrator copies the
	// printed statement.
	createStmt, err := accountSQL("CREATE", *user, *host, binding)
	if err != nil {
		return err
	}
	alterStmt, err := accountSQL("ALTER", *user, *host, binding)
	if err != nil {
		return err
	}
	fmt.Printf("\n%s;\n", createStmt)
	fmt.Printf("-- or, for an existing account:\n")
	fmt.Printf("%s;\n", alterStmt)
	return nil
}

// accountSQL builds "<verb> USER '<user>'@'<host>' IDENTIFIED WITH ... AS
// '<binding>'" with every interpolated value escaped by sqlescape.
func accountSQL(verb, user, host, binding string) (string, error) {
	return sqlescape.EscapeSQL(
		verb+" USER %?@%? IDENTIFIED WITH %? AS %?",
		user, host, ukeyauth.PluginName, binding)
}

// buildBinding issues a device certificate for pubXY, writes it into the UKey
// container and returns the binding that pins the certificate fingerprint. The
// issued certificate is also returned so the caller can self-check the key.
func buildBinding(handle unsafe.Pointer, serial string, index uint32, pubXY []byte, caKeyPath, caCertPath, certOut string) (string, []byte, error) {
	certDER, err := ukeyauth.IssueDeviceCert(caKeyPath, caCertPath, serial, index, pubXY)
	if err != nil {
		return "", nil, err
	}
	container := ukeyauth.CertContainerName(index)
	if err := sdfapi.UKeyContainerWriteECCCert(handle, sdfapi.UKeyCertSign, container, certDER); err != nil {
		return "", nil, fmt.Errorf("write certificate to UKey container %q: %w", container, err)
	}
	stored, err := sdfapi.UKeyContainerRead(handle, sdfapi.UKeyCertSign, container)
	if err != nil {
		return "", nil, fmt.Errorf("read back certificate from UKey container %q: %w", container, err)
	}
	if !bytes.Equal(stored, certDER) {
		return "", nil, fmt.Errorf("certificate read back from UKey container %q differs from the issued one", container)
	}
	if certOut != "" {
		pemBytes := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certDER})
		if err := os.WriteFile(certOut, pemBytes, 0o644); err != nil {
			return "", nil, fmt.Errorf("write %s: %w", certOut, err)
		}
	}
	binding, err := ukeyauth.FormatBinding(serial, index, ukeyauth.CertFingerprint(certDER))
	if err != nil {
		return "", nil, err
	}
	return binding, certDER, nil
}

func readPIN(fromStdin bool) ([]byte, error) {
	if fromStdin {
		pin, err := io.ReadAll(io.LimitReader(os.Stdin, 1024))
		if err != nil {
			return nil, err
		}
		return bytes.TrimRight(pin, "\r\n"), nil
	}
	if !term.IsTerminal(int(os.Stdin.Fd())) {
		return nil, fmt.Errorf("stdin is not a terminal; use -pin-stdin to pipe the PIN")
	}
	fmt.Fprint(os.Stderr, "UKey PIN: ")
	pin, err := term.ReadPassword(int(os.Stdin.Fd()))
	fmt.Fprintln(os.Stderr)
	return pin, err
}

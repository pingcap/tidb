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

// tidb-ukey manages server-side UKey credentials. `tidb-ukey enroll` issues a
// device certificate, signed by the cluster CA, for a UKey attached to the
// server and prints the authentication string to store in mysql.user.
//
// The enrollment credential is a PKCS#10 certification request signed on the
// UKey itself: `enroll` runs the whole local flow, while `csr`, `sign-csr` and
// `install-cert` split it for an external CA (CSR issued on the server,
// certificate signed elsewhere, certificate installed back on the UKey).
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
  tidb-ukey csr -serial <serial> -key-index <slot> -csr-out <pem> [flags]
  tidb-ukey sign-csr -csr-in <pem> -ca-cert <pem> -ca-key <pem> -cert-out <pem>
  tidb-ukey install-cert -serial <serial> -key-index <slot> -cert-in <pem> -ca-cert <pem> [flags]

init-ca generates the SM2 root CA: an SM2 key pair written as a PKCS#8 PEM
private key (0600) and a self-signed CA certificate (PEM). Move the key file
offline afterwards; TiDB only needs the certificate, configured in
security.sm-crypto.ukey-auth.sm2-ca-cert.

enroll is the all-in-one local flow: it builds a PKCS#10 request for one key
slot and has the UKey sign it, signs the request with the SM2 CA, writes the
certificate into the UKey container and prints the binding to use in
  CREATE USER ... IDENTIFIED WITH 'tidb_server_side_ukey_sm2' AS '<binding>';

csr writes the PKCS#10 request signed by the UKey to a file, for a CA that
runs elsewhere. sign-csr signs such a request with a local CA. install-cert
verifies an externally issued certificate against the UKey key slot and the
given CA, then writes it into the UKey container.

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
	case "csr":
		err = csr(os.Args[2:])
	case "sign-csr":
		err = signCSR(os.Args[2:])
	case "install-cert":
		err = installCert(os.Args[2:])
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

// deviceFlags registers the flags shared by the commands that talk to a UKey.
type deviceFlags struct {
	serial      *string
	keyIndex    *uint
	libraryPath *string
	generate    *bool
	pinStdin    *bool
}

func addDeviceFlags(fs *flag.FlagSet, generate bool) *deviceFlags {
	d := &deviceFlags{
		serial:      fs.String("serial", "", "serial number of the UKey to pin"),
		keyIndex:    fs.Uint("key-index", 0, "key slot to pin (0-65535)"),
		libraryPath: fs.String("library-path", "libUSBKEYapi.so", "vendor UKey library"),
		pinStdin:    fs.Bool("pin-stdin", false, "read the PIN from stdin instead of the terminal"),
	}
	if generate {
		d.generate = fs.Bool("gen", false, "generate a new key pair in the slot (invalidates accounts already bound to that slot)")
	}
	return d
}

// validate checks the common flags and opens the device, logging in with the
// PIN. The returned cleanup closes the device session.
func (d *deviceFlags) open() (handle unsafe.Pointer, cleanup func(), err error) {
	if *d.serial == "" {
		return nil, nil, fmt.Errorf("-serial is required")
	}
	if *d.keyIndex > 0xffff {
		return nil, nil, fmt.Errorf("-key-index must be between 0 and 65535")
	}
	if *d.libraryPath == "" {
		return nil, nil, fmt.Errorf("-library-path must not be empty")
	}
	if err := sdfapi.LoadUSBKeyLibrary(*d.libraryPath); err != nil {
		return nil, nil, err
	}
	handle, err = sdfapi.UKeyOpenBySerial(*d.serial)
	if err != nil {
		return nil, nil, err
	}
	pin, err := readPIN(*d.pinStdin)
	if err != nil {
		_ = sdfapi.UKeyCloseDevice(handle)
		return nil, nil, err
	}
	defer sdfapi.ZeroBytes(pin)
	user, _, err := sdfapi.UKeyLogin(handle, sdfapi.UKeyPINTypeUser, pin)
	if err != nil {
		_ = sdfapi.UKeyCloseDevice(handle)
		return nil, nil, fmt.Errorf("UKey login failed: %w", err)
	}
	cleanup = func() {
		_ = sdfapi.UKeyLogout(handle, user)
		_ = sdfapi.UKeyCloseDevice(handle)
	}
	return handle, cleanup, nil
}

// prepareKey generates a key pair when -gen is set and exports the slot's
// public key in the raw X||Y form used by the UKey SDK.
func (d *deviceFlags) prepareKey(handle unsafe.Pointer) (uint32, []byte, error) {
	index := uint32(*d.keyIndex)
	if d.generate != nil && *d.generate {
		if _, err := sdfapi.UKeyGenECCKeypair(handle, index); err != nil {
			return 0, nil, err
		}
	}
	pubXY, err := sdfapi.UKeyExportECCPublicKeyXY(handle, index)
	if err != nil {
		return 0, nil, err
	}
	return index, pubXY, nil
}

func enroll(args []string) error {
	fs := flag.NewFlagSet("enroll", flag.ExitOnError)
	fs.Usage = func() { fmt.Fprint(os.Stderr, usage) }
	dev := addDeviceFlags(fs, true)
	caCert := fs.String("ca-cert", "", "root CA certificate file (PEM, required)")
	caKey := fs.String("ca-key", "", "root CA private key file (PEM, required)")
	certOut := fs.String("cert-out", "", "also write the issued device certificate (PEM) to this file")
	csrOut := fs.String("csr-out", "", "also write the PKCS#10 request signed by the UKey (PEM) to this file")
	user := fs.String("user", "", "print a CREATE USER statement for this account")
	host := fs.String("host", "%", "host of the account printed with -user")
	if err := fs.Parse(args); err != nil {
		return err
	}
	// The CA is configured as an explicit file path
	// (security.sm-crypto.ukey-auth.sm2-ca-cert), so it is passed as two explicit
	// file paths here as well.
	if *caCert == "" || *caKey == "" {
		return fmt.Errorf("both -ca-cert <pem> and -ca-key <pem> are required")
	}
	handle, cleanup, err := dev.open()
	if err != nil {
		return err
	}
	defer cleanup()

	index, pubXY, err := dev.prepareKey(handle)
	if err != nil {
		return err
	}
	csrDER, err := ukeyauth.CreateUKeyCSR(handle, *dev.serial, index, pubXY)
	if err != nil {
		return err
	}
	if *csrOut != "" {
		if err := writePEM(*csrOut, "CERTIFICATE REQUEST", csrDER); err != nil {
			return err
		}
	}
	certDER, err := ukeyauth.SignCSR(csrDER, *caKey, *caCert)
	if err != nil {
		return err
	}
	return installAndPrint(handle, *dev.serial, index, pubXY, certDER, *caCert, *certOut, *user, *host)
}

func csr(args []string) error {
	fs := flag.NewFlagSet("csr", flag.ExitOnError)
	fs.Usage = func() { fmt.Fprint(os.Stderr, usage) }
	dev := addDeviceFlags(fs, true)
	csrOut := fs.String("csr-out", "", "PKCS#10 request signed by the UKey (PEM, required)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *csrOut == "" {
		return fmt.Errorf("-csr-out <pem> is required")
	}
	handle, cleanup, err := dev.open()
	if err != nil {
		return err
	}
	defer cleanup()
	index, pubXY, err := dev.prepareKey(handle)
	if err != nil {
		return err
	}
	csrDER, err := ukeyauth.CreateUKeyCSR(handle, *dev.serial, index, pubXY)
	if err != nil {
		return err
	}
	if err := writePEM(*csrOut, "CERTIFICATE REQUEST", csrDER); err != nil {
		return err
	}
	fmt.Printf("csr: %s\n", *csrOut)
	return nil
}

func signCSR(args []string) error {
	fs := flag.NewFlagSet("sign-csr", flag.ExitOnError)
	fs.Usage = func() { fmt.Fprint(os.Stderr, usage) }
	csrIn := fs.String("csr-in", "", "PKCS#10 request signed by the UKey (PEM, required)")
	caCert := fs.String("ca-cert", "", "root CA certificate file (PEM, required)")
	caKey := fs.String("ca-key", "", "root CA private key file (PEM, required)")
	certOut := fs.String("cert-out", "", "device certificate file to create (PEM, required)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *csrIn == "" || *caCert == "" || *caKey == "" || *certOut == "" {
		return fmt.Errorf("-csr-in, -ca-cert, -ca-key and -cert-out are required")
	}
	csrDER, err := readPEM(*csrIn, "CERTIFICATE REQUEST")
	if err != nil {
		return err
	}
	certDER, err := ukeyauth.SignCSR(csrDER, *caKey, *caCert)
	if err != nil {
		return err
	}
	if err := writePEM(*certOut, "CERTIFICATE", certDER); err != nil {
		return err
	}
	fmt.Printf("certificate: %s\n", *certOut)
	return nil
}

func installCert(args []string) error {
	fs := flag.NewFlagSet("install-cert", flag.ExitOnError)
	fs.Usage = func() { fmt.Fprint(os.Stderr, usage) }
	dev := addDeviceFlags(fs, false)
	certIn := fs.String("cert-in", "", "device certificate issued for the slot (PEM, required)")
	caCert := fs.String("ca-cert", "", "CA certificate to verify certificate against (PEM, required)")
	certOut := fs.String("cert-out", "", "also copy the installed device certificate (PEM) to this file")
	user := fs.String("user", "", "print a CREATE USER statement for this account")
	host := fs.String("host", "%", "host of the account printed with -user")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *certIn == "" || *caCert == "" {
		return fmt.Errorf("both -cert-in <pem> and -ca-cert <pem> are required")
	}
	certDER, err := readPEM(*certIn, "CERTIFICATE")
	if err != nil {
		return err
	}
	handle, cleanup, err := dev.open()
	if err != nil {
		return err
	}
	defer cleanup()
	index, pubXY, err := dev.prepareKey(handle)
	if err != nil {
		return err
	}
	return installAndPrint(handle, *dev.serial, index, pubXY, certDER, *caCert, *certOut, *user, *host)
}

// installAndPrint writes the certificate into the container, self-checks the
// key with a challenge-response, prints the binding and, when asked, a CREATE
// USER statement.
func installAndPrint(handle unsafe.Pointer, serial string, index uint32, pubXY, certDER []byte, rootCert, certOut, user, host string) error {
	binding, err := ukeyauth.InstallDeviceCert(handle, serial, index, pubXY, certDER, rootCert)
	if err != nil {
		return err
	}
	// The self-check is a challenge-response with this tool as the verifier,
	// so the challenge comes from the host RNG, not the device.
	challenge := make([]byte, 32)
	if _, err := rand.Read(challenge); err != nil {
		return fmt.Errorf("generate self-check challenge: %w", err)
	}
	// P1 bare signature: the UKey signs the raw challenge as the SM2 e-value.
	signature, err := sdfapi.UKeyECCSign(handle, index, challenge)
	if err != nil {
		return err
	}
	if err := ukeyauth.VerifyCertSignature(binding, certDER, challenge, signature); err != nil {
		return fmt.Errorf("self-check of the exported key failed, refusing to print the binding: %w", err)
	}
	if certOut != "" {
		if err := writePEM(certOut, "CERTIFICATE", certDER); err != nil {
			return err
		}
	}

	fmt.Printf("binding: %s\n", binding)
	fmt.Printf("container: %s\n", ukeyauth.CertContainerName(index))
	if user == "" {
		return nil
	}
	// The binding embeds the device-reported serial number, which is
	// untrusted input: build the statements with the standard SQL escaper so
	// a hostile serial cannot inject SQL when an administrator copies the
	// printed statement.
	createStmt, err := accountSQL("CREATE", user, host, binding)
	if err != nil {
		return err
	}
	alterStmt, err := accountSQL("ALTER", user, host, binding)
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

func readPEM(path, blockType string) ([]byte, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	block, _ := pem.Decode(data)
	if block == nil {
		return nil, fmt.Errorf("%s is not PEM encoded", path)
	}
	if block.Type != blockType {
		return nil, fmt.Errorf("%s contains a %q block, want %q", path, block.Type, blockType)
	}
	return block.Bytes, nil
}

func writePEM(path, blockType string, der []byte) error {
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: blockType, Bytes: der})
	if pemBytes == nil {
		return fmt.Errorf("encode %s", path)
	}
	if err := os.WriteFile(path, pemBytes, 0o644); err != nil {
		return fmt.Errorf("write %s: %w", path, err)
	}
	return nil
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

//go:build linux && arm64 && cgo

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

package sdfapi

/*
#cgo CFLAGS: -I ${SRCDIR}/include/
#cgo LDFLAGS: -ldl
#include "pkdb_usbkey_runtime_loader.h"
#include <stdlib.h>
*/
import "C"

import (
	"bytes"
	"fmt"
	"strings"
	"sync"
	"unsafe"
)

// UKey vendor constants, from include/fm_sic_pub.h. PIN types are the user
// kinds CPC_USER_ADMIN / CPC_USER_OPER; container flags are FM_CERT_ENC /
// FM_CERT_SIGN; container types are FM_CONT_RSA (1) / FM_CONT_ECC (2).
const (
	UKeyAlgSM2       uint32 = 3
	UKeyPINTypeAdmin uint32 = 1
	UKeyPINTypeUser  uint32 = 2

	UKeyCertEnc  uint32 = 1
	UKeyCertSign uint32 = 2

	// Container types returned by FM_SIC_ContainerInfo; values are FM_CONT_RSA
	// and FM_CONT_ECC from include/fm_sic_pub.h.
	UKeyContainerTypeRSA uint32 = 1
	UKeyContainerTypeECC uint32 = 2

	ukeySerialRecordSize = 18
	ukeyMaxSerials       = 64

	// ukeyEnumTypeSerials is the u32EnumType argument FM_SIC_EnumDevice
	// expects when enumerating serial numbers. The official header names the
	// parameter but defines no values, and this vendor library does not export
	// FM_SIC_EnumDeviceSerialNum; 64 is the value observed working on the
	// real device.
	ukeyEnumTypeSerials = 64
)

var ukeyLibraryState struct {
	sync.Mutex
	loaded bool
	path   string
}

// LoadUSBKeyLibrary resolves the vendor UKey API on first use. It does not
// open a device. Empty paths use the system loader's search path. A successful
// load is kept for the lifetime of the process; changing the path requires a
// restart. Failed loads are cleaned up and may be retried.
func LoadUSBKeyLibrary(path string) error {
	if path == "" {
		path = "libUSBKEYapi.so"
	}
	if strings.ContainsRune(path, '\x00') {
		return fmt.Errorf("UKey library path must not contain NUL bytes")
	}
	ukeyLibraryState.Lock()
	defer ukeyLibraryState.Unlock()
	if ukeyLibraryState.loaded {
		if ukeyLibraryState.path != path {
			return fmt.Errorf("UKey library is already loaded; changing the library path requires a restart")
		}
		return nil
	}
	cPath := C.CString(path)
	defer C.free(unsafe.Pointer(cPath))
	var message [1024]C.char
	if C.pkdb_usbkey_load(cPath, &message[0], C.size_t(len(message))) != 0 {
		return fmt.Errorf("UKey: %s", C.GoString(&message[0]))
	}
	ukeyLibraryState.loaded = true
	ukeyLibraryState.path = path
	return nil
}

// UKeyError carries the vendor return code and its localized description.
type UKeyError struct {
	Op      string
	Code    uint32
	Message string
}

func (e *UKeyError) Error() string {
	if e.Message == "" {
		return fmt.Sprintf("UKey %s failed with code 0x%08X", e.Op, e.Code)
	}
	return fmt.Sprintf("UKey %s failed with code 0x%08X: %s", e.Op, e.Code, e.Message)
}

func ukeyError(op string, code uint32) error {
	return &UKeyError{Op: op, Code: code, Message: ukeyErrorInfo(code)}
}

func ukeyErrorInfo(code uint32) string {
	var size C.uint32_t = 512
	buf := make([]byte, int(size))
	if C.pkdb_FM_SIC_GetErrInfo(1, C.uint32_t(code), &size, (*C.char)(unsafe.Pointer(&buf[0]))) != 0 {
		return ""
	}
	if int(size) < len(buf) {
		buf = buf[:size]
	}
	return strings.TrimRight(string(buf), "\x00")
}

// UKeyEnumSerials returns the serial numbers of all currently inserted UKeys.
func UKeyEnumSerials() ([]string, error) {
	buf := make([]byte, ukeyMaxSerials*ukeySerialRecordSize*2)
	size := C.uint32_t(len(buf))
	rv := C.pkdb_FM_SIC_EnumDevice(C.uint32_t(ukeyEnumTypeSerials), (*C.uchar)(unsafe.Pointer(&buf[0])), &size)
	if rv != 0 {
		return nil, ukeyError("FM_SIC_EnumDevice", uint32(rv))
	}
	if int(size) > len(buf) {
		return nil, fmt.Errorf("UKey FM_SIC_EnumDevice returned invalid length %d", size)
	}
	data := buf[:int(size)]

	// The vendor serial list is a byte buffer. Depending on the device family
	// it contains either NUL-separated strings or fixed 18-byte records.
	var serials []string
	for _, part := range bytes.Split(data, []byte{0}) {
		if s := strings.TrimSpace(string(part)); s != "" {
			serials = append(serials, s)
		}
	}
	if len(serials) == 0 && len(data) > 0 {
		for offset := 0; offset+ukeySerialRecordSize <= len(data); offset += ukeySerialRecordSize {
			s := strings.TrimRight(string(data[offset:offset+ukeySerialRecordSize]), "\x00")
			if s = strings.TrimSpace(s); s != "" {
				serials = append(serials, s)
			}
		}
	}
	return serials, nil
}

// UKeyOpenBySerial opens the UKey with the given serial number. u32Type and
// u8DevIndex follow FM_SIC_OpenBySerial in fm_sic_pub.h; 0/0 selects the
// first device reporting the serial.
func UKeyOpenBySerial(serial string) (unsafe.Pointer, error) {
	cSerial := C.CString(serial)
	defer C.free(unsafe.Pointer(cSerial))
	var handle unsafe.Pointer
	rv := C.pkdb_FM_SIC_OpenBySerial(cSerial, 0, 0, &handle)
	if rv != 0 {
		return nil, ukeyError("FM_SIC_OpenBySerial", uint32(rv))
	}
	if handle == nil {
		return nil, fmt.Errorf("UKey FM_SIC_OpenBySerial returned a nil handle")
	}
	return handle, nil
}

// UKeyOpenDevice opens the first available UKey without selecting a serial.
func UKeyOpenDevice() (unsafe.Pointer, error) {
	id := make([]byte, 32)
	var handle unsafe.Pointer
	rv := C.pkdb_FM_SIC_OpenDevice((*C.uchar)(unsafe.Pointer(&id[0])), 0, 0, &handle)
	if rv != 0 {
		return nil, ukeyError("FM_SIC_OpenDevice", uint32(rv))
	}
	if handle == nil {
		return nil, fmt.Errorf("UKey FM_SIC_OpenDevice returned a nil handle")
	}
	return handle, nil
}

// UKeyCloseDevice closes a UKey handle.
func UKeyCloseDevice(handle unsafe.Pointer) error {
	if handle == nil {
		return nil
	}
	if rv := C.pkdb_FM_SIC_CloseDevice(handle); rv != 0 {
		return ukeyError("FM_SIC_CloseDevice", uint32(rv))
	}
	return nil
}

// UKeyGenRandom asks the UKey to generate random bytes.
func UKeyGenRandom(handle unsafe.Pointer, length int) ([]byte, error) {
	if length <= 0 {
		return nil, fmt.Errorf("UKey random length must be positive")
	}
	buf := make([]byte, length)
	if rv := C.pkdb_FM_SIC_GenRandom(handle, C.uint32_t(length), (*C.uchar)(unsafe.Pointer(&buf[0]))); rv != 0 {
		return nil, ukeyError("FM_SIC_GenRandom", uint32(rv))
	}
	return buf, nil
}

// UKeyLogin unlocks the UKey with a PIN, following FM_SIC_USER_Login in
// fm_sic_pub.h. It returns the FM_HUSER handle for UKeyLogout and the
// remaining retry count.
func UKeyLogin(handle unsafe.Pointer, pinType uint32, pin []byte) (unsafe.Pointer, uint32, error) {
	if len(pin) == 0 {
		return nil, 0, fmt.Errorf("UKey PIN must not be empty")
	}
	var user unsafe.Pointer
	var retry C.uint32_t
	rv := C.pkdb_FM_SIC_USER_Login(handle, C.uint32_t(pinType),
		(*C.uchar)(unsafe.Pointer(&pin[0])), C.uint32_t(len(pin)), &user, &retry)
	if rv != 0 {
		return nil, uint32(retry), ukeyError("FM_SIC_USER_Login", uint32(rv))
	}
	return user, uint32(retry), nil
}

// UKeyLogout logs out the user handle returned by UKeyLogin, following
// FM_SIC_USER_Logout in fm_sic_pub.h.
func UKeyLogout(handle, user unsafe.Pointer) error {
	if handle == nil || user == nil {
		return nil
	}
	if rv := C.pkdb_FM_SIC_USER_Logout(handle, user); rv != 0 {
		return ukeyError("FM_SIC_USER_Logout", uint32(rv))
	}
	return nil
}

// UKeyECCPublicKeyLen is the length of an SM2 public key in X||Y form: the
// 32-byte X coordinate followed by the 32-byte Y coordinate.
const UKeyECCPublicKeyLen = 64

// UKeyGenECCKeypair generates a new SM2 key pair inside the UKey at keyIndex,
// overwriting any key already stored there.
func UKeyGenECCKeypair(handle unsafe.Pointer, keyIndex uint32) (uint32, error) {
	index := C.uint32_t(keyIndex)
	rv := C.pkdb_FM_SIC_GenECCKeypair(handle, C.uint32_t(UKeyAlgSM2), &index, nil, nil)
	if rv != 0 {
		return 0, ukeyError("FM_SIC_GenECCKeypair", uint32(rv))
	}
	return uint32(index), nil
}

// ukeyECCBitsFieldLen is the length of the modulus-bit-length field at the
// start of the vendor's FM_ECC_PublicKey.
const ukeyECCBitsFieldLen = 4

// ukeyECCPublicKeyStructLen is the size of the vendor's FM_ECC_PublicKey
// structure: an FM_U32 bits field followed by x[FM_ECC_MAX_LEN] and
// y[FM_ECC_MAX_LEN], where FM_ECC_MAX_LEN is 32 for a 256-bit SM2 key.
const ukeyECCPublicKeyStructLen = ukeyECCBitsFieldLen + UKeyECCPublicKeyLen

// UKeyExportECCPublicKey exports only the public half of the key pair. The
// vendor library requires the device to be unlocked first (UKeyLogin). The
// returned buffer is an FM_ECC_PublicKey: a 4-byte modulus-bit-length field,
// then the 32-byte X and 32-byte Y coordinates.
func UKeyExportECCPublicKey(handle unsafe.Pointer, keyIndex uint32) ([]byte, error) {
	pub := make([]byte, ukeyECCPublicKeyStructLen)
	if rv := C.pkdb_FM_SIC_ExportECCKeypair(handle, C.uint32_t(keyIndex), unsafe.Pointer(&pub[0]), nil); rv != 0 {
		return nil, ukeyError("FM_SIC_ExportECCKeypair", uint32(rv))
	}
	return pub, nil
}

// UKeyExportECCPublicKeyXY exports the SM2 public key stored at keyIndex as
// X||Y (X coordinate then Y coordinate), skipping the bits field of
// FM_ECC_PublicKey.
func UKeyExportECCPublicKeyXY(handle unsafe.Pointer, keyIndex uint32) ([]byte, error) {
	raw, err := UKeyExportECCPublicKey(handle, keyIndex)
	if err != nil {
		return nil, err
	}
	if len(raw) < ukeyECCPublicKeyStructLen {
		return nil, fmt.Errorf("UKey FM_SIC_ExportECCKeypair returned %d bytes", len(raw))
	}
	return raw[ukeyECCBitsFieldLen:ukeyECCPublicKeyStructLen], nil
}

// UKeyECCSign performs the bare SM2 signature of the UKey login protocol,
// the operation the design docs call "P1" for short. P1 strictly means
// PKCS#1, an RSA signature encoding; SM2 is not RSA, so the object that
// replaces PKCS#1 here is the SM2WithSM3 signature algorithm (GB/T 32918)
// with a bare r||s value and no padding (see smx509.SM2WithSM3 in the
// ukeyauth package). Calling it P1 is only the usual shorthand for that SM2
// internal signature.
//
// The vendor SDF SDF_InternalSign_ECC / FM_SIC_ECCSign operation treats data
// as the already-computed e-value and does not hash it or prepend the SM2
// user ID, so the device certificate is not part of what is signed and
// travels outside the signature as the message's attached value. The returned
// signature is r||s followed by padding.
func UKeyECCSign(handle unsafe.Pointer, keyIndex uint32, data []byte) ([]byte, error) {
	if len(data) == 0 {
		return nil, fmt.Errorf("UKey sign input must not be empty")
	}
	// ECCSignature is 64 bytes on this SDK; leave room for vendor padding.
	signature := make([]byte, 128)
	rv := C.pkdb_FM_SIC_ECCSign(handle, C.uint32_t(UKeyAlgSM2), C.uint32_t(keyIndex),
		(*C.uchar)(unsafe.Pointer(&data[0])), C.uint32_t(len(data)), nil, unsafe.Pointer(&signature[0]))
	if rv != 0 {
		return nil, ukeyError("FM_SIC_ECCSign", uint32(rv))
	}
	return signature, nil
}

// UKeyECCVerify verifies a signature using the public half of the internal key.
func UKeyECCVerify(handle unsafe.Pointer, keyIndex uint32, data, signature []byte) error {
	if len(data) == 0 || len(signature) == 0 {
		return fmt.Errorf("UKey verify input must not be empty")
	}
	rv := C.pkdb_FM_SIC_ECCVerify(handle, C.uint32_t(UKeyAlgSM2), C.uint32_t(keyIndex), nil,
		(*C.uchar)(unsafe.Pointer(&data[0])), C.uint32_t(len(data)), unsafe.Pointer(&signature[0]))
	if rv != 0 {
		return ukeyError("FM_SIC_ECCVerify", uint32(rv))
	}
	return nil
}

// ukeyMaxContainerDataLen mirrors MAX_CERTDATA_LEN in the vendor headers.
const ukeyMaxContainerDataLen = 3 * 1024

func ukeyContainerName(name string) (*C.char, error) {
	if name == "" {
		return nil, fmt.Errorf("UKey container name must not be empty")
	}
	if strings.ContainsRune(name, '\x00') {
		return nil, fmt.Errorf("UKey container name must not contain NUL bytes")
	}
	return C.CString(name), nil
}

// UKeyContainerWriteECCCert stores an SM2 certificate in a UKey container.
// The device must be unlocked first. flag selects the certificate slot:
// UKeyCertEnc for the encryption certificate or UKeyCertSign for the signing
// one.
func UKeyContainerWriteECCCert(handle unsafe.Pointer, flag uint32, name string, cert []byte) error {
	if len(cert) == 0 {
		return fmt.Errorf("UKey certificate must not be empty")
	}
	if len(cert) > ukeyMaxContainerDataLen {
		return fmt.Errorf("UKey certificate length %d exceeds the %d byte container limit", len(cert), ukeyMaxContainerDataLen)
	}
	cName, err := ukeyContainerName(name)
	if err != nil {
		return err
	}
	defer C.free(unsafe.Pointer(cName))
	rv := C.pkdb_FM_SIC_ContainerWriteECCCert(handle, C.uint32_t(flag), cName,
		(*C.uchar)(unsafe.Pointer(&cert[0])), C.uint32_t(len(cert)))
	if rv != 0 {
		return ukeyError("FM_SIC_ContainerWriteECCCert", uint32(rv))
	}
	return nil
}

// UKeyContainerRead reads a certificate container back. flag must match the
// value used when the container was written.
func UKeyContainerRead(handle unsafe.Pointer, flag uint32, name string) ([]byte, error) {
	cName, err := ukeyContainerName(name)
	if err != nil {
		return nil, err
	}
	defer C.free(unsafe.Pointer(cName))
	buf := make([]byte, ukeyMaxContainerDataLen)
	size := C.uint32_t(len(buf))
	if rv := C.pkdb_FM_SIC_ContainerRead(handle, C.uint32_t(flag), cName,
		(*C.uchar)(unsafe.Pointer(&buf[0])), &size); rv != 0 {
		return nil, ukeyError("FM_SIC_ContainerRead", uint32(rv))
	}
	if int(size) > len(buf) {
		return nil, fmt.Errorf("UKey FM_SIC_ContainerRead returned invalid length %d", size)
	}
	return buf[:int(size)], nil
}

// UKeyContainerDelete removes a container from the UKey.
func UKeyContainerDelete(handle unsafe.Pointer, name string) error {
	cName, err := ukeyContainerName(name)
	if err != nil {
		return err
	}
	defer C.free(unsafe.Pointer(cName))
	if rv := C.pkdb_FM_SIC_ContainerDelete(handle, cName); rv != 0 {
		return ukeyError("FM_SIC_ContainerDelete", uint32(rv))
	}
	return nil
}

// UKeyContainerEnum returns the names of all containers on the UKey.
func UKeyContainerEnum(handle unsafe.Pointer) ([]string, error) {
	const bufLen = 4096
	buf := make([]byte, bufLen)
	size := C.uint32_t(bufLen)
	if rv := C.pkdb_FM_SIC_ContainerEnum(handle, (*C.uchar)(unsafe.Pointer(&buf[0])), &size); rv != 0 {
		return nil, ukeyError("FM_SIC_ContainerEnum", uint32(rv))
	}
	if int(size) > bufLen {
		return nil, fmt.Errorf("UKey FM_SIC_ContainerEnum returned invalid length %d", size)
	}
	var names []string
	for _, part := range bytes.Split(buf[:int(size)], []byte{0}) {
		if s := strings.TrimSpace(string(part)); s != "" {
			names = append(names, s)
		}
	}
	return names, nil
}

// UKeyContainerInfo returns the container type, either UKeyContainerTypeRSA
// or UKeyContainerTypeECC (FM_CONT_RSA / FM_CONT_ECC in include/fm_sic_pub.h).
// Note: on the firmware tested (libUSBKEYapi.so shipping with the FM150+
// UKey) it returns 0xFFFFFFFF with a success code for certificate
// containers, so the type is meaningful only where the device reports it.
func UKeyContainerInfo(handle unsafe.Pointer, name string) (uint32, error) {
	cName, err := ukeyContainerName(name)
	if err != nil {
		return 0, err
	}
	defer C.free(unsafe.Pointer(cName))
	var containerType C.uint32_t
	if rv := C.pkdb_FM_SIC_ContainerInfo(handle, cName, &containerType); rv != 0 {
		return 0, ukeyError("FM_SIC_ContainerInfo", uint32(rv))
	}
	return uint32(containerType), nil
}

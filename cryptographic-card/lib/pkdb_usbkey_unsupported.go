//go:build !linux || !arm64 || !cgo
// +build !linux !arm64 !cgo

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

import (
	"unsafe"
)

// UKey vendor constants, from include/fm_sic_pub.h.
const (
	UKeyAlgSM2       uint32 = 3
	UKeyPINTypeAdmin uint32 = 1
	UKeyPINTypeUser  uint32 = 2

	// UKeyECCPublicKeyLen is the length of an SM2 public key in X||Y form.
	UKeyECCPublicKeyLen = 64

	// UKeyCertEnc and UKeyCertSign select the certificate container written by
	// UKeyContainerWriteECCCert.
	UKeyCertEnc  uint32 = 1
	UKeyCertSign uint32 = 2

	// Container types reported by UKeyContainerInfo; values are FM_CONT_RSA
	// and FM_CONT_ECC from include/fm_sic_pub.h.
	UKeyContainerTypeRSA uint32 = 1
	UKeyContainerTypeECC uint32 = 2
)

// UKeyError carries the vendor return code and its localized description.
type UKeyError struct {
	Op      string
	Code    uint32
	Message string
}

func (e *UKeyError) Error() string { return e.Message }

// LoadUSBKeyLibrary reports that UKey support is unavailable on this platform.
func LoadUSBKeyLibrary(string) error { return errUnsupportedPlatform }

// UKeyEnumSerials reports that UKey support is unavailable on this platform.
func UKeyEnumSerials() ([]string, error) { return nil, errUnsupportedPlatform }

// UKeyOpenBySerial reports that UKey support is unavailable on this platform.
func UKeyOpenBySerial(string) (unsafe.Pointer, error) { return nil, errUnsupportedPlatform }

// UKeyOpenDevice reports that UKey support is unavailable on this platform.
func UKeyOpenDevice() (unsafe.Pointer, error) { return nil, errUnsupportedPlatform }

// UKeyCloseDevice reports that UKey support is unavailable on this platform.
func UKeyCloseDevice(unsafe.Pointer) error { return errUnsupportedPlatform }

// UKeyDevType reports that UKey support is unavailable on this platform.
func UKeyDevType(unsafe.Pointer) (uint32, error) { return 0, errUnsupportedPlatform }

// UKeyGenRandom reports that UKey support is unavailable on this platform.
func UKeyGenRandom(unsafe.Pointer, int) ([]byte, error) { return nil, errUnsupportedPlatform }

// UKeyLogin reports that UKey support is unavailable on this platform.
func UKeyLogin(unsafe.Pointer, uint32, []byte) (unsafe.Pointer, uint32, error) {
	return nil, 0, errUnsupportedPlatform
}

// UKeyLogout reports that UKey support is unavailable on this platform.
func UKeyLogout(_, _ unsafe.Pointer) error { return errUnsupportedPlatform }

// UKeyGenECCKeypair reports that UKey support is unavailable on this platform.
func UKeyGenECCKeypair(unsafe.Pointer, uint32) (uint32, error) { return 0, errUnsupportedPlatform }

// UKeyExportECCPublicKey reports that UKey support is unavailable on this platform.
func UKeyExportECCPublicKey(unsafe.Pointer, uint32) ([]byte, error) {
	return nil, errUnsupportedPlatform
}

// UKeyExportECCPublicKeyXY reports that UKey support is unavailable on this platform.
func UKeyExportECCPublicKeyXY(unsafe.Pointer, uint32) ([]byte, error) {
	return nil, errUnsupportedPlatform
}

// UKeyECCSign reports that UKey support is unavailable on this platform.
func UKeyECCSign(unsafe.Pointer, uint32, []byte) ([]byte, error) {
	return nil, errUnsupportedPlatform
}

// UKeyECCVerify reports that UKey support is unavailable on this platform.
func UKeyECCVerify(unsafe.Pointer, uint32, []byte, []byte) error { return errUnsupportedPlatform }

// UKeyContainerWriteECCCert reports that UKey support is unavailable on this platform.
func UKeyContainerWriteECCCert(unsafe.Pointer, uint32, string, []byte) error {
	return errUnsupportedPlatform
}

// UKeyContainerRead reports that UKey support is unavailable on this platform.
func UKeyContainerRead(unsafe.Pointer, uint32, string) ([]byte, error) {
	return nil, errUnsupportedPlatform
}

// UKeyContainerDelete reports that UKey support is unavailable on this platform.
func UKeyContainerDelete(unsafe.Pointer, string) error { return errUnsupportedPlatform }

// UKeyContainerEnum reports that UKey support is unavailable on this platform.
func UKeyContainerEnum(unsafe.Pointer) ([]string, error) { return nil, errUnsupportedPlatform }

// UKeyContainerInfo reports that UKey support is unavailable on this platform.
func UKeyContainerInfo(unsafe.Pointer, string) (uint32, error) { return 0, errUnsupportedPlatform }

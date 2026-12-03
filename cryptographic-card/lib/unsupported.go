//go:build !linux || !arm64 || !cgo
// +build !linux !arm64 !cgo

package sdfapi

//revive:disable

import (
	"errors"
	"unsafe"
)

var errUnsupportedPlatform = errors.New("cryptographic-card is only supported on linux/arm64 with cgo enabled")

var (
	MAENCRLEN       = 136
	SDFSM2SIGN uint = 0
	SDFSM2CRYP uint = 0
	GDBRSANUM  uint = 383

	FM_ALG_SM1 uint = 0
	FM_ALG_SM4 uint = 0

	FM_ALGMODE_ECB uint = 0
	FM_ALGMODE_CBC uint = 0
	FM_ALGMODE_CFB uint = 0
	FM_ALGMODE_OFB uint = 0
	FM_ALGMODE_CTR uint = 0

	// from FM_HKEY_FROM_HOST; void * cannot cast to uint
	FM_USE_IMPORT_KEY uint = 0x02ffffff
)

type GoECCCipher struct {
	X string
	Y string
	M string
	L int
	C string
}

func OpenSDFDev() (unsafe.Pointer, error) { return nil, errUnsupportedPlatform }
func CloseSDFDev(unsafe.Pointer) error    { return errUnsupportedPlatform }

func OpenSDFSession(unsafe.Pointer) (unsafe.Pointer, error) { return nil, errUnsupportedPlatform }
func CloseSDFSession(unsafe.Pointer) error                  { return errUnsupportedPlatform }

func GetkeyAccess(unsafe.Pointer, uint, string) error        { return errUnsupportedPlatform }
func ReleasekeyAccess(unsafe.Pointer, uint) error            { return errUnsupportedPlatform }
func InitSM3Hash(unsafe.Pointer, uint, string, string) error { return errUnsupportedPlatform }
func UpdateSM3HASH(unsafe.Pointer, string) error             { return errUnsupportedPlatform }
func FinalSM3HASH(unsafe.Pointer) (string, error)            { return "", errUnsupportedPlatform }
func SDFRandom(unsafe.Pointer, uint) (string, error)         { return "", errUnsupportedPlatform }

func SDFExternalSignECC(unsafe.Pointer, uint, string, string) (string, error) {
	return "", errUnsupportedPlatform
}

func SDFExternalVerifyECC(unsafe.Pointer, uint, string, string, string) error {
	return errUnsupportedPlatform
}

func GenrateECCKey(unsafe.Pointer, uint, uint) (string, string, error) {
	return "", "", errUnsupportedPlatform
}

func SDFExternalEncryptECC(unsafe.Pointer, uint, string, string) (string, error) {
	return "", errUnsupportedPlatform
}

func SDFExternalDecryptECC(unsafe.Pointer, uint, string, string) (string, error) {
	return "", errUnsupportedPlatform
}

func SDFInternalDecryptECC(unsafe.Pointer, uint, string, string) (string, error) {
	return "", errUnsupportedPlatform
}

func SDFInternalEncryptECC(unsafe.Pointer, uint, string, string) (string, error) {
	return "", errUnsupportedPlatform
}

func OpenCpCDev() (unsafe.Pointer, error) { return nil, errUnsupportedPlatform }
func CloseCpCDev(unsafe.Pointer) error    { return errUnsupportedPlatform }

func FMCPCEncrypt(unsafe.Pointer, uint, uint, uint, string, []byte, string) (string, error) {
	return "", errUnsupportedPlatform
}

func FMCPCDecrypt(unsafe.Pointer, uint, uint, uint, string, []byte, string) (string, error) {
	return "", errUnsupportedPlatform
}

func FMCPCSM4Encrypt(unsafe.Pointer, uint, uint, []byte, []byte) ([]byte, error) {
	return nil, errUnsupportedPlatform
}

func FMCPCSM4Decrypt(unsafe.Pointer, uint, uint, []byte, []byte) ([]byte, error) {
	return nil, errUnsupportedPlatform
}

func FMCPCExportKey(unsafe.Pointer, uint) (string, error) { return "", errUnsupportedPlatform }

func FMCPCReadFileAtRoot(unsafe.Pointer, string, int) ([]byte, error) {
	return nil, errUnsupportedPlatform
}

func FMCPCWriteFileAtRoot(unsafe.Pointer, string, []byte) error { return errUnsupportedPlatform }
func FMCPCECCVerify(unsafe.Pointer, []byte, []byte) error       { return errUnsupportedPlatform }

func FMCPCHMACSM3WithKeyIndex(unsafe.Pointer, uint, []byte) ([]byte, error) {
	return nil, errUnsupportedPlatform
}

func FMCPCGenerateKey(unsafe.Pointer, uint, uint) error { return errUnsupportedPlatform }
func FMCPCImportKey(unsafe.Pointer, uint, []byte) error { return errUnsupportedPlatform }
func FMCPCDeleteKey(unsafe.Pointer, uint) error         { return errUnsupportedPlatform }

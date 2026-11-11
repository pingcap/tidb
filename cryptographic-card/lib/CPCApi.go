//go:build linux && arm64 && cgo
// +build linux,arm64,cgo

package sdfapi

//revive:disable

/*
#cgo CFLAGS: -I ${SRCDIR}/include/
#cgo LDFLAGS: -ldl
#include "fm_def.h"
#include "fm_cpc_pub.h"
#include "pkdb_runtime_loader.h"
#include <stddef.h>
#include <stdlib.h>
#include <string.h>
#include <stdbool.h>
#define ROUNDUP 16
unsigned int fm_cpc_open_dev(void** g_hDev) {
	FM_U8 u8DevID = 0;
	FM_U32 g_u32DevType = FM_DEV_TYPE_PCIE_7_0X;
	return  pkdb_FM_CPC_OpenDevice(&u8DevID, g_u32DevType, FM_OPEN_MULTIPROCESS | FM_OPEN_MULTITHREAD , g_hDev);
}

int sdf_encrypt(FM_HANDLE g_hDev,FM_U32 u32KeyID,FM_U32 u32Alg,FM_U32 u32WorkMode,char *input, int input_len,
	void **output,int *out_len,char *uk,int uk_len,char *au8I, int au8I_len) {
	unsigned char* encrypt_input = NULL;
	bool need_free = false;
	unsigned int modfiy_len = input_len/ROUNDUP;
	if (input_len%ROUNDUP > 0) {
		++modfiy_len;
		modfiy_len = modfiy_len*ROUNDUP;
		unsigned char* modfiy_input = (unsigned char*) malloc(modfiy_len*sizeof(unsigned char));
		if (modfiy_input == NULL)
		{
				return -1;
		}
		memset(modfiy_input,0,modfiy_len);
		memcpy(modfiy_input,input,input_len);
		encrypt_input = modfiy_input;
		need_free = true;
	} else {
		modfiy_len = modfiy_len*ROUNDUP;
		encrypt_input = input;
	}
	(*output) = (unsigned char*) malloc(modfiy_len*sizeof(unsigned char));
	if ((*output) == NULL) {
		if (need_free) {
			free(encrypt_input);
		}
		return -1;
	}
	*out_len = modfiy_len;
	int u32Ret = pkdb_FM_CPC_Encrypt(g_hDev, (FM_HKEY)(FM_UP)u32KeyID, u32Alg, u32WorkMode, encrypt_input,
        modfiy_len, (*output), out_len, uk, uk_len,
        au8I, au8I_len);
	if (need_free) {
		free(encrypt_input);
	}
	if (u32Ret == 0 && (*out_len < 0 || *out_len > modfiy_len)) return -2;
	return u32Ret;
}

int sdf_decrypt(FM_HANDLE g_hDev,FM_U32 u32KeyID,FM_U32 u32Alg,FM_U32 u32WorkMode,char *input, int input_len,
	void **output,int *out_len,char *uk,int uk_len,char *au8I, int au8I_len) {
	unsigned char* decrypt_input = NULL;
	bool need_free = false;
	unsigned int modfiy_len = input_len/ROUNDUP;
	if (input_len%ROUNDUP > 0) {
		++modfiy_len;
		modfiy_len = modfiy_len*ROUNDUP;
		unsigned char* modfiy_input = (unsigned char*) malloc(modfiy_len*sizeof(unsigned char));
		if (modfiy_input == NULL)
		{
				return -1;
		}
		memset(modfiy_input,0,modfiy_len);
		memcpy(modfiy_input,input,input_len);
		decrypt_input = modfiy_input;
		need_free = true;
	} else {
		modfiy_len = modfiy_len*ROUNDUP;
		decrypt_input = input;
	}
	(*output) = (unsigned char*) malloc(modfiy_len*sizeof(unsigned char));
	if ((*output) == NULL) {
		if (need_free) {
			free(decrypt_input);
		}
		return -1;
	}
	*out_len = modfiy_len;
	int u32Ret = pkdb_FM_CPC_Decrypt(g_hDev, (FM_HKEY)(FM_UP)u32KeyID, u32Alg, u32WorkMode, decrypt_input,
        modfiy_len, (*output), out_len, uk, uk_len,
        au8I, au8I_len);
	if (need_free) {
			free(decrypt_input);
	}
	if (u32Ret == 0 && (*out_len < 0 || *out_len > modfiy_len)) return -2;
	return u32Ret;
}

int sdf_FM_CPD_Exportkey(FM_HANDLE g_hDev,FM_U32 u32KeyID,void **output,int *out_len) {
	(*output) = (unsigned char*) malloc((*out_len)*sizeof(unsigned char));
	if (*output == NULL)
		return -1;
	return pkdb_FM_CPC_ExportKey(g_hDev, (FM_HKEY)(FM_UP)u32KeyID,*output, out_len);
}

int read_file_at_root(FM_HANDLE g_hDev, char *fileName, void **output, int out_len) {
	(*output) = (unsigned char*) malloc((out_len)*sizeof(unsigned char));
	if (*output == NULL)
		return -1;
    char root[] = "\\root";
	return pkdb_FM_CPC_FILE_ReadFile(g_hDev, root, fileName, 0, out_len, *output);
}

int write_file_at_root(FM_HANDLE g_hDev, char *fileName, char *data, int data_len) {
	char root[] = "\\root";
	return pkdb_FM_CPC_FILE_WriteFile(g_hDev, root, fileName, 0, data_len, data);
}

int ecc_verify(FM_HANDLE g_hDev, char *data, char *sign) {
	FM_ECC_Signature to_verify;
	memcpy(&to_verify, sign, sizeof(FM_ECC_Signature));

	FM_U32 u32Alg = FM_ALG_SM2_1;
    return pkdb_FM_CPC_ECCVerify(g_hDev, u32Alg, 0, NULL, data, 32, &to_verify);
}

// One-shot HMAC-SM3 with a host key. The context-based API avoids the
// device-global state of the older FM_CPC_HMAC_INIT interface.
int fm_cpc_hmac_sm3(FM_HANDLE hDev, unsigned char *key, unsigned int keyLen,
		unsigned char *data, unsigned int dataLen, unsigned char *out,
		unsigned int *outLen) {
	FM_CPC_SM3_CTX ctx;
	FM_U8 k0opad[64];

	memset(&ctx, 0, sizeof(ctx));
	memset(k0opad, 0, sizeof(k0opad));
	FM_U32 rv = pkdb_FM_CPC_HMAC_INIT_Ctx(hDev, (FM_U32)(FM_UP)FM_HKEY_FROM_HOST,
		key, keyLen, k0opad, &ctx);
	if (rv != 0) {
		return (int)rv;
	}
	if (dataLen > 0) {
		rv = pkdb_FM_CPC_HMAC_UPDATE_Ctx(hDev, data, dataLen, &ctx);
		if (rv != 0) {
			return (int)rv;
		}
	}
	return (int)pkdb_FM_CPC_HMAC_FINAL_Ctx(hDev, k0opad, &ctx, out, outLen);
}
*/
import "C"
import (
	"math"
	"unsafe"

	"github.com/pingcap/errors"
	"go.uber.org/zap"
)

var (
	FM_ALG_SM1 = (uint)(C.FM_ALG_SM1)
	FM_ALG_SM4 = (uint)(C.FM_ALG_SM4)

	FM_ALGMODE_ECB = (uint)(C.FM_ALGMODE_ECB)
	FM_ALGMODE_CBC = (uint)(C.FM_ALGMODE_CBC)
	FM_ALGMODE_CFB = (uint)(C.FM_ALGMODE_CFB)
	FM_ALGMODE_OFB = (uint)(C.FM_ALGMODE_OFB)
	// from FM_HKEY_FROM_HOST; void * cannot cast to uint
	FM_USE_IMPORT_KEY = (uint)(0x02ffffff)
)

func OpenCpCDev() (phDevice unsafe.Pointer, err error) {
	start := logCardCallStart("FM_CPC_OpenDevice")
	var rv int
	defer func() { logCardCallEnd("FM_CPC_OpenDevice", start, rv, err) }()
	res := C.fm_cpc_open_dev(&phDevice)
	rv = int(res)
	if res != 0 {
		return nil, errors.Errorf("FM_CPC_OpenDevice error, rv = %x\n", res)
	}
	return phDevice, nil
}

func CloseCpCDev(phDevice unsafe.Pointer) (err error) {
	start := logCardCallStart("FM_CPC_CloseDevice")
	var rv int
	defer func() { logCardCallEnd("FM_CPC_CloseDevice", start, rv, err) }()
	res := C.pkdb_FM_CPC_CloseDevice(phDevice)
	rv = int(res)
	if res != 0 {
		return errors.Errorf("FM_CPC_CloseDevice error, rv = %x\n", res)
	}
	return nil
}

func checkParameterLegality(algorithmType uint, workMode uint, pubkey []byte, IVkey string) error {
	if algorithmType != FM_ALG_SM1 && algorithmType != FM_ALG_SM4 {
		return errors.Errorf("unspoort ALG type %d", algorithmType)
	}
	if workMode != FM_ALGMODE_ECB && workMode != FM_ALGMODE_CBC && workMode != FM_ALGMODE_CFB && workMode != FM_ALGMODE_OFB {
		return errors.Errorf("unspoort work mode %d", workMode)
	}
	if len(pubkey) > 16 {
		return errors.Errorf("FM_CPC_Encrypt public key too length,max len 16")
	}
	if len(IVkey) != 16 && len(IVkey) != 0 {
		return errors.Errorf("FM_CPC_Encrypt IV data error,must 16 or 0")
	}
	return nil
}

func FMCPCEncrypt(phDevice unsafe.Pointer, keyID uint, algorithmType uint, workMode uint, input string, pubkey []byte, IVkey string) (result string, err error) {
	start := logCardCallStart("FM_CPC_Encrypt", zap.Uint("key_id", keyID), zap.Uint("algorithm", algorithmType),
		zap.Uint("work_mode", workMode), zap.Int("data_length", len(input)))
	var rv int
	defer func() {
		logCardCallEnd("FM_CPC_Encrypt", start, rv, err, zap.Uint("key_id", keyID), zap.Uint("algorithm", algorithmType),
			zap.Uint("work_mode", workMode), zap.Int("data_length", len(input)))
	}()
	var outdataLen C.int
	err = checkParameterLegality(algorithmType, workMode, pubkey, IVkey)
	if err != nil {
		return "", err
	}

	cinput := C.CString(input)
	defer C.free(unsafe.Pointer(cinput))
	inputLen := len(input)
	cpubkey := C.CString(string(pubkey))
	defer C.free(unsafe.Pointer(cpubkey))
	cIVkey := C.CString(IVkey)
	defer C.free(unsafe.Pointer(cIVkey))

	outdata := unsafe.Pointer(nil)
	res := C.sdf_encrypt(phDevice, C.uint(keyID), C.uint(algorithmType), C.uint(workMode), cinput, C.int(inputLen), &outdata, (*C.int)(unsafe.Pointer(&outdataLen)), cpubkey,
		C.int(len(string(pubkey))), cIVkey, C.int(len(IVkey)))
	rv = int(res)
	if res != 0 {
		if outdata != nil {
			C.free(unsafe.Pointer(outdata))
		}
		if res == -1 {
			return "", errors.Errorf("FM_CPC_Encrypt failed to apply for memory")
		}
		return "", errors.Errorf("FM_CPC_Encrypt error, rv = %x\n", res)
	}
	encData := C.GoStringN((*C.char)(unsafe.Pointer(outdata)), C.int(outdataLen))
	C.free(unsafe.Pointer(outdata))
	return encData, nil
}

func FMCPCDecrypt(phDevice unsafe.Pointer, keyID uint, algorithmType uint, workMode uint, input string, pubkey []byte, IVkey string) (result string, err error) {
	start := logCardCallStart("FM_CPC_Decrypt", zap.Uint("key_id", keyID), zap.Uint("algorithm", algorithmType),
		zap.Uint("work_mode", workMode), zap.Int("data_length", len(input)))
	var rv int
	defer func() {
		logCardCallEnd("FM_CPC_Decrypt", start, rv, err, zap.Uint("key_id", keyID), zap.Uint("algorithm", algorithmType),
			zap.Uint("work_mode", workMode), zap.Int("data_length", len(input)))
	}()
	var outdataLen C.int
	err = checkParameterLegality(algorithmType, workMode, pubkey, IVkey)
	if err != nil {
		return "", err
	}
	cinput := C.CString(input)
	defer C.free(unsafe.Pointer(cinput))
	inputLen := len(input)
	cpubkey := C.CString(string(pubkey))
	defer C.free(unsafe.Pointer(cpubkey))
	cIVkey := C.CString(IVkey)
	defer C.free(unsafe.Pointer(cIVkey))

	outdata := unsafe.Pointer(nil)
	res := C.sdf_decrypt(phDevice, C.uint(keyID), C.uint(algorithmType), C.uint(workMode), cinput, C.int(inputLen), &outdata, (*C.int)(unsafe.Pointer(&outdataLen)), cpubkey,
		C.int(len(string(pubkey))), cIVkey, C.int(len(IVkey)))
	rv = int(res)
	if res != 0 {
		if outdata != nil {
			C.free(unsafe.Pointer(outdata))
		}
		if res == -1 {
			return "", errors.Errorf("FM_CPC_Decrypt failed to apply for memory")
		}
		return "", errors.Errorf("FM_CPC_Decrypt error, rv = %x\n", res)
	}
	encData := C.GoStringN((*C.char)(unsafe.Pointer(outdata)), C.int(outdataLen))
	C.free(unsafe.Pointer(outdata))
	return encData, nil
}

func FMCPCExportKey(phDevice unsafe.Pointer, keyID uint) (result string, err error) {
	start := logCardCallStart("FM_CPC_ExportKey", zap.Uint("key_id", keyID))
	var rv int
	defer func() { logCardCallEnd("FM_CPC_ExportKey", start, rv, err, zap.Uint("key_id", keyID)) }()
	var outdataLen int
	outdata := unsafe.Pointer(nil)
	outdataLen = 32
	res := C.sdf_FM_CPD_Exportkey(phDevice, C.uint(keyID), &outdata, (*C.int)(unsafe.Pointer(&outdataLen)))
	rv = int(res)
	if res != 0 {
		if outdata != nil {
			C.free(unsafe.Pointer(outdata))
		}
		if res == -1 {
			return "", errors.Errorf("FM_CPC_ExportKey failed to apply for memory")
		}
		return "", errors.Errorf("FM_CPC_ExportKey error, rv = %x\n", res)
	}
	encData := C.GoStringN((*C.char)(unsafe.Pointer(outdata)), C.int(outdataLen))
	C.free(unsafe.Pointer(outdata))
	return encData, nil
}

func FMCPCReadFileAtRoot(phDevice unsafe.Pointer, fileName string, readSize int) (result []byte, err error) {
	start := logCardCallStart("FM_CPC_FILE_ReadFile", zap.String("file", fileName), zap.Int("read_size", readSize))
	var rv int
	defer func() {
		logCardCallEnd("FM_CPC_FILE_ReadFile", start, rv, err, zap.String("file", fileName), zap.Int("read_size", readSize))
	}()
	outdata := unsafe.Pointer(nil)
	name := C.CString(fileName)
	defer C.free(unsafe.Pointer(name))
	res := C.read_file_at_root(phDevice, name, &outdata, C.int(readSize))
	rv = int(res)
	if res != 0 {
		if outdata != nil {
			C.free(outdata)
		}
		if res == -1 {
			return nil, errors.Errorf("FM_CPC_FILE_ReadFile failed to apply for memory")
		}
		return nil, errors.Errorf("FM_CPC_FILE_ReadFile error, rv = %x\n", res)
	}
	data := C.GoBytes(outdata, C.int(readSize))
	C.free(outdata)
	return data, nil
}

func FMCPCWriteFileAtRoot(phDevice unsafe.Pointer, fileName string, data []byte) (err error) {
	start := logCardCallStart("FM_CPC_FILE_WriteFile", zap.String("file", fileName), zap.Int("data_length", len(data)))
	var rv int
	defer func() {
		logCardCallEnd("FM_CPC_FILE_WriteFile", start, rv, err, zap.String("file", fileName), zap.Int("data_length", len(data)))
	}()
	name := C.CString(fileName)
	defer C.free(unsafe.Pointer(name))
	cdata := C.CBytes(data)
	defer C.free(cdata)
	res := C.write_file_at_root(phDevice, name, (*C.char)(cdata), C.int(len(data)))
	rv = int(res)
	if res != 0 {
		return errors.Errorf("FM_CPC_FILE_WriteFile error, rv = %x\n", res)
	}
	return nil
}

// HMACSM3BlockSize is the block size of SM3 and the largest host key accepted
// by the card's HMAC implementation. Longer keys must be hashed first.
const HMACSM3BlockSize = 64

// cBytesOrZero returns a C buffer of at least one byte so empty input is never
// passed to the vendor library as a NULL pointer.
func cBytesOrZero(data []byte) unsafe.Pointer {
	if len(data) == 0 {
		return C.calloc(1, 1)
	}
	return C.CBytes(data)
}

// FMCPCHMACSM3 computes HMAC-SM3 with a host key on the CPC device.
func FMCPCHMACSM3(phDevice unsafe.Pointer, key []byte, data []byte) (result []byte, err error) {
	start := logCardCallStart("FM_CPC_HMAC", zap.Int("key_length", len(key)), zap.Int("data_length", len(data)))
	var rv int
	defer func() {
		logCardCallEnd("FM_CPC_HMAC", start, rv, err, zap.Int("key_length", len(key)), zap.Int("data_length", len(data)))
	}()
	if len(key) > HMACSM3BlockSize {
		return nil, errors.Errorf("FM_CPC_HMAC key length %d exceeds %d bytes", len(key), HMACSM3BlockSize)
	}
	if uint64(len(data)) > math.MaxUint32 {
		return nil, errors.Errorf("FM_CPC_HMAC data length %d exceeds %d bytes", len(data), uint64(math.MaxUint32))
	}
	ckey := cBytesOrZero(key)
	defer C.free(ckey)
	cdata := cBytesOrZero(data)
	defer C.free(cdata)

	out := make([]byte, 64)
	outLen := C.uint(len(out))
	res := C.fm_cpc_hmac_sm3(phDevice, (*C.uchar)(ckey), C.uint(len(key)),
		(*C.uchar)(cdata), C.uint(len(data)), (*C.uchar)(unsafe.Pointer(&out[0])), &outLen)
	rv = int(res)
	if res != 0 {
		return nil, errors.Errorf("FM_CPC_HMAC error, rv = %x", res)
	}
	if outLen > C.uint(len(out)) {
		return nil, errors.Errorf("FM_CPC_HMAC returned invalid length %d", outLen)
	}
	return out[:outLen], nil
}

func FMCPCECCVerify(phDevice unsafe.Pointer, data []byte, sign []byte) (err error) {
	start := logCardCallStart("FM_CPC_ECC_Verify", zap.Int("data_length", len(data)), zap.Int("sign_length", len(sign)))
	var rv int
	defer func() {
		logCardCallEnd("FM_CPC_ECC_Verify", start, rv, err, zap.Int("data_length", len(data)), zap.Int("sign_length", len(sign)))
	}()
	if len(data) != 32 {
		return errors.Errorf("FM_CPC_ECC_Verify data length must be 32 bytes")
	}
	if len(sign) != 64 {
		return errors.Errorf("FM_CPC_ECC_Verify sign length must be 64 bytes")
	}
	cdata := C.CBytes(data)
	defer C.free(cdata)
	csign := C.CBytes(sign)
	defer C.free(csign)

	res := C.ecc_verify(phDevice, (*C.char)(cdata), (*C.char)(csign))
	rv = int(res)
	if res != 0 {
		return errors.Errorf("FM_CPC_ECC_Verify error, rv = %x\n", res)
	}
	return nil
}

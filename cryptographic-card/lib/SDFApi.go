//go:build linux && arm64 && cgo
// +build linux,arm64,cgo

package sdfapi

//revive:disable

/*
#cgo CFLAGS: -I ${SRCDIR}/include/
#cgo LDFLAGS: -ldl
#include "fmsgd.h"
#include "pkdb_runtime_loader.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#define SM2MaxLen 136
unsigned char* touchar(char* s) {
	return s;
};

char* tochar(unsigned char* s) {
	return s;
};

void hex_to_string(char *hex, char *output,int len) {
    char buffer[3] = {0};
    int i = 0;
    char *endptr;
    while (len >i) {
        buffer[0] = hex[2*i];
        buffer[1] = hex[2*i + 1];
        buffer[2] = '\0'; // 记得添加空字符
        // 转换成16进制，base传16即可
        output[i++] = strtol(buffer, &endptr, 16);
    }
    //output[len] = 0;
}

void readEccdata(ECCCipher* cipherEcc,char **x,char **y,char **m, unsigned int *l, char** c) {
	if (cipherEcc == NULL)
		return;
	c = (char **)&(cipherEcc->C);
	l = &(cipherEcc->L);
	m = (char **)&(cipherEcc->M);
	y = (char **)&(cipherEcc->y);
	x = (char **)&(cipherEcc->x);
};

ECCCipher* newECCCipher() {
	ECCCipher* p = (ECCCipher*)malloc(sizeof(ECCCipher));
	memset(p, 0, sizeof(ECCCipher));
	return p;
}

unsigned int init_sm3_hash(void *pSession,unsigned int uiKeyIndex, unsigned char *id,char *cPubkey,int len,void** error_out) {
	unsigned int rv = 0;
	unsigned int idLen = strlen(id);
	ECCrefPublicKey pubKey;
	if (len >= sizeof(pubKey) ) {
		hex_to_string(cPubkey,(char *)&pubKey,sizeof(ECCrefPublicKey));
	} else {
		memset(&pubKey,0,sizeof(ECCrefPublicKey));
	}
	rv = pkdb_SDF_HashInit(pSession, SGD_SM3, &pubKey, id, idLen);
	if (0 != rv)
	{
		char* error_info = "SDF_HashInit failed";
		(*error_out) = (char*)malloc(strlen(error_info));
		memcpy(*error_out,error_info,strlen(*error_out));
		return rv;
	}
	return 0;
}
unsigned char* newHashout() {
	unsigned char* out = (unsigned char*)malloc (256 * sizeof(unsigned char));
	if (out == NULL)
		return NULL;
	memset(out, 0x00, 256);
	return out;
}

int go_generaterandom(void *pSession,unsigned int randomLen, void **out ) {
	*out = (unsigned char*)malloc(randomLen * sizeof(unsigned char));
	if (*out == NULL) {
		return -1;
	}
	memset(*out, 0x00, randomLen);
	int res = pkdb_SDF_GenerateRandom(pSession, randomLen, *out);
	return res;
}

int sdf_SDF_ExternalSign_ECC(void *pSession,unsigned int uiAlgID,char *pucPrivateKey, char *pucData,unsigned int  uiDataLength, void **out, int *len){
	ECCrefPrivateKey priKey;
	memset(&priKey, 0x00, sizeof(ECCrefPrivateKey));
	memcpy(&priKey,pucPrivateKey,sizeof(ECCrefPrivateKey));
	*out = malloc (sizeof(ECCSignature));
	if (*out == NULL) {
		return -1;
	}
	memset(*out, 0x00, sizeof(ECCSignature));
	*len = sizeof(ECCSignature)/sizeof(unsigned char);
	int res = pkdb_SDF_ExternalSign_ECC(pSession, uiAlgID, &priKey, pucData, uiDataLength, (ECCSignature*) *out);
	return res;
}

int sdf_SDF_ExternalVerify_ECC(void *pSession,unsigned int uiAlgID,char *pucPublicKey, char *pucData,unsigned int  uiDataLength, char *out){
	ECCrefPublicKey pubKey;
	memset(&pubKey, 0x00, sizeof(ECCrefPublicKey));
	memcpy(&pubKey,pucPublicKey,sizeof(ECCrefPublicKey));
	int res = pkdb_SDF_ExternalVerify_ECC(pSession, uiAlgID, &pubKey, pucData, uiDataLength, (ECCSignature*) out);
	return res;
}

int genrateKey_ECC(void *pSession, unsigned int uiAlgID, unsigned int keyBits, void **pucPublicKey,int *pubkeylen ,void **pucPrivateKey,int *privKey){
	*pucPublicKey = malloc (sizeof(ECCrefPublicKey));
	if (*pucPublicKey == NULL) {
		return -1;
	}
	*pucPrivateKey = malloc (sizeof(ECCrefPrivateKey));
	if (*pucPrivateKey == NULL) {
		return -1;
	}
	*pubkeylen = sizeof(ECCrefPublicKey);
	*privKey = sizeof(ECCrefPrivateKey);
	memset(*pucPublicKey, 0x00, sizeof(ECCrefPublicKey));
	memset(*pucPrivateKey, 0x00, sizeof(ECCrefPrivateKey));
	int rv = pkdb_SDF_GenerateKeyPair_ECC(pSession, uiAlgID, keyBits, *pucPublicKey, *pucPrivateKey);
	return rv;
}

int sdf_SDF_ExternalEncrypt_ECC(void *pSession,unsigned int uiAlgID,char *pucPublicKey,char *indata, int indatalen, void **out, int *outlen){
	*out = malloc (sizeof(ECCCipher));
	if (*out == NULL) {
		return -1;
	}
	memset(*out, 0x00, sizeof(ECCCipher));
	*outlen = sizeof(ECCCipher);
	int rv = pkdb_SDF_ExternalEncrypt_ECC(pSession, uiAlgID,(ECCrefPublicKey *) pucPublicKey, indata, indatalen, *out);
	return rv;
}

int sdf_SDF_ExternalDecrypt_ECC(void *pSession,unsigned int uiAlgID,char *pucPrivateKey,char *indata, void **out, int *outlen){
	*out = malloc (SM2MaxLen*sizeof(char));
	if (*out == NULL) {
		return -1;
	}
	memset(*out, 0x00, SM2MaxLen*sizeof(char));
	int rv = pkdb_SDF_ExternalDecrypt_ECC(pSession, uiAlgID,(ECCrefPrivateKey *) pucPrivateKey, (ECCCipher *)indata, *out,outlen);
	return rv;
}

int sdf_SDF_InternalDecrypt_ECC(void *pSession, unsigned int uKeyID, unsigned int uiAlgID, char *indata, void **out, int *outlen){
	*out = malloc (SM2MaxLen*sizeof(char));
	if (*out == NULL) {
		return -1;
	}
	memset(*out, 0x00, SM2MaxLen*sizeof(char));
	int rv = pkdb_SDF_InternalDecrypt_ECC(pSession, uKeyID, uiAlgID, (ECCCipher *)indata, *out, outlen);
	return rv;
}

int sdf_SDF_InternalEncrypt_ECC(void *pSession, unsigned int uKeyID, unsigned int uiAlgID, char *indata, int indataLen, void **out){
	*out = malloc (sizeof(ECCCipher)+128);
	if (*out == NULL) {
		return -1;
	}
	memset(*out, 0x00, sizeof(ECCCipher)+128);
	int rv = pkdb_SDF_InternalEncrypt_ECC(pSession, uKeyID, uiAlgID, indata, indataLen, *out);
	return rv;
}
*/
import "C"
import (
	"unsafe"

	"github.com/pingcap/errors"
	"go.uber.org/zap"
)

var (
	MAENCRLEN       = 136
	SDFSM2SIGN      = (uint)(C.SGD_SM2_1)
	SDFSM2CRYP      = (uint)(C.SGD_SM2_3)
	GDBRSANUM  uint = 383
)

type GoECCCipher struct {
	X string
	Y string
	M string
	L int
	C string
}

func OpenSDFDev() (phDevice unsafe.Pointer, err error) {
	start := logCardCallStart("SDF_OpenDevice")
	var rv int
	defer func() { logCardCallEnd("SDF_OpenDevice", start, rv, err) }()
	res := C.pkdb_SDF_OpenDevice(&phDevice)
	rv = int(res)
	if res != 0 {
		return nil, errors.Errorf("SDF_OpenDevice error, rv = %U\n", res)
	}
	return phDevice, nil
}

func CloseSDFDev(phDevice unsafe.Pointer) (err error) {
	start := logCardCallStart("SDF_CloseDevice")
	var rv int
	defer func() { logCardCallEnd("SDF_CloseDevice", start, rv, err) }()
	if phDevice == nil {
		return errors.Errorf("phDevice is nil can not close")
	}
	res := C.pkdb_SDF_CloseDevice(phDevice)
	rv = int(res)
	if res != 0 {
		return errors.Errorf("SDF_CloseDevice error, rv = %U\n", res)
	}
	return nil
}

func OpenSDFSession(phDevice unsafe.Pointer) (phSession unsafe.Pointer, err error) {
	start := logCardCallStart("SDF_OpenSession")
	var rv int
	defer func() { logCardCallEnd("SDF_OpenSession", start, rv, err) }()
	if phDevice == nil {
		return nil, errors.Errorf("SDF Device is nil ,can not open session")
	}
	res := C.pkdb_SDF_OpenSession(phDevice, &phSession)
	rv = int(res)
	if res != 0 {
		return nil, errors.Errorf("SDF_OpenSession error, rv = %U\n", res)
	}
	return phSession, nil
}

func CloseSDFSession(phSession unsafe.Pointer) (err error) {
	start := logCardCallStart("SDF_CloseSession")
	var rv int
	defer func() { logCardCallEnd("SDF_CloseSession", start, rv, err) }()
	if phSession == nil {
		return errors.Errorf("SDF session is nil, can not close session")
	}
	res := C.pkdb_SDF_CloseSession(phSession)
	rv = int(res)
	if res != 0 {
		return errors.Errorf("SDF_CloseSession error, rv = %U\n", res)
	}
	return nil
}

func GetkeyAccess(phSession unsafe.Pointer, id uint, pwd string) (err error) {
	start := logCardCallStart("SDF_GetPrivateKeyAccessRight", zap.Uint("key_id", id))
	var rv int
	defer func() { logCardCallEnd("SDF_GetPrivateKeyAccessRight", start, rv, err, zap.Uint("key_id", id)) }()
	if phSession == nil {
		return errors.Errorf("SDF session is nil, can not get key access")
	}
	cpwd := C.CString(pwd)
	defer C.free(unsafe.Pointer(cpwd))
	pwdlen := len(pwd)
	res := C.pkdb_SDF_GetPrivateKeyAccessRight(phSession, C.uint(id), C.touchar(cpwd), C.uint(pwdlen))
	rv = int(res)
	if res != 0 {
		return errors.Errorf("GetPrivateKeyAccessRight error, rv = %U\n", res)
	}
	return nil
}

func ReleasekeyAccess(phSession unsafe.Pointer, id uint) (err error) {
	start := logCardCallStart("SDF_ReleasePrivateKeyAccessRight", zap.Uint("key_id", id))
	var rv int
	defer func() {
		logCardCallEnd("SDF_ReleasePrivateKeyAccessRight", start, rv, err, zap.Uint("key_id", id))
	}()
	if phSession == nil {
		return errors.Errorf("SDF session is nil, can not release key access")
	}
	res := C.pkdb_SDF_ReleasePrivateKeyAccessRight(phSession, C.uint(id))
	rv = int(res)
	if res != 0 {
		return errors.Errorf("GetPrivateKeyAccessRight error, rv = %U\n", res)
	}
	return nil
}

func InitSM3Hash(phSession unsafe.Pointer, id uint, signerID string, pubkey string) (err error) {
	start := logCardCallStart("SDF_HashInit", zap.Uint("key_id", id))
	var rv int
	defer func() { logCardCallEnd("SDF_HashInit", start, rv, err, zap.Uint("key_id", id)) }()
	if phSession == nil {
		return errors.Errorf("SDF session is nil, can not init sm4 hash")
	}
	if signerID == "" && pubkey == "" {
		res := C.pkdb_SDF_HashInit(phSession, C.SGD_SM3, nil, nil, 0)
		rv = int(res)
		if res != 0 {
			return errors.Errorf("SDF_HashInit failed, rv = %x", res)
		}
		return nil
	}
	cSignerID := C.CString(signerID)
	cPubkey := C.CString(pubkey)
	defer C.free(unsafe.Pointer(cSignerID))
	defer C.free(unsafe.Pointer(cPubkey))
	errorInfo := unsafe.Pointer(nil)
	res := C.init_sm3_hash(phSession, C.uint(id), C.touchar(cSignerID), cPubkey, C.int(len(pubkey)), &errorInfo)
	rv = int(res)
	if res != 0 {
		var goErrorInfo string
		if errorInfo != nil {
			goErrorInfo = C.GoString((*C.char)(errorInfo))
			C.free(errorInfo)
		}
		return errors.Errorf("error coder:%U,error info: %s", res, goErrorInfo)
	}
	return nil
}

func UpdateSM3HASH(phSession unsafe.Pointer, data string) (err error) {
	start := logCardCallStart("SDF_HashUpdate", zap.Int("data_length", len(data)))
	var rv int
	defer func() {
		logCardCallEnd("SDF_HashUpdate", start, rv, err, zap.Int("data_length", len(data)))
	}()
	if phSession == nil {
		return errors.Errorf("SDF session is nil, can not update sm4 hash")
	}
	cData := C.CString(data)
	defer C.free(unsafe.Pointer(cData))
	dataLen := len(data)
	res := C.pkdb_SDF_HashUpdate(phSession, C.touchar(cData), C.uint(dataLen))
	rv = int(res)
	if res != 0 {

		return errors.Errorf("error coder:%U,error info: SDF_HashUpdate failed", res)
	}
	return nil
}

func FinalSM3HASH(phSession unsafe.Pointer) (result string, err error) {
	start := logCardCallStart("SDF_HashFinal")
	var rv int
	defer func() { logCardCallEnd("SDF_HashFinal", start, rv, err) }()
	if phSession == nil {
		return "", errors.Errorf("SDF session is nil, can not final sm4 hash")
	}
	id := C.uint(256)
	dataOut := C.newHashout()
	if dataOut == nil {
		return "", errors.Errorf("malloc memory failed")
	}
	defer C.free(unsafe.Pointer(dataOut))
	res := C.pkdb_SDF_HashFinal(phSession, dataOut, &id)
	rv = int(res)
	if res != 0 {
		return "", errors.Errorf("error coder:%U,error info: SDF_HashUpdate failed", res)
	}
	if id != 32 {
		return "", errors.Errorf("SDF_HashFinal returned invalid digest length %d", id)
	}
	resDat := C.GoStringN(C.tochar(dataOut), C.int(id))
	return resDat, nil
}

func SDFRandom(phSession unsafe.Pointer, randonLen uint) (result string, err error) {
	start := logCardCallStart("SDF_GenerateRandom", zap.Uint("length", randonLen))
	var rv int
	defer func() {
		logCardCallEnd("SDF_GenerateRandom", start, rv, err, zap.Uint("length", randonLen))
	}()
	if phSession == nil {
		return "", errors.Errorf("SDF session is nil, can not get SDFRandom")
	}
	randomDate := unsafe.Pointer(nil)
	res := C.go_generaterandom(phSession, C.uint(randonLen), &randomDate)
	rv = int(res)
	if res != 0 {
		if randomDate != nil {
			C.free(unsafe.Pointer(randomDate))
		}
		if res == -1 {
			return "", errors.Errorf("malloc memory failed")
		}
		return "", errors.Errorf("error coder:%U,error info: SDF_GenerateRandom failed", res)
	}
	out := C.GoStringN((*C.char)(randomDate), C.int(randonLen))
	C.free(unsafe.Pointer(randomDate))
	return out, nil
}

func SDFExternalSignECC(phSession unsafe.Pointer, uiAlgID uint, pucPrivateKey string, pucData string) (result string, err error) {
	start := logCardCallStart("SDF_ExternalSign_ECC", zap.Uint("algorithm", uiAlgID), zap.Int("data_length", len(pucData)))
	var rv int
	defer func() {
		logCardCallEnd("SDF_ExternalSign_ECC", start, rv, err, zap.Uint("algorithm", uiAlgID), zap.Int("data_length", len(pucData)))
	}()
	if phSession == nil {
		return "", errors.Errorf("SDF session is nil, can not get SDFRandom")
	}
	if len(pucPrivateKey) != 68 {
		return "", errors.Errorf("sm2 private key does not meet the requirements, must 132")
	}
	var dataLen int
	intermediateData := unsafe.Pointer(nil)
	cPucPrivateKey := C.CString(pucPrivateKey)
	cPucData := C.CString(pucData)
	defer func() {
		C.free(unsafe.Pointer(cPucPrivateKey))
		C.free(unsafe.Pointer(cPucData))
	}()
	pucDataLen := len(pucData)
	res := C.sdf_SDF_ExternalSign_ECC(phSession, C.uint(uiAlgID), cPucPrivateKey, cPucData, C.uint(pucDataLen), &intermediateData, (*C.int)(unsafe.Pointer(&dataLen)))
	rv = int(res)
	if res != 0 {
		if intermediateData != nil {
			C.free(unsafe.Pointer(intermediateData))
		}
		if res == -1 {
			return "", errors.Errorf("malloc memory failed")
		}
		return "", errors.Errorf("error coder:%U,error info: SDF_ExternalSign_ECC failed", res)
	}
	out := C.GoStringN((*C.char)(intermediateData), C.int(dataLen))
	C.free(unsafe.Pointer(intermediateData))
	return out, nil
}

func SDFExternalVerifyECC(phSession unsafe.Pointer, uiAlgID uint, pucPublicKey string, pucData string, intermediateData string) (err error) {
	start := logCardCallStart("SDF_ExternalVerify_ECC", zap.Uint("algorithm", uiAlgID), zap.Int("data_length", len(pucData)))
	var rv int
	defer func() {
		logCardCallEnd("SDF_ExternalVerify_ECC", start, rv, err, zap.Uint("algorithm", uiAlgID), zap.Int("data_length", len(pucData)))
	}()
	if phSession == nil {
		return errors.Errorf("SDF session is nil, can not get SDFRandom")
	}
	if len(pucPublicKey) != 132 {
		return errors.Errorf("sm2 public key does not meet the requirements, must 132")
	}
	if len(intermediateData) == 0 {
		return errors.Errorf("intermediate data cannot be empty")
	}
	cPucPublicKey := C.CString(pucPublicKey)
	cPucData := C.CString(pucData)
	cIntermediateData := C.CString(intermediateData)
	defer func() {
		C.free(unsafe.Pointer(cPucPublicKey))
		C.free(unsafe.Pointer(cPucData))
		C.free(unsafe.Pointer(cIntermediateData))
	}()
	pucDataLen := len(pucData)
	res := C.sdf_SDF_ExternalVerify_ECC(phSession, C.uint(uiAlgID), cPucPublicKey, cPucData, C.uint(pucDataLen), cIntermediateData)
	rv = int(res)
	if res != 0 {
		return errors.Errorf("error coder:%U,error info: sdf_SDF_ExternalVerify_ECC failed", res)
	}
	return nil
}

func GenrateECCKey(phSession unsafe.Pointer, uiAlgID uint, keyBits uint) (pubKey string, privKey string, err error) {
	start := logCardCallStart("SDF_GenerateKeyPair_ECC", zap.Uint("algorithm", uiAlgID), zap.Uint("key_bits", keyBits))
	var rv int
	defer func() {
		logCardCallEnd("SDF_GenerateKeyPair_ECC", start, rv, err, zap.Uint("algorithm", uiAlgID), zap.Uint("key_bits", keyBits))
	}()
	pucPublicKey := unsafe.Pointer(nil)
	pucPrivateKey := unsafe.Pointer(nil)
	var publicKeyLen, privateKeyLen int
	res := C.genrateKey_ECC(phSession, C.uint(uiAlgID), C.uint(keyBits), &pucPublicKey, (*C.int)(unsafe.Pointer(&publicKeyLen)), &pucPrivateKey, (*C.int)(unsafe.Pointer(&privateKeyLen)))
	rv = int(res)
	if res != 0 {
		if pucPublicKey != nil {
			C.free(unsafe.Pointer(pucPublicKey))
		}
		if pucPrivateKey != nil {
			C.free(unsafe.Pointer(pucPrivateKey))
		}
		if res == -1 {
			return "", "", errors.Errorf("malloc memory failed")
		}
		return "", "", errors.Errorf("error coder:%U,error info: SDF_GenerateKeyPair_ECC failed", res)
	}
	defer func() {
		C.free(unsafe.Pointer(pucPublicKey))
		C.free(unsafe.Pointer(pucPrivateKey))
	}()
	goPublicKey := C.GoStringN((*C.char)(pucPublicKey), C.int(publicKeyLen))
	goPrivateKey := C.GoStringN((*C.char)(pucPrivateKey), C.int(privateKeyLen))
	return goPublicKey, goPrivateKey, nil
}

func SDFExternalEncryptECC(phSession unsafe.Pointer, uiAlgID uint, pucPublicKey string, data string) (result string, err error) {
	start := logCardCallStart("SDF_ExternalEncrypt_ECC", zap.Uint("algorithm", uiAlgID), zap.Int("data_length", len(data)))
	var rv int
	defer func() {
		logCardCallEnd("SDF_ExternalEncrypt_ECC", start, rv, err, zap.Uint("algorithm", uiAlgID), zap.Int("data_length", len(data)))
	}()
	if phSession == nil {
		return "", errors.Errorf("SDF session is nil, can not get SDFRandom")
	}
	if len(pucPublicKey) != 132 {
		return "", errors.Errorf("sm2 public key does not meet the requirements, must 132")
	}
	cPucPublicKey := C.CString(pucPublicKey)
	cData := C.CString(data)
	defer func() {
		C.free(unsafe.Pointer(cPucPublicKey))
		C.free(unsafe.Pointer(cData))
	}()
	dataLen := len(data)
	if dataLen > (int)(C.SM2MaxLen) {
		return "", errors.Errorf("Unable to encrypt strings longer than 136 bytes using sm2, Current string length：%d", dataLen)
	}
	var outLen int
	pucEncData := unsafe.Pointer(nil)
	res := C.sdf_SDF_ExternalEncrypt_ECC(phSession, C.uint(uiAlgID), cPucPublicKey, cData, C.int(dataLen), &pucEncData, (*C.int)(unsafe.Pointer(&outLen)))
	rv = int(res)
	if res != 0 {
		if pucEncData != nil {
			C.free(unsafe.Pointer(pucEncData))
		}
		if res == -1 {
			return "", errors.Errorf("malloc memory failed")
		}
		return "", errors.Errorf("error coder:%U,error info: SDF_ExternalEncrypt_ECC failed", res)
	}
	defer func() {
		C.free(unsafe.Pointer(pucEncData))
	}()
	goPucEncData := C.GoStringN((*C.char)(pucEncData), C.int(outLen))
	return goPucEncData, nil
}

func SDFExternalDecryptECC(phSession unsafe.Pointer, uiAlgID uint, pucPrivatey string, data string) (result string, err error) {
	start := logCardCallStart("SDF_ExternalDecrypt_ECC", zap.Uint("algorithm", uiAlgID), zap.Int("data_length", len(data)))
	var rv int
	defer func() {
		logCardCallEnd("SDF_ExternalDecrypt_ECC", start, rv, err, zap.Uint("algorithm", uiAlgID), zap.Int("data_length", len(data)))
	}()
	if phSession == nil {
		return "", errors.Errorf("SDF session is nil, can not get SDFRandom")
	}
	if len(pucPrivatey) != 68 {
		return "", errors.Errorf("sm2 private key does not meet the requirements, must 132")
	}
	cPucPrivatey := C.CString(pucPrivatey)
	cData := C.CString(data)
	defer func() {
		C.free(unsafe.Pointer(cPucPrivatey))
		C.free(unsafe.Pointer(cData))
	}()
	var outLen int
	pucDecData := unsafe.Pointer(nil)
	res := C.sdf_SDF_ExternalDecrypt_ECC(phSession, C.uint(uiAlgID), cPucPrivatey, cData, &pucDecData, (*C.int)(unsafe.Pointer(&outLen)))
	rv = int(res)
	if res != 0 {
		if pucDecData != nil {
			C.free(unsafe.Pointer(pucDecData))
		}
		if res == -1 {
			return "", errors.Errorf("malloc memory failed")
		}
		return "", errors.Errorf("error coder:%U,error info: SDF_ExternalDecrypt_ECC failed", res)
	}
	defer func() {
		C.free(unsafe.Pointer(pucDecData))
	}()
	goPucDecData := C.GoStringN((*C.char)(pucDecData), C.int(outLen))
	return goPucDecData, nil
}

func SDFInternalDecryptECC(phSession unsafe.Pointer, uKeyID uint, pwd string, data string) (result string, err error) {
	start := logCardCallStart("SDF_InternalDecrypt_ECC", zap.Uint("key_id", uKeyID))
	var rv int
	defer func() {
		logCardCallEnd("SDF_InternalDecrypt_ECC", start, rv, err, zap.Uint("key_id", uKeyID))
	}()
	if phSession == nil {
		return "", errors.Errorf("SDFInternalDecryptECC: SDF session is nil")
	}
	cData := C.CString(data)
	defer func() {
		C.free(unsafe.Pointer(cData))
	}()
	if err := GetkeyAccess(phSession, uKeyID+GDBRSANUM, pwd); err != nil {
		return "", errors.Errorf("SDFInternalDecryptECC: Get key Access failed")
	}
	var outLen int
	pucDecData := unsafe.Pointer(nil)
	res := C.sdf_SDF_InternalDecrypt_ECC(phSession, C.uint(uKeyID), C.uint(SDFSM2CRYP), cData, &pucDecData, (*C.int)(unsafe.Pointer(&outLen)))
	rv = int(res)
	if res != 0 {
		if pucDecData != nil {
			C.free(unsafe.Pointer(pucDecData))
		}
		if res == -1 {
			return "", errors.Errorf("SDFInternalDecryptECC: malloc memory failed")
		}
		return "", errors.Errorf("SDFInternalDecryptECC: error coder:%U, error info: SDF_InternalDecrypt_ECC failed", res)
	}
	if ReleasekeyAccess(phSession, uKeyID+GDBRSANUM) != nil {
		return "", errors.Errorf("SDFInternalDecryptECC: Release key Access failed")
	}
	defer func() {
		C.free(unsafe.Pointer(pucDecData))
	}()
	goPucDecData := C.GoStringN((*C.char)(pucDecData), C.int(outLen))
	return goPucDecData, nil
}

func SDFInternalEncryptECC(phSession unsafe.Pointer, uKeyID uint, pwd string, data string) (result string, err error) {
	start := logCardCallStart("SDF_InternalEncrypt_ECC", zap.Uint("key_id", uKeyID))
	var rv int
	defer func() {
		logCardCallEnd("SDF_InternalEncrypt_ECC", start, rv, err, zap.Uint("key_id", uKeyID))
	}()
	if phSession == nil {
		return "", errors.Errorf("SDFInternalDecryptECC: SDF session is nil")
	}
	cData := C.CString(data)
	defer func() {
		C.free(unsafe.Pointer(cData))
	}()
	if err := GetkeyAccess(phSession, uKeyID+GDBRSANUM, pwd); err != nil {
		return "", errors.Errorf("SDFInternalDecryptECC: Get key Access failed")
	}
	pucDecData := unsafe.Pointer(nil)
	res := C.sdf_SDF_InternalEncrypt_ECC(phSession, C.uint(uKeyID), C.uint(SDFSM2CRYP), cData, C.int(len(data)), &pucDecData)
	rv = int(res)
	if res != 0 {
		if pucDecData != nil {
			C.free(unsafe.Pointer(pucDecData))
		}
		if res == -1 {
			return "", errors.Errorf("SDFInternalEncryptECC: malloc memory failed")
		}
		return "", errors.Errorf("SDFInternalEncryptECC: error coder:%U, error info: SDF_InternalEncrypt_ECC failed", res)
	}
	if ReleasekeyAccess(phSession, uKeyID+GDBRSANUM) != nil {
		return "", errors.Errorf("SDFInternalDecryptECC: Release key Access failed")
	}
	defer func() {
		C.free(unsafe.Pointer(pucDecData))
	}()
	goPucDecData := C.GoStringN((*C.char)(pucDecData), C.sizeof_ECCCipher)
	return goPucDecData, nil
}

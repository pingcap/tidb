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

#include "pkdb_runtime_loader.h"

#include <dlfcn.h>
#include <stdio.h>

/* Use the SDK declarations as the single source of truth for the ABI. */
struct crypto_api {
	__typeof__(SDF_OpenDevice) *SDF_OpenDevice;
	__typeof__(SDF_CloseDevice) *SDF_CloseDevice;
	__typeof__(SDF_OpenSession) *SDF_OpenSession;
	__typeof__(SDF_CloseSession) *SDF_CloseSession;
	__typeof__(SDF_GenerateRandom) *SDF_GenerateRandom;
	__typeof__(SDF_GetPrivateKeyAccessRight) *SDF_GetPrivateKeyAccessRight;
	__typeof__(SDF_ReleasePrivateKeyAccessRight) *SDF_ReleasePrivateKeyAccessRight;
	__typeof__(SDF_HashInit) *SDF_HashInit;
	__typeof__(SDF_HashUpdate) *SDF_HashUpdate;
	__typeof__(SDF_HashFinal) *SDF_HashFinal;
	__typeof__(SDF_ExternalSign_ECC) *SDF_ExternalSign_ECC;
	__typeof__(SDF_ExternalVerify_ECC) *SDF_ExternalVerify_ECC;
	__typeof__(SDF_GenerateKeyPair_ECC) *SDF_GenerateKeyPair_ECC;
	__typeof__(SDF_ExternalEncrypt_ECC) *SDF_ExternalEncrypt_ECC;
	__typeof__(SDF_ExternalDecrypt_ECC) *SDF_ExternalDecrypt_ECC;
	__typeof__(SDF_InternalEncrypt_ECC) *SDF_InternalEncrypt_ECC;
	__typeof__(SDF_InternalDecrypt_ECC) *SDF_InternalDecrypt_ECC;
	__typeof__(FM_CPC_OpenDevice) *FM_CPC_OpenDevice;
	__typeof__(FM_CPC_CloseDevice) *FM_CPC_CloseDevice;
	__typeof__(FM_CPC_Encrypt) *FM_CPC_Encrypt;
	__typeof__(FM_CPC_Decrypt) *FM_CPC_Decrypt;
	__typeof__(FM_CPC_ExportKey) *FM_CPC_ExportKey;
	__typeof__(FM_CPC_GenKey) *FM_CPC_GenKey;
	__typeof__(FM_CPC_ImportKey) *FM_CPC_ImportKey;
	__typeof__(FM_CPC_DelKey) *FM_CPC_DelKey;
	__typeof__(FM_CPC_FILE_ReadFile) *FM_CPC_FILE_ReadFile;
	__typeof__(FM_CPC_FILE_WriteFile) *FM_CPC_FILE_WriteFile;
	__typeof__(FM_CPC_ECCVerify) *FM_CPC_ECCVerify;
	__typeof__(FM_CPC_HMAC_INIT_Ctx) *FM_CPC_HMAC_INIT_Ctx;
	__typeof__(FM_CPC_HMAC_UPDATE_Ctx) *FM_CPC_HMAC_UPDATE_Ctx;
	__typeof__(FM_CPC_HMAC_FINAL_Ctx) *FM_CPC_HMAC_FINAL_Ctx;
};

static struct crypto_api api;

#define RESOLVE(handle, name) \
	do { \
		dlerror(); \
		candidate.name = (__typeof__(name) *)dlsym(handle, #name); \
		reason = dlerror(); \
		if (reason != NULL || candidate.name == NULL) { \
			snprintf(error, error_size, "resolve %s: %s", #name, reason == NULL ? "null symbol" : reason); \
			goto fail; \
		} \
	} while (0)

int pkdb_crypto_load(const char *sdf_path, const char *cpc_path, char *error, size_t error_size)
{
	struct crypto_api candidate = {0};
	void *cpc = dlopen(cpc_path, RTLD_NOW | RTLD_LOCAL);
	void *sdf = NULL;
	const char *reason;
	if (cpc == NULL) {
		snprintf(error, error_size, "load CPC library %s: %s", cpc_path, dlerror());
		return -1;
	}
	sdf = dlopen(sdf_path, RTLD_NOW | RTLD_LOCAL);
	if (sdf == NULL) {
		snprintf(error, error_size, "load SDF library %s: %s", sdf_path, dlerror());
		goto fail;
	}
	RESOLVE(sdf, SDF_OpenDevice);
	RESOLVE(sdf, SDF_CloseDevice);
	RESOLVE(sdf, SDF_OpenSession);
	RESOLVE(sdf, SDF_CloseSession);
	RESOLVE(sdf, SDF_GenerateRandom);
	RESOLVE(sdf, SDF_GetPrivateKeyAccessRight);
	RESOLVE(sdf, SDF_ReleasePrivateKeyAccessRight);
	RESOLVE(sdf, SDF_HashInit);
	RESOLVE(sdf, SDF_HashUpdate);
	RESOLVE(sdf, SDF_HashFinal);
	RESOLVE(sdf, SDF_ExternalSign_ECC);
	RESOLVE(sdf, SDF_ExternalVerify_ECC);
	RESOLVE(sdf, SDF_GenerateKeyPair_ECC);
	RESOLVE(sdf, SDF_ExternalEncrypt_ECC);
	RESOLVE(sdf, SDF_ExternalDecrypt_ECC);
	RESOLVE(sdf, SDF_InternalEncrypt_ECC);
	RESOLVE(sdf, SDF_InternalDecrypt_ECC);
	RESOLVE(cpc, FM_CPC_OpenDevice);
	RESOLVE(cpc, FM_CPC_CloseDevice);
	RESOLVE(cpc, FM_CPC_Encrypt);
	RESOLVE(cpc, FM_CPC_Decrypt);
	RESOLVE(cpc, FM_CPC_ExportKey);
	RESOLVE(cpc, FM_CPC_GenKey);
	RESOLVE(cpc, FM_CPC_ImportKey);
	RESOLVE(cpc, FM_CPC_DelKey);
	RESOLVE(cpc, FM_CPC_FILE_ReadFile);
	RESOLVE(cpc, FM_CPC_FILE_WriteFile);
	RESOLVE(cpc, FM_CPC_ECCVerify);
	RESOLVE(cpc, FM_CPC_HMAC_INIT_Ctx);
	RESOLVE(cpc, FM_CPC_HMAC_UPDATE_Ctx);
	RESOLVE(cpc, FM_CPC_HMAC_FINAL_Ctx);
	api = candidate;
	/* Retain both dlopen references until process exit. SDK code and state must
	 * remain valid while any device or session handle may be in use. */
	return 0;
fail:
	if (sdf != NULL) dlclose(sdf);
	dlclose(cpc);
	return -1;
}

int pkdb_SDF_OpenDevice(void **phDeviceHandle)
{
	if (api.SDF_OpenDevice == NULL) return (int)-1;
	return api.SDF_OpenDevice(phDeviceHandle);
}

int pkdb_SDF_CloseDevice(void *hDeviceHandle)
{
	if (api.SDF_CloseDevice == NULL) return (int)-1;
	return api.SDF_CloseDevice(hDeviceHandle);
}

int pkdb_SDF_OpenSession(void *hDeviceHandle, void **phSessionHandle)
{
	if (api.SDF_OpenSession == NULL) return (int)-1;
	return api.SDF_OpenSession(hDeviceHandle, phSessionHandle);
}

int pkdb_SDF_CloseSession(void *hSessionHandle)
{
	if (api.SDF_CloseSession == NULL) return (int)-1;
	return api.SDF_CloseSession(hSessionHandle);
}

int pkdb_SDF_GenerateRandom(void *hSessionHandle, unsigned int uiLength, unsigned char *pucRandom)
{
	if (api.SDF_GenerateRandom == NULL) return (int)-1;
	return api.SDF_GenerateRandom(hSessionHandle, uiLength, pucRandom);
}

int pkdb_SDF_GetPrivateKeyAccessRight(void *hSessionHandle, unsigned int uiKeyIndex, unsigned char *pucPassword, unsigned int uiPwdLength)
{
	if (api.SDF_GetPrivateKeyAccessRight == NULL) return (int)-1;
	return api.SDF_GetPrivateKeyAccessRight(hSessionHandle, uiKeyIndex, pucPassword, uiPwdLength);
}

int pkdb_SDF_ReleasePrivateKeyAccessRight(void *hSessionHandle, unsigned int uiKeyIndex)
{
	if (api.SDF_ReleasePrivateKeyAccessRight == NULL) return (int)-1;
	return api.SDF_ReleasePrivateKeyAccessRight(hSessionHandle, uiKeyIndex);
}

int pkdb_SDF_HashInit(void *hSessionHandle, unsigned int uiAlgID, ECCrefPublicKey *pucPublicKey, unsigned char *pucID, unsigned int uiIDLength)
{
	if (api.SDF_HashInit == NULL) return (int)-1;
	return api.SDF_HashInit(hSessionHandle, uiAlgID, pucPublicKey, pucID, uiIDLength);
}

int pkdb_SDF_HashUpdate(void *hSessionHandle, unsigned char *pucData, unsigned int uiDataLength)
{
	if (api.SDF_HashUpdate == NULL) return (int)-1;
	return api.SDF_HashUpdate(hSessionHandle, pucData, uiDataLength);
}

int pkdb_SDF_HashFinal(void *hSessionHandle, unsigned char *pucHash, unsigned int *puiHashLength)
{
	if (api.SDF_HashFinal == NULL) return (int)-1;
	return api.SDF_HashFinal(hSessionHandle, pucHash, puiHashLength);
}

int pkdb_SDF_ExternalSign_ECC(void *hSessionHandle, unsigned int uiAlgID, ECCrefPrivateKey *pucPrivateKey, unsigned char *pucData, unsigned int uiDataLength, ECCSignature *pucSignature)
{
	if (api.SDF_ExternalSign_ECC == NULL) return (int)-1;
	return api.SDF_ExternalSign_ECC(hSessionHandle, uiAlgID, pucPrivateKey, pucData, uiDataLength, pucSignature);
}

int pkdb_SDF_ExternalVerify_ECC(void *hSessionHandle, unsigned int uiAlgID, ECCrefPublicKey *pucPublicKey, unsigned char *pucDataInput, unsigned int uiInputLength, ECCSignature *pucSignature)
{
	if (api.SDF_ExternalVerify_ECC == NULL) return (int)-1;
	return api.SDF_ExternalVerify_ECC(hSessionHandle, uiAlgID, pucPublicKey, pucDataInput, uiInputLength, pucSignature);
}

int pkdb_SDF_GenerateKeyPair_ECC(void *hSessionHandle, unsigned int uiAlgID, unsigned int uiKeyBits, ECCrefPublicKey *pucPublicKey, ECCrefPrivateKey *pucPrivateKey)
{
	if (api.SDF_GenerateKeyPair_ECC == NULL) return (int)-1;
	return api.SDF_GenerateKeyPair_ECC(hSessionHandle, uiAlgID, uiKeyBits, pucPublicKey, pucPrivateKey);
}

int pkdb_SDF_ExternalEncrypt_ECC(void *hSessionHandle, unsigned int uiAlgID, ECCrefPublicKey *pucPublicKey, unsigned char *pucData, unsigned int uiDataLength, ECCCipher *pucEncData)
{
	if (api.SDF_ExternalEncrypt_ECC == NULL) return (int)-1;
	return api.SDF_ExternalEncrypt_ECC(hSessionHandle, uiAlgID, pucPublicKey, pucData, uiDataLength, pucEncData);
}

int pkdb_SDF_ExternalDecrypt_ECC(void *hSessionHandle, unsigned int uiAlgID, ECCrefPrivateKey *pucPrivateKey, ECCCipher *pucEncData, unsigned char *pucData, unsigned int *puiDataLength)
{
	if (api.SDF_ExternalDecrypt_ECC == NULL) return (int)-1;
	return api.SDF_ExternalDecrypt_ECC(hSessionHandle, uiAlgID, pucPrivateKey, pucEncData, pucData, puiDataLength);
}

int pkdb_SDF_InternalEncrypt_ECC(void *hSessionHandle, unsigned int uiISKIndex, unsigned int uiKeyUsage, unsigned char *pucData, unsigned int uiDataLength, ECCCipher *pucEncData)
{
	if (api.SDF_InternalEncrypt_ECC == NULL) return (int)-1;
	return api.SDF_InternalEncrypt_ECC(hSessionHandle, uiISKIndex, uiKeyUsage, pucData, uiDataLength, pucEncData);
}

int pkdb_SDF_InternalDecrypt_ECC(void *hSessionHandle, unsigned int uiISKIndex, unsigned int uiKeyUsage, ECCCipher *pucEncData, unsigned char *pucData, unsigned int *puiDataLength)
{
	if (api.SDF_InternalDecrypt_ECC == NULL) return (int)-1;
	return api.SDF_InternalDecrypt_ECC(hSessionHandle, uiISKIndex, uiKeyUsage, pucEncData, pucData, puiDataLength);
}

FM_RET pkdb_FM_CPC_OpenDevice(FM_U8 *pu8Id, FM_U32 u32Type, FM_U32 u32Flag, FM_HANDLE *phDev)
{
	if (api.FM_CPC_OpenDevice == NULL) return (FM_RET)-1;
	return api.FM_CPC_OpenDevice(pu8Id, u32Type, u32Flag, phDev);
}

FM_RET pkdb_FM_CPC_CloseDevice(FM_HANDLE hDev)
{
	if (api.FM_CPC_CloseDevice == NULL) return (FM_RET)-1;
	return api.FM_CPC_CloseDevice(hDev);
}

FM_RET pkdb_FM_CPC_Encrypt(FM_HANDLE hDev, FM_HKEY hKey, FM_U32 u32Alg, FM_U32 u32WorkMode, FM_U8 *pu8InBuf, FM_U32 u32InLen, FM_U8 *pu8OutBuf, FM_U32 *pu32OutLen, FM_U8 *pu8Key, FM_U32 u32KeyLen, FM_U8 *pu8IV, FM_U32 u32IVLen)
{
	if (api.FM_CPC_Encrypt == NULL) return (FM_RET)-1;
	return api.FM_CPC_Encrypt(hDev, hKey, u32Alg, u32WorkMode, pu8InBuf, u32InLen, pu8OutBuf, pu32OutLen, pu8Key, u32KeyLen, pu8IV, u32IVLen);
}

FM_RET pkdb_FM_CPC_Decrypt(FM_HANDLE hDev, FM_HKEY hKey, FM_U32 u32Alg, FM_U32 u32WorkMode, FM_U8 *pu8InBuf, FM_U32 u32InLen, FM_U8 *pu8OutBuf, FM_U32 *pu32OutLen, FM_U8 *pu8Key, FM_U32 u32KeyLen, FM_U8 *pu8IV, FM_U32 u32IVLen)
{
	if (api.FM_CPC_Decrypt == NULL) return (FM_RET)-1;
	return api.FM_CPC_Decrypt(hDev, hKey, u32Alg, u32WorkMode, pu8InBuf, u32InLen, pu8OutBuf, pu32OutLen, pu8Key, u32KeyLen, pu8IV, u32IVLen);
}

FM_RET pkdb_FM_CPC_ExportKey(FM_HANDLE hDev, FM_HKEY hKey, FM_U8 *pu8Key, FM_U32 *pu32Len)
{
	if (api.FM_CPC_ExportKey == NULL) return (FM_RET)-1;
	return api.FM_CPC_ExportKey(hDev, hKey, pu8Key, pu32Len);
}

FM_RET pkdb_FM_CPC_GenKey(FM_HANDLE hDev, FM_U32 u32Alg, FM_U32 u32InLen, FM_HKEY *phKey, FM_U8 *pu8Key)
{
	if (api.FM_CPC_GenKey == NULL) return (FM_RET)-1;
	return api.FM_CPC_GenKey(hDev, u32Alg, u32InLen, phKey, pu8Key);
}

FM_RET pkdb_FM_CPC_ImportKey(FM_HANDLE hDev, FM_U32 u32Alg, FM_U8 *pu8Key, FM_U32 u32KeyLen, FM_HKEY *phKey)
{
	if (api.FM_CPC_ImportKey == NULL) return (FM_RET)-1;
	return api.FM_CPC_ImportKey(hDev, u32Alg, pu8Key, u32KeyLen, phKey);
}

FM_RET pkdb_FM_CPC_DelKey(FM_HANDLE hDev, FM_HKEY hKey)
{
	if (api.FM_CPC_DelKey == NULL) return (FM_RET)-1;
	return api.FM_CPC_DelKey(hDev, hKey);
}

FM_RET pkdb_FM_CPC_FILE_ReadFile(FM_HANDLE hDev, FM_S8 *ps8DirName, FM_S8 *ps8FileName, FM_U32 u32Offset, FM_U32 u32Size, FM_U8 *pu8Buf)
{
	if (api.FM_CPC_FILE_ReadFile == NULL) return (FM_RET)-1;
	return api.FM_CPC_FILE_ReadFile(hDev, ps8DirName, ps8FileName, u32Offset, u32Size, pu8Buf);
}

FM_RET pkdb_FM_CPC_FILE_WriteFile(FM_HANDLE hDev, FM_S8 *ps8DirName, FM_S8 *ps8FileName, FM_U32 u32Offset, FM_U32 u32Size, FM_U8 *pu8Buf)
{
	if (api.FM_CPC_FILE_WriteFile == NULL) return (FM_RET)-1;
	return api.FM_CPC_FILE_WriteFile(hDev, ps8DirName, ps8FileName, u32Offset, u32Size, pu8Buf);
}

FM_RET pkdb_FM_CPC_ECCVerify(FM_HANDLE hDev, FM_U32 u32Alg, FM_HKEY hKey, FM_ECC_PublicKey *pPubkey, FM_U8 *pu8InBuf, FM_U32 u32InLen, FM_ECC_Signature *pSignature)
{
	if (api.FM_CPC_ECCVerify == NULL) return (FM_RET)-1;
	return api.FM_CPC_ECCVerify(hDev, u32Alg, hKey, pPubkey, pu8InBuf, u32InLen, pSignature);
}

FM_U32 pkdb_FM_CPC_HMAC_INIT_Ctx(FM_HANDLE hDev, FM_U32 u32KeyID, FM_U8 *symkey, FM_U32 symkeylen, FM_U8 *u8K0opad, PFM_CPC_SM3_CTX pSM3Ctx)
{
	if (api.FM_CPC_HMAC_INIT_Ctx == NULL) return (FM_U32)-1;
	return api.FM_CPC_HMAC_INIT_Ctx(hDev, u32KeyID, symkey, symkeylen, u8K0opad, pSM3Ctx);
}

FM_U32 pkdb_FM_CPC_HMAC_UPDATE_Ctx(FM_HANDLE hDev, FM_U8 *pu8InBuf, FM_U32 u32InLen, PFM_CPC_SM3_CTX pSM3Ctx)
{
	if (api.FM_CPC_HMAC_UPDATE_Ctx == NULL) return (FM_U32)-1;
	return api.FM_CPC_HMAC_UPDATE_Ctx(hDev, pu8InBuf, u32InLen, pSM3Ctx);
}

FM_U32 pkdb_FM_CPC_HMAC_FINAL_Ctx(FM_HANDLE hDev, FM_U8 *u8K0opad, PFM_CPC_SM3_CTX pSM3Ctx, FM_U8 *pu8HashBuf, FM_U32 *pu32HashLen)
{
	if (api.FM_CPC_HMAC_FINAL_Ctx == NULL) return (FM_U32)-1;
	return api.FM_CPC_HMAC_FINAL_Ctx(hDev, u8K0opad, pSM3Ctx, pu8HashBuf, pu32HashLen);
}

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
#include <string.h>

static char mock_device;
static char mock_session;

#define MOCK_MAX_KEY_INDEX 8192
static char mock_key_present[MOCK_MAX_KEY_INDEX];

int SDF_OpenDevice(void **phDeviceHandle)
{
	*phDeviceHandle = &mock_device;
	return 0;
}

int SDF_CloseDevice(void *hDeviceHandle)
{
	return hDeviceHandle == &mock_device ? 0 : -1;
}

int SDF_OpenSession(void *hDeviceHandle, void **phSessionHandle)
{
	if (hDeviceHandle != &mock_device) return -1;
	*phSessionHandle = &mock_session;
	return 0;
}

int SDF_CloseSession(void *hSessionHandle)
{
	return hSessionHandle == &mock_session ? 0 : -1;
}

int SDF_GenerateRandom(void *hSessionHandle, unsigned int uiLength, unsigned char *pucRandom)
{
	if (hSessionHandle != &mock_session) return -1;
	memset(pucRandom, 0x5a, uiLength);
	return 0;
}

int SDF_GetPrivateKeyAccessRight(void *hSessionHandle, unsigned int uiKeyIndex, unsigned char *pucPassword, unsigned int uiPwdLength)
{
	return 0;
}

int SDF_ReleasePrivateKeyAccessRight(void *hSessionHandle, unsigned int uiKeyIndex)
{
	return 0;
}

int SDF_HashInit(void *hSessionHandle, unsigned int uiAlgID, ECCrefPublicKey *pucPublicKey, unsigned char *pucID, unsigned int uiIDLength)
{
	return 0;
}

int SDF_HashUpdate(void *hSessionHandle, unsigned char *pucData, unsigned int uiDataLength)
{
	return 0;
}

#ifndef PKDB_OMIT_HASH_FINAL
int SDF_HashFinal(void *hSessionHandle, unsigned char *pucHash, unsigned int *puiHashLength)
{
	return 0;
}
#endif

int SDF_ExternalSign_ECC(void *hSessionHandle, unsigned int uiAlgID, ECCrefPrivateKey *pucPrivateKey, unsigned char *pucData, unsigned int uiDataLength, ECCSignature *pucSignature)
{
	return 0;
}

int SDF_ExternalVerify_ECC(void *hSessionHandle, unsigned int uiAlgID, ECCrefPublicKey *pucPublicKey, unsigned char *pucDataInput, unsigned int uiInputLength, ECCSignature *pucSignature)
{
	return 0;
}

int SDF_GenerateKeyPair_ECC(void *hSessionHandle, unsigned int uiAlgID, unsigned int uiKeyBits, ECCrefPublicKey *pucPublicKey, ECCrefPrivateKey *pucPrivateKey)
{
	return 0;
}

int SDF_ExternalEncrypt_ECC(void *hSessionHandle, unsigned int uiAlgID, ECCrefPublicKey *pucPublicKey, unsigned char *pucData, unsigned int uiDataLength, ECCCipher *pucEncData)
{
	return 0;
}

int SDF_ExternalDecrypt_ECC(void *hSessionHandle, unsigned int uiAlgID, ECCrefPrivateKey *pucPrivateKey, ECCCipher *pucEncData, unsigned char *pucData, unsigned int *puiDataLength)
{
	return 0;
}

int SDF_InternalEncrypt_ECC(void *hSessionHandle, unsigned int uiISKIndex, unsigned int uiKeyUsage, unsigned char *pucData, unsigned int uiDataLength, ECCCipher *pucEncData)
{
	return 0;
}

int SDF_InternalDecrypt_ECC(void *hSessionHandle, unsigned int uiISKIndex, unsigned int uiKeyUsage, ECCCipher *pucEncData, unsigned char *pucData, unsigned int *puiDataLength)
{
	return 0;
}

FM_RET FM_CPC_OpenDevice(FM_U8 *pu8Id, FM_U32 u32Type, FM_U32 u32Flag, FM_HANDLE *phDev)
{
	*phDev = &mock_device;
	return 0;
}

FM_RET FM_CPC_CloseDevice(FM_HANDLE hDev)
{
	return hDev == &mock_device ? 0 : -1;
}

FM_RET FM_CPC_Encrypt(FM_HANDLE hDev, FM_HKEY hKey, FM_U32 u32Alg, FM_U32 u32WorkMode, FM_U8 *pu8InBuf, FM_U32 u32InLen, FM_U8 *pu8OutBuf, FM_U32 *pu32OutLen, FM_U8 *pu8Key, FM_U32 u32KeyLen, FM_U8 *pu8IV, FM_U32 u32IVLen)
{
	return 0;
}

FM_RET FM_CPC_Decrypt(FM_HANDLE hDev, FM_HKEY hKey, FM_U32 u32Alg, FM_U32 u32WorkMode, FM_U8 *pu8InBuf, FM_U32 u32InLen, FM_U8 *pu8OutBuf, FM_U32 *pu32OutLen, FM_U8 *pu8Key, FM_U32 u32KeyLen, FM_U8 *pu8IV, FM_U32 u32IVLen)
{
	if (*pu32OutLen < u32InLen) return -1;
	memcpy(pu8OutBuf, pu8InBuf, u32InLen);
	*pu32OutLen = u32InLen;
	return 0;
}

FM_RET FM_CPC_ExportKey(FM_HANDLE hDev, FM_HKEY hKey, FM_U8 *pu8Key, FM_U32 *pu32Len)
{
	return 0;
}

FM_RET FM_CPC_GenKey(FM_HANDLE hDev, FM_U32 u32Alg, FM_U32 u32InLen, FM_HKEY *phKey, FM_U8 *pu8Key)
{
	unsigned long index = (unsigned long)*phKey;
	if (index < MOCK_MAX_KEY_INDEX) mock_key_present[index] = 1;
	if (pu8Key != NULL) memset(pu8Key, 0x11, u32InLen);
	return 0;
}

FM_RET FM_CPC_ImportKey(FM_HANDLE hDev, FM_U32 u32Alg, FM_U8 *pu8Key, FM_U32 u32KeyLen, FM_HKEY *phKey)
{
	unsigned long index = (unsigned long)*phKey;
	if (index < MOCK_MAX_KEY_INDEX) mock_key_present[index] = 1;
	return 0;
}

FM_RET FM_CPC_DelKey(FM_HANDLE hDev, FM_HKEY hKey)
{
	unsigned long index = (unsigned long)hKey;
	if (index < MOCK_MAX_KEY_INDEX) mock_key_present[index] = 0;
	return 0;
}

FM_RET FM_CPC_FILE_ReadFile(FM_HANDLE hDev, FM_S8 *ps8DirName, FM_S8 *ps8FileName, FM_U32 u32Offset, FM_U32 u32Size, FM_U8 *pu8Buf)
{
	return 0;
}

FM_RET FM_CPC_FILE_WriteFile(FM_HANDLE hDev, FM_S8 *ps8DirName, FM_S8 *ps8FileName, FM_U32 u32Offset, FM_U32 u32Size, FM_U8 *pu8Buf)
{
	return 0;
}

FM_RET FM_CPC_ECCVerify(FM_HANDLE hDev, FM_U32 u32Alg, FM_HKEY hKey, FM_ECC_PublicKey *pPubkey, FM_U8 *pu8InBuf, FM_U32 u32InLen, FM_ECC_Signature *pSignature)
{
	return 0;
}

FM_U32 FM_CPC_HMAC_INIT_Ctx(FM_HANDLE hDev, FM_U32 u32KeyID, FM_U8 *symkey, FM_U32 symkeylen, FM_U8 *u8K0opad, PFM_CPC_SM3_CTX pSM3Ctx)
{
	if (u32KeyID == (FM_U32)(unsigned long)FM_HKEY_FROM_HOST) return 0;
	if (u32KeyID < MOCK_MAX_KEY_INDEX && mock_key_present[u32KeyID]) return 0;
	return 0xf9688a0; /* FME_KEYNOTEXIST with call context bits. */
}

FM_U32 FM_CPC_HMAC_UPDATE_Ctx(FM_HANDLE hDev, FM_U8 *pu8InBuf, FM_U32 u32InLen, PFM_CPC_SM3_CTX pSM3Ctx)
{
	return 0;
}

FM_U32 FM_CPC_HMAC_FINAL_Ctx(FM_HANDLE hDev, FM_U8 *u8K0opad, PFM_CPC_SM3_CTX pSM3Ctx, FM_U8 *pu8HashBuf, FM_U32 *pu32HashLen)
{
	memset(pu8HashBuf, 0x5a, 32);
	*pu32HashLen = 32;
	return 0;
}

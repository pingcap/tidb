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

#ifndef PKDB_SM_CRYPTO_LOADER_H
#define PKDB_SM_CRYPTO_LOADER_H

#include <stddef.h>
#include "fm_def.h"
#include "fm_cpc_pub.h"
#include "fmsgd.h"

/* Called under the Go loader mutex. On success handles remain open for the
 * lifetime of the process. On failure all handles from this attempt close. */
int pkdb_crypto_load(const char *sdf_path, const char *cpc_path, char *error, size_t error_size);

/* Prefixed trampolines prevent the executable from interposing vendor symbols.
 * They may be called concurrently after pkdb_crypto_load has succeeded. */
int pkdb_SDF_OpenDevice(void **phDeviceHandle);
int pkdb_SDF_CloseDevice(void *hDeviceHandle);
int pkdb_SDF_OpenSession(void *hDeviceHandle, void **phSessionHandle);
int pkdb_SDF_CloseSession(void *hSessionHandle);
int pkdb_SDF_GenerateRandom(void *hSessionHandle, unsigned int uiLength, unsigned char *pucRandom);
int pkdb_SDF_GetPrivateKeyAccessRight(void *hSessionHandle, unsigned int uiKeyIndex, unsigned char *pucPassword, unsigned int uiPwdLength);
int pkdb_SDF_ReleasePrivateKeyAccessRight(void *hSessionHandle, unsigned int uiKeyIndex);
int pkdb_SDF_HashInit(void *hSessionHandle, unsigned int uiAlgID, ECCrefPublicKey *pucPublicKey, unsigned char *pucID, unsigned int uiIDLength);
int pkdb_SDF_HashUpdate(void *hSessionHandle, unsigned char *pucData, unsigned int uiDataLength);
int pkdb_SDF_HashFinal(void *hSessionHandle, unsigned char *pucHash, unsigned int *puiHashLength);
int pkdb_SDF_ExternalSign_ECC(void *hSessionHandle, unsigned int uiAlgID, ECCrefPrivateKey *pucPrivateKey, unsigned char *pucData, unsigned int uiDataLength, ECCSignature *pucSignature);
int pkdb_SDF_ExternalVerify_ECC(void *hSessionHandle, unsigned int uiAlgID, ECCrefPublicKey *pucPublicKey, unsigned char *pucDataInput, unsigned int uiInputLength, ECCSignature *pucSignature);
int pkdb_SDF_GenerateKeyPair_ECC(void *hSessionHandle, unsigned int uiAlgID, unsigned int uiKeyBits, ECCrefPublicKey *pucPublicKey, ECCrefPrivateKey *pucPrivateKey);
int pkdb_SDF_ExternalEncrypt_ECC(void *hSessionHandle, unsigned int uiAlgID, ECCrefPublicKey *pucPublicKey, unsigned char *pucData, unsigned int uiDataLength, ECCCipher *pucEncData);
int pkdb_SDF_ExternalDecrypt_ECC(void *hSessionHandle, unsigned int uiAlgID, ECCrefPrivateKey *pucPrivateKey, ECCCipher *pucEncData, unsigned char *pucData, unsigned int *puiDataLength);
int pkdb_SDF_InternalEncrypt_ECC(void *hSessionHandle, unsigned int uiISKIndex, unsigned int uiKeyUsage, unsigned char *pucData, unsigned int uiDataLength, ECCCipher *pucEncData);
int pkdb_SDF_InternalDecrypt_ECC(void *hSessionHandle, unsigned int uiISKIndex, unsigned int uiKeyUsage, ECCCipher *pucEncData, unsigned char *pucData, unsigned int *puiDataLength);
FM_RET pkdb_FM_CPC_OpenDevice(FM_U8 *pu8Id, FM_U32 u32Type, FM_U32 u32Flag, FM_HANDLE *phDev);
FM_RET pkdb_FM_CPC_CloseDevice(FM_HANDLE hDev);
FM_RET pkdb_FM_CPC_Encrypt(FM_HANDLE hDev, FM_HKEY hKey, FM_U32 u32Alg, FM_U32 u32WorkMode, FM_U8 *pu8InBuf, FM_U32 u32InLen, FM_U8 *pu8OutBuf, FM_U32 *pu32OutLen, FM_U8 *pu8Key, FM_U32 u32KeyLen, FM_U8 *pu8IV, FM_U32 u32IVLen);
FM_RET pkdb_FM_CPC_Decrypt(FM_HANDLE hDev, FM_HKEY hKey, FM_U32 u32Alg, FM_U32 u32WorkMode, FM_U8 *pu8InBuf, FM_U32 u32InLen, FM_U8 *pu8OutBuf, FM_U32 *pu32OutLen, FM_U8 *pu8Key, FM_U32 u32KeyLen, FM_U8 *pu8IV, FM_U32 u32IVLen);
FM_RET pkdb_FM_CPC_ExportKey(FM_HANDLE hDev, FM_HKEY hKey, FM_U8 *pu8Key, FM_U32 *pu32Len);
FM_RET pkdb_FM_CPC_GenKey(FM_HANDLE hDev, FM_U32 u32Alg, FM_U32 u32InLen, FM_HKEY *phKey, FM_U8 *pu8Key);
FM_RET pkdb_FM_CPC_ImportKey(FM_HANDLE hDev, FM_U32 u32Alg, FM_U8 *pu8Key, FM_U32 u32KeyLen, FM_HKEY *phKey);
FM_RET pkdb_FM_CPC_DelKey(FM_HANDLE hDev, FM_HKEY hKey);
FM_RET pkdb_FM_CPC_FILE_ReadFile(FM_HANDLE hDev, FM_S8 *ps8DirName, FM_S8 *ps8FileName, FM_U32 u32Offset, FM_U32 u32Size, FM_U8 *pu8Buf);
FM_RET pkdb_FM_CPC_FILE_WriteFile(FM_HANDLE hDev, FM_S8 *ps8DirName, FM_S8 *ps8FileName, FM_U32 u32Offset, FM_U32 u32Size, FM_U8 *pu8Buf);
FM_RET pkdb_FM_CPC_ECCVerify(FM_HANDLE hDev, FM_U32 u32Alg, FM_HKEY hKey, FM_ECC_PublicKey *pPubkey, FM_U8 *pu8InBuf, FM_U32 u32InLen, FM_ECC_Signature *pSignature);
FM_U32 pkdb_FM_CPC_HMAC_INIT_Ctx(FM_HANDLE hDev, FM_U32 u32KeyID, FM_U8 *symkey, FM_U32 symkeylen, FM_U8 *u8K0opad, PFM_CPC_SM3_CTX pSM3Ctx);
FM_U32 pkdb_FM_CPC_HMAC_UPDATE_Ctx(FM_HANDLE hDev, FM_U8 *pu8InBuf, FM_U32 u32InLen, PFM_CPC_SM3_CTX pSM3Ctx);
FM_U32 pkdb_FM_CPC_HMAC_FINAL_Ctx(FM_HANDLE hDev, FM_U8 *u8K0opad, PFM_CPC_SM3_CTX pSM3Ctx, FM_U8 *pu8HashBuf, FM_U32 *pu32HashLen);

#endif

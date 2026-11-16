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

#ifndef PKDB_USBKEY_RUNTIME_LOADER_H
#define PKDB_USBKEY_RUNTIME_LOADER_H

#include <stddef.h>
#include <stdint.h>

/* Loads the vendor UKey API on first use. The handle stays open for the
 * lifetime of the process. On failure nothing is retained and the call may be
 * retried after the environment is fixed. */
int pkdb_usbkey_load(const char *library_path, char *error, size_t error_size);

/* Prefixed trampolines prevent the executable from interposing vendor symbols.
 * They may be called concurrently after pkdb_usbkey_load has succeeded.
 * Signatures mirror fm_sic_pub.h. */
int pkdb_FM_SIC_OpenDevice(const unsigned char *pu8Id, uint32_t u32Type, uint32_t u32Flag, void **phDev);
int pkdb_FM_SIC_OpenBySerial(const char *ps8Serial, uint32_t u32Type, unsigned char u8DevIndex, void **phDev);
int pkdb_FM_SIC_EnumDevice(uint32_t u32EnumType, unsigned char *pu8SerialList, uint32_t *pu32ListLen);
int pkdb_FM_SIC_CloseDevice(void *hDev);
int pkdb_FM_SIC_GenRandom(void *hDev, uint32_t u32Len, unsigned char *pu8Random);
int pkdb_FM_SIC_USER_Login(void *hDev, uint32_t u32Type, const unsigned char *pu8PinBuf, uint32_t u32PinLen,
                           void **phUser, uint32_t *pu32RetryNum);
int pkdb_FM_SIC_USER_Logout(void *hDev, void *hUser);
int pkdb_FM_SIC_GenECCKeypair(void *hDev, uint32_t u32Alg, uint32_t *pu32KeyIndex, void *pPubkey, void *pPrikey);
int pkdb_FM_SIC_ExportECCKeypair(void *hDev, uint32_t u32KeyIndex, void *pPubkey, void *pPrikey);
int pkdb_FM_SIC_ECCSign(void *hDev, uint32_t u32Alg, uint32_t u32KeyIndex, const unsigned char *pu8In,
                        uint32_t u32InLen, void *pPrikey, void *pSignature);
int pkdb_FM_SIC_ECCVerify(void *hDev, uint32_t u32Alg, uint32_t u32KeyIndex, void *pPubkey,
                          const unsigned char *pu8In, uint32_t u32InLen, void *pSignature);
int pkdb_FM_SIC_GetErrInfo(uint32_t u32LanFlag, uint32_t u32ErrCode, uint32_t *pu32Len, char *ps8Info);

/* Certificate containers. */
int pkdb_FM_SIC_ContainerWrite(void *hDev, uint32_t u32Flag, const char *ps8ContainerName,
                               const unsigned char *pu8Data, uint32_t u32DataLen);
int pkdb_FM_SIC_ContainerWriteECCCert(void *hDev, uint32_t u32Flag, const char *ps8ContainerName,
                                      const unsigned char *pu8Data, uint32_t u32DataLen);
int pkdb_FM_SIC_ContainerRead(void *hDev, uint32_t u32Flag, const char *ps8ContainerName,
                              unsigned char *pu8Data, uint32_t *pu32DataLen);
int pkdb_FM_SIC_ContainerDelete(void *hDev, const char *ps8ContainerName);
int pkdb_FM_SIC_ContainerEnum(void *hDev, unsigned char *pu8ContainerNames, uint32_t *pu32ContainerNamesLen);
int pkdb_FM_SIC_ContainerInfo(void *hDev, const char *ps8ContainerName, uint32_t *pu32ContainerType);

#endif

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

#include "pkdb_usbkey_runtime_loader.h"

#include <dlfcn.h>
#include <stdio.h>

/* Typedefs mirror the official prototypes in include/fm_sic_pub.h. */
typedef int (*open_device_fn)(const unsigned char *, uint32_t, uint32_t, void **);
typedef int (*open_by_serial_fn)(const char *, uint32_t, unsigned char, void **);
typedef int (*enum_device_fn)(uint32_t, unsigned char *, uint32_t *);
typedef int (*close_device_fn)(void *);
typedef int (*gen_random_fn)(void *, uint32_t, unsigned char *);
typedef int (*user_login_fn)(void *, uint32_t, const unsigned char *, uint32_t, void **, uint32_t *);
typedef int (*user_logout_fn)(void *, void *);
typedef int (*gen_ecc_keypair_fn)(void *, uint32_t, uint32_t *, void *, void *);
typedef int (*export_ecc_keypair_fn)(void *, uint32_t, void *, void *);
typedef int (*ecc_sign_fn)(void *, uint32_t, uint32_t, const unsigned char *, uint32_t, void *, void *);
typedef int (*ecc_verify_fn)(void *, uint32_t, uint32_t, void *, const unsigned char *, uint32_t, void *);
typedef int (*get_err_info_fn)(uint32_t, uint32_t, uint32_t *, char *);
typedef int (*container_write_fn)(void *, uint32_t, const char *, const unsigned char *, uint32_t);
typedef int (*container_read_fn)(void *, uint32_t, const char *, unsigned char *, uint32_t *);
typedef int (*container_delete_fn)(void *, const char *);
typedef int (*container_enum_fn)(void *, unsigned char *, uint32_t *);
typedef int (*container_info_fn)(void *, const char *, uint32_t *);

struct usbkey_api {
	open_device_fn open_device;
	open_by_serial_fn open_by_serial;
	enum_device_fn enum_device;
	close_device_fn close_device;
	gen_random_fn gen_random;
	user_login_fn user_login;
	user_logout_fn user_logout;
	gen_ecc_keypair_fn gen_ecc_keypair;
	export_ecc_keypair_fn export_ecc_keypair;
	ecc_sign_fn ecc_sign;
	ecc_verify_fn ecc_verify;
	get_err_info_fn get_err_info;
	container_write_fn container_write;
	container_write_fn container_write_ecc_cert;
	container_read_fn container_read;
	container_delete_fn container_delete;
	container_enum_fn container_enum;
	container_info_fn container_info;
};

static struct usbkey_api usbkey_api;

#define RESOLVE(handle, field, name) \
	do { \
		dlerror(); \
		candidate.field = (void *)dlsym(handle, name); \
		reason = dlerror(); \
		if (reason != NULL || candidate.field == NULL) { \
			snprintf(error, error_size, "resolve %s: %s", name, reason == NULL ? "null symbol" : reason); \
			goto fail; \
		} \
	} while (0)

int pkdb_usbkey_load(const char *library_path, char *error, size_t error_size)
{
	if (usbkey_api.open_device != NULL) {
		return 0;
	}
	struct usbkey_api candidate = {0};
	void *handle = dlopen(library_path, RTLD_NOW | RTLD_LOCAL);
	const char *reason;
	if (handle == NULL) {
		snprintf(error, error_size, "load UKey library %s: %s", library_path, dlerror());
		return -1;
	}
	RESOLVE(handle, open_device, "FM_SIC_OpenDevice");
	RESOLVE(handle, open_by_serial, "FM_SIC_OpenBySerial");
	RESOLVE(handle, enum_device, "FM_SIC_EnumDevice");
	RESOLVE(handle, close_device, "FM_SIC_CloseDevice");
	RESOLVE(handle, gen_random, "FM_SIC_GenRandom");
	RESOLVE(handle, user_login, "FM_SIC_USER_Login");
	RESOLVE(handle, user_logout, "FM_SIC_USER_Logout");
	RESOLVE(handle, gen_ecc_keypair, "FM_SIC_GenECCKeypair");
	RESOLVE(handle, export_ecc_keypair, "FM_SIC_ExportECCKeypair");
	RESOLVE(handle, ecc_sign, "FM_SIC_ECCSign");
	RESOLVE(handle, ecc_verify, "FM_SIC_ECCVerify");
	RESOLVE(handle, get_err_info, "FM_SIC_GetErrInfo");
	RESOLVE(handle, container_write, "FM_SIC_ContainerWrite");
	RESOLVE(handle, container_write_ecc_cert, "FM_SIC_ContainerWriteECCCert");
	RESOLVE(handle, container_read, "FM_SIC_ContainerRead");
	RESOLVE(handle, container_delete, "FM_SIC_ContainerDelete");
	RESOLVE(handle, container_enum, "FM_SIC_ContainerEnum");
	RESOLVE(handle, container_info, "FM_SIC_ContainerInfo");
	usbkey_api = candidate;
	/* Keep the dlopen reference until process exit. The vendor library owns
	 * process-global state that must stay valid while devices are in use. */
	return 0;
fail:
	dlclose(handle);
	return -1;
}

int pkdb_FM_SIC_OpenDevice(const unsigned char *pu8Id, uint32_t u32Type, uint32_t u32Flag, void **phDev)
{
	if (usbkey_api.open_device == NULL) return -1;
	return usbkey_api.open_device(pu8Id, u32Type, u32Flag, phDev);
}

int pkdb_FM_SIC_OpenBySerial(const char *ps8Serial, uint32_t u32Type, unsigned char u8DevIndex, void **phDev)
{
	if (usbkey_api.open_by_serial == NULL) return -1;
	return usbkey_api.open_by_serial(ps8Serial, u32Type, u8DevIndex, phDev);
}

int pkdb_FM_SIC_EnumDevice(uint32_t u32EnumType, unsigned char *pu8SerialList, uint32_t *pu32ListLen)
{
	if (usbkey_api.enum_device == NULL) return -1;
	return usbkey_api.enum_device(u32EnumType, pu8SerialList, pu32ListLen);
}

int pkdb_FM_SIC_CloseDevice(void *hDev)
{
	if (usbkey_api.close_device == NULL) return -1;
	return usbkey_api.close_device(hDev);
}

int pkdb_FM_SIC_GenRandom(void *hDev, uint32_t u32Len, unsigned char *pu8Random)
{
	if (usbkey_api.gen_random == NULL) return -1;
	return usbkey_api.gen_random(hDev, u32Len, pu8Random);
}

int pkdb_FM_SIC_USER_Login(void *hDev, uint32_t u32Type, const unsigned char *pu8PinBuf, uint32_t u32PinLen,
                           void **phUser, uint32_t *pu32RetryNum)
{
	if (usbkey_api.user_login == NULL) return -1;
	return usbkey_api.user_login(hDev, u32Type, pu8PinBuf, u32PinLen, phUser, pu32RetryNum);
}

int pkdb_FM_SIC_USER_Logout(void *hDev, void *hUser)
{
	if (usbkey_api.user_logout == NULL) return -1;
	return usbkey_api.user_logout(hDev, hUser);
}

int pkdb_FM_SIC_GenECCKeypair(void *hDev, uint32_t u32Alg, uint32_t *pu32KeyIndex, void *pPubkey, void *pPrikey)
{
	if (usbkey_api.gen_ecc_keypair == NULL) return -1;
	return usbkey_api.gen_ecc_keypair(hDev, u32Alg, pu32KeyIndex, pPubkey, pPrikey);
}

int pkdb_FM_SIC_ExportECCKeypair(void *hDev, uint32_t u32KeyIndex, void *pPubkey, void *pPrikey)
{
	if (usbkey_api.export_ecc_keypair == NULL) return -1;
	return usbkey_api.export_ecc_keypair(hDev, u32KeyIndex, pPubkey, pPrikey);
}

int pkdb_FM_SIC_ECCSign(void *hDev, uint32_t u32Alg, uint32_t u32KeyIndex, const unsigned char *pu8In,
                        uint32_t u32InLen, void *pPrikey, void *pSignature)
{
	if (usbkey_api.ecc_sign == NULL) return -1;
	return usbkey_api.ecc_sign(hDev, u32Alg, u32KeyIndex, pu8In, u32InLen, pPrikey, pSignature);
}

int pkdb_FM_SIC_ECCVerify(void *hDev, uint32_t u32Alg, uint32_t u32KeyIndex, void *pPubkey,
                          const unsigned char *pu8In, uint32_t u32InLen, void *pSignature)
{
	if (usbkey_api.ecc_verify == NULL) return -1;
	return usbkey_api.ecc_verify(hDev, u32Alg, u32KeyIndex, pPubkey, pu8In, u32InLen, pSignature);
}

int pkdb_FM_SIC_GetErrInfo(uint32_t u32LanFlag, uint32_t u32ErrCode, uint32_t *pu32Len, char *ps8Info)
{
	if (usbkey_api.get_err_info == NULL) return -1;
	return usbkey_api.get_err_info(u32LanFlag, u32ErrCode, pu32Len, ps8Info);
}

int pkdb_FM_SIC_ContainerWrite(void *hDev, uint32_t u32Flag, const char *ps8ContainerName,
                               const unsigned char *pu8Data, uint32_t u32DataLen)
{
	if (usbkey_api.container_write == NULL) return -1;
	return usbkey_api.container_write(hDev, u32Flag, ps8ContainerName, pu8Data, u32DataLen);
}

int pkdb_FM_SIC_ContainerWriteECCCert(void *hDev, uint32_t u32Flag, const char *ps8ContainerName,
                                      const unsigned char *pu8Data, uint32_t u32DataLen)
{
	if (usbkey_api.container_write_ecc_cert == NULL) return -1;
	return usbkey_api.container_write_ecc_cert(hDev, u32Flag, ps8ContainerName, pu8Data, u32DataLen);
}

int pkdb_FM_SIC_ContainerRead(void *hDev, uint32_t u32Flag, const char *ps8ContainerName,
                              unsigned char *pu8Data, uint32_t *pu32DataLen)
{
	if (usbkey_api.container_read == NULL) return -1;
	return usbkey_api.container_read(hDev, u32Flag, ps8ContainerName, pu8Data, pu32DataLen);
}

int pkdb_FM_SIC_ContainerDelete(void *hDev, const char *ps8ContainerName)
{
	if (usbkey_api.container_delete == NULL) return -1;
	return usbkey_api.container_delete(hDev, ps8ContainerName);
}

int pkdb_FM_SIC_ContainerEnum(void *hDev, unsigned char *pu8ContainerNames, uint32_t *pu32ContainerNamesLen)
{
	if (usbkey_api.container_enum == NULL) return -1;
	return usbkey_api.container_enum(hDev, pu8ContainerNames, pu32ContainerNamesLen);
}

int pkdb_FM_SIC_ContainerInfo(void *hDev, const char *ps8ContainerName, uint32_t *pu32ContainerType)
{
	if (usbkey_api.container_info == NULL) return -1;
	return usbkey_api.container_info(hDev, ps8ContainerName, pu32ContainerType);
}

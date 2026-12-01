#!/bin/sh
# Copyright 2026 PingCAP, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Build the static GmSSL library consumed by the cgo code in this package.
# Invoked by `go generate ./pkg/util/pkdb_smsoft/...` (see generate.go) and
# wrapped by `make gmssl-build`; safe to re-run: it skips work when the
# artifacts are already present. The outputs are gitignored:
#
#   gmssl-libs/include/            GmSSL headers (shared by all archs)
#   gmssl-libs/<goos>-<goarch>/libgmssl.a
#
# The library is compiled directly with the host C compiler (cc) instead of
# CMake: GmSSL is a plain C project, the submodule gitlink pins the exact
# sources, and CI images do not ship a usable cmake. The source list and
# the -DENABLE_* set below mirror GmSSL 3.2.0's default CMake configuration
# (Release, static, -fPIC, all default options ON); revisit both whenever
# the third_party/gmssl gitlink moves. The six layout macros that enlarge
# X509_KEY/X509_SIGNATURE (ENABLE_SM9/SECP256R1/LMS/XMSS/SPHINCS/KYBER) are
# part of this set and must also stay in the #cgo CFLAGS lines of gmssl.go
# and gmx509/gmx509_gmssl.go, whose ABI probe fails fast on drift.
#
# The archive is post-processed with objcopy to rename GmSSL's SHA-512/224
# and SHA-512/256 entry points to a private prefix. The Ultra server links
# both libgmssl.a and libtikv.a, and libtikv.a embeds an OpenSSL copy that
# also defines sha512_224_init/sha512_256_init; without isolation the final
# link fails with "multiple definition". We never call those two variants,
# and renaming only the colliding symbols keeps GmSSL's own references
# self-consistent while external callers still resolve to OpenSSL. objcopy
# is idempotent, so re-running on an already-processed archive is a no-op.

set -e

cd "$(dirname "$0")"

GmSSL_SRC=../../../third_party/gmssl
GmSSL_LIBS=gmssl-libs

if ! command -v go >/dev/null 2>&1; then
	echo "ERROR: go is required to build GmSSL (GOOS/GOARCH resolution)" >&2
	exit 1
fi
arch="$(go env GOOS)-$(go env GOARCH)"
lib="$GmSSL_LIBS/$arch/libgmssl.a"

if ! command -v objcopy >/dev/null 2>&1; then
	echo "ERROR: objcopy (binutils) is required to isolate GmSSL SHA-512 symbols from OpenSSL" >&2
	exit 1
fi

# Keep GmSSL's SHA-512/224 and SHA-512/256 definitions out of the shared
# symbol namespace (see the file header). Applied in place; repeated runs
# leave an already-renamed archive unchanged.
isolate_symbols() {
	objcopy \
		--redefine-sym sha512_224_init=gmssl_sha512_224_init \
		--redefine-sym sha512_256_init=gmssl_sha512_256_init \
		"$1"
}

if [ -f "$lib" ] && [ -f "$GmSSL_LIBS/include/gmssl/sm2.h" ]; then
	isolate_symbols "$lib"
	echo ">> GmSSL $arch already built: $lib (run 'make gmssl-clean' to rebuild)"
	exit 0
fi

if [ ! -f "$GmSSL_SRC/CMakeLists.txt" ]; then
	echo ">> initializing $GmSSL_SRC submodule"
	root=$(git rev-parse --show-toplevel 2>/dev/null) || {
		echo "ERROR: not a git checkout; run 'git submodule update --init --recursive' from the repo root" >&2
		exit 1
	}
	git -C "$root" submodule update --init --recursive third_party/gmssl || {
		echo "ERROR: cannot init third_party/gmssl; run 'git submodule update --init --recursive' from the repo root" >&2
		exit 1
	}
fi

if ! command -v cc >/dev/null 2>&1; then
	echo "ERROR: a C compiler (cc/gcc/clang) is required to build libgmssl.a (cgo needs one anyway)" >&2
	exit 1
fi

src=$(cd "$GmSSL_SRC" && pwd)
objdir="$GmSSL_LIBS/build-$arch"

# GmSSL 3.2.0 default-ON configuration (see the file header comment).
defines="-DENABLE_AES -DENABLE_AES_CCM -DENABLE_ASM_UNDERSCORE_PREFIX -DENABLE_CMS -DENABLE_GHASH -DENABLE_KYBER -DENABLE_LMS -DENABLE_SDF -DENABLE_SECP256R1 -DENABLE_SHA1 -DENABLE_SHA2 -DENABLE_SKF -DENABLE_SM4_CBC_MAC -DENABLE_SM4_CCM -DENABLE_SM4_CFB -DENABLE_SM4_ECB -DENABLE_SM4_OFB -DENABLE_SM4_XTS -DENABLE_SM9 -DENABLE_SPHINCS -DENABLE_SPHINCS_CROSSCHECK -DENABLE_TLS -DENABLE_XMSS -DENABLE_XMSS_CROSSCHECK -DENABLE_ZUC"
sources="aes aes_modes asn1 base64 block_cipher bn chacha20 cms debug digest ec ecdh ecdsa file gf128 ghash hex hkdf hmac http kyber lms ocsp pbkdf2 pem pkcs8 rand_unix rsa sct secp256r1 secp256r1_key sha1 sha256 sha256_hmac sha512 sm2_enc sm2_exch sm2_key sm2_sign sm2_z256 sm2_z256_table sm3 sm3_digest sm3_hmac sm3_kdf sm3_pbkdf2 sm4 sm4_cbc sm4_cbc_mac sm4_cbc_sm3_hmac sm4_ccm sm4_cfb sm4_ctr sm4_ctr_sm3_hmac sm4_ecb sm4_gcm sm4_ofb sm4_xts sm9_enc sm9_exch sm9_key sm9_sign sm9_z256 sm9_z256_table socket sphincs tlcp tls tls12 tls13 tls_alpn tls_cert tls_cookie tls_ext tls_ocsp tls_psk tls_sct tls_sni tls_trace tls_vrf version x509_alg x509_cer x509_crl x509_ext x509_key x509_new x509_req x509_vrf xmss zuc zuc_modes"

jobs=4
if command -v nproc >/dev/null 2>&1; then
	jobs=$(nproc)
elif sysctl -n hw.ncpu >/dev/null 2>&1; then
	jobs=$(sysctl -n hw.ncpu)
fi

echo ">> building GmSSL from $src for $arch (static, $jobs jobs)"
rm -rf "$objdir"
mkdir -p "$objdir"

# shellcheck disable=SC2086
printf '%s\n' $sources | xargs -P "$jobs" -I FILE \
	cc $defines -O3 -DNDEBUG -fPIC -I"$src/include" -I"$src/src" \
	-c "$src/src/FILE.c" -o "$objdir/FILE.o"

ar rcs "$objdir/libgmssl.a" $(printf '%s\n' $sources | sed "s|^|$objdir/|; s|\$|.o|")

# Place the archive and the headers. The object dir is removed so CI
# workspace caches stay small.
rm -rf "$GmSSL_LIBS/$arch" "$GmSSL_LIBS/include"
mkdir -p "$GmSSL_LIBS/$arch"
cp "$objdir/libgmssl.a" "$lib"
isolate_symbols "$lib"
cp -r "$src/include" "$GmSSL_LIBS/include"
rm -rf "$objdir"

echo ">> GmSSL ready: $GmSSL_LIBS/include + $lib"

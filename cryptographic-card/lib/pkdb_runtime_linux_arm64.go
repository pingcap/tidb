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

package sdfapi

/*
#cgo CFLAGS: -I ${SRCDIR}/include/
#cgo LDFLAGS: -ldl
#include <stdlib.h>
#include "pkdb_runtime_loader.h"
*/
import "C"

import (
	"fmt"
	"unsafe"
)

func loadLibraries(sdfPath, cpcPath string) error {
	sdf := C.CString(sdfPath)
	defer C.free(unsafe.Pointer(sdf))
	cpc := C.CString(cpcPath)
	defer C.free(unsafe.Pointer(cpc))
	var message [1024]C.char
	if C.pkdb_crypto_load(sdf, cpc, &message[0], C.size_t(len(message))) != 0 {
		return fmt.Errorf("SM crypto: %s", C.GoString(&message[0]))
	}
	return nil
}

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

import (
	"fmt"
	"strings"
	"sync"

	"go.uber.org/zap"
)

var libraryState struct {
	sync.Mutex
	loaded  bool
	sdfPath string
	cpcPath string
}

// LoadLibraries resolves the vendor SDF and CPC APIs on first use. It does not
// open a device. Empty paths use the system loader's search path. A successful
// load is kept for the lifetime of the process; changing paths requires a
// restart. Failed loads are cleaned up and may be retried.
func LoadLibraries(sdfPath, cpcPath string) (err error) {
	if sdfPath == "" {
		sdfPath = "libsgd.so"
	}
	if cpcPath == "" {
		cpcPath = "libfmpcie7api.so"
	}
	if strings.ContainsRune(sdfPath, '\x00') || strings.ContainsRune(cpcPath, '\x00') {
		return fmt.Errorf("SM crypto library paths must not contain NUL bytes")
	}
	libraryState.Lock()
	defer libraryState.Unlock()
	if libraryState.loaded {
		if libraryState.sdfPath != sdfPath || libraryState.cpcPath != cpcPath {
			return fmt.Errorf("SM crypto libraries are already loaded; changing library paths requires a restart")
		}
		return nil
	}
	// Log only actual load attempts so the already-loaded fast path stays quiet.
	start := logCardCallStart("SM crypto library load", zap.String("sdf_library", sdfPath), zap.String("cpc_library", cpcPath))
	defer func() {
		logCardCallEnd("SM crypto library load", start, 0, err, zap.String("sdf_library", sdfPath), zap.String("cpc_library", cpcPath))
	}()
	if err := loadLibraries(sdfPath, cpcPath); err != nil {
		return err
	}
	libraryState.loaded = true
	libraryState.sdfPath = sdfPath
	libraryState.cpcPath = cpcPath
	return nil
}

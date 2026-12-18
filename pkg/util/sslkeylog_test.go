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

//go:build sslkeylog

package util

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestOpenSSLKeyLogFileRestrictsExistingFile(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix permissions")
	}
	path := filepath.Join(t.TempDir(), "keylog.txt")
	require.NoError(t, os.WriteFile(path, nil, 0644))
	require.NoError(t, os.Chmod(path, 0644))

	f, err := openSSLKeyLogFile(path)
	require.NoError(t, err)
	defer f.Close()
	fi, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0600), fi.Mode().Perm())
}

func TestBestEffortKeyLogWriterIgnoresErrors(t *testing.T) {
	f, err := os.Create(filepath.Join(t.TempDir(), "keylog.txt"))
	require.NoError(t, err)
	require.NoError(t, f.Close())

	// Writing to a closed file fails; the writer must still report success
	// so that crypto/tls does not abort the handshake.
	n, err := bestEffortKeyLogWriter{f: f}.Write([]byte("CLIENT_RANDOM x y\n"))
	require.NoError(t, err)
	require.Equal(t, 18, n)
}

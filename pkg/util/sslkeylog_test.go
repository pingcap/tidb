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

//go:build sslkeylog && !windows

package util

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestOpenSSLKeyLogFileRestrictsExistingFile(t *testing.T) {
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

func TestOpenSSLKeyLogFileRejectsFIFO(t *testing.T) {
	path := filepath.Join(t.TempDir(), "keylog.fifo")
	require.NoError(t, syscall.Mkfifo(path, 0600))

	// Opening a FIFO with no reader for writing blocks, so this must fail
	// before reaching OpenFile.
	done := make(chan error, 1)
	go func() {
		f, err := openSSLKeyLogFile(path)
		if f != nil {
			_ = f.Close()
		}
		done <- err
	}()
	select {
	case err := <-done:
		require.ErrorContains(t, err, "not a regular file")
	case <-time.After(10 * time.Second):
		t.Fatal("openSSLKeyLogFile blocked on a FIFO")
	}
}

func TestOpenSSLKeyLogPathRejectsSymlink(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "target.txt")
	require.NoError(t, os.WriteFile(target, nil, 0644))
	link := filepath.Join(dir, "keylog.txt")
	require.NoError(t, os.Symlink(target, link))

	// The target itself can be opened, so the failure below is caused by the
	// symlink. The errno is not checked because it differs per platform:
	// ELOOP on Linux and macOS, EMLINK on FreeBSD, EFTYPE on NetBSD.
	f, err := openSSLKeyLogPath(target)
	require.NoError(t, err)
	require.NoError(t, f.Close())

	// openSSLKeyLogFile rejects a symlink with Lstat first; call the open
	// directly to cover a symlink swapped in after that check.
	f, err = openSSLKeyLogPath(link)
	if f != nil {
		_ = f.Close()
	}
	require.Error(t, err)

	_, err = openSSLKeyLogFile(link)
	require.ErrorContains(t, err, "not a regular file")
}

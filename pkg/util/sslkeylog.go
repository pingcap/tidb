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
	"io"
	"os"
	"sync"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"go.uber.org/zap"
)

var (
	sslKeyLogOnce         sync.Once
	sslKeyLogFile         *os.File
	sslKeyLogWriteErrOnce sync.Once
)

// sslKeyLogWriter returns a writer for the file named by the SSLKEYLOGFILE
// environment variable, or nil when it is unset. The file receives TLS secrets
// in NSS key log format so tools like Wireshark can decrypt captured traffic.
// It is opened once and shared, so that reloading TLS does not leak handles.
//
// This is only compiled in with the sslkeylog build tag, so that regular
// builds can never write TLS secrets to disk. To enable it, build with:
//
//	make server_keylog
//
// which writes bin/tidb-server-keylog, or pass -tags sslkeylog to go build.
// Bazel builds never include this file. Then start the server with
// SSLKEYLOGFILE=/path/to/keylog.txt set.
func sslKeyLogWriter() io.Writer {
	sslKeyLogOnce.Do(func() {
		path := os.Getenv("SSLKEYLOGFILE")
		if path == "" {
			return
		}
		f, err := openSSLKeyLogFile(path)
		if err != nil {
			logutil.BgLogger().Warn("could not open SSLKEYLOGFILE", zap.String("path", path), zap.Error(err))
			return
		}
		logutil.BgLogger().Warn("writing TLS secrets to SSLKEYLOGFILE, do not use this in production", zap.String("path", path))
		sslKeyLogFile = f
	})
	if sslKeyLogFile == nil {
		return nil
	}
	return bestEffortKeyLogWriter{f: sslKeyLogFile}
}

// openSSLKeyLogFile opens path for appending and makes sure only the owner can
// read it. The mode passed to OpenFile only applies when the file is created,
// so an existing file that others can read is restricted to 0600 before any
// secret is written to it; if that fails the file is not used.
//
// Only regular files are accepted. The path is checked before opening because
// opening a FIFO for writing blocks until a reader appears, which would stall
// server startup; it is checked again after opening in case it was replaced.
// The file is also opened with O_NONBLOCK (where available), so that a FIFO
// swapped in between the check and the open fails instead of blocking.
func openSSLKeyLogFile(path string) (*os.File, error) {
	if fi, err := os.Lstat(path); err == nil {
		if !fi.Mode().IsRegular() {
			return nil, errors.Errorf("SSLKEYLOGFILE is not a regular file: %s", fi.Mode().Type())
		}
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_APPEND|sslKeyLogNonblock, 0600)
	if err != nil {
		return nil, err
	}
	fi, err := f.Stat()
	if err == nil && !fi.Mode().IsRegular() {
		err = errors.Errorf("SSLKEYLOGFILE is not a regular file: %s", fi.Mode().Type())
	}
	if err == nil && fi.Mode().Perm()&0077 != 0 {
		err = f.Chmod(0600)
	}
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	return f, nil
}

// bestEffortKeyLogWriter reports success even when a write fails. crypto/tls
// aborts the handshake when the key log writer returns an error, and the key
// log is only a debugging aid, so it must never cause a connection to be
// rejected. The first failure is logged.
type bestEffortKeyLogWriter struct{ f *os.File }

func (w bestEffortKeyLogWriter) Write(p []byte) (int, error) {
	if _, err := w.f.Write(p); err != nil {
		sslKeyLogWriteErrOnce.Do(func() {
			logutil.BgLogger().Warn("could not write to SSLKEYLOGFILE, TLS secrets are not logged", zap.Error(err))
		})
	}
	return len(p), nil
}

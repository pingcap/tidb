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

	"github.com/pingcap/tidb/pkg/util/logutil"
	"go.uber.org/zap"
)

var (
	sslKeyLogOnce sync.Once
	sslKeyLogFile *os.File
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
		f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0600)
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
	return sslKeyLogFile
}

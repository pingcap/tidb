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
	"syscall"
)

// openSSLKeyLogPath opens path for appending, creating it with mode 0600.
//
// O_NONBLOCK makes opening a FIFO for writing fail with ENXIO instead of
// blocking when it has no reader; it has no effect on regular files.
// O_NOFOLLOW makes the open fail if path is a symlink, so a symlink swapped in
// after the Lstat check in openSSLKeyLogFile cannot redirect the secrets or
// the later chmod to another file.
func openSSLKeyLogPath(path string) (*os.File, error) {
	return os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_APPEND|syscall.O_NONBLOCK|syscall.O_NOFOLLOW, 0600)
}

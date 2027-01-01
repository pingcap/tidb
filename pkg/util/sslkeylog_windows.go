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

	"github.com/pingcap/errors"
)

// openSSLKeyLogPath always fails on Windows. There the file mode does not set
// an ACL: a new file inherits the ACL of its directory and Chmod(0600) only
// clears the read-only attribute, so the file could be readable by other
// accounts. Rather than write TLS secrets to such a file, SSLKEYLOGFILE is not
// supported on Windows.
func openSSLKeyLogPath(string) (*os.File, error) {
	return nil, errors.New("SSLKEYLOGFILE is not supported on Windows: the file cannot be restricted to its owner")
}

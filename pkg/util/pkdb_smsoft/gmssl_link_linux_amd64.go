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

//go:build cgo && linux && amd64

package smsoft

// Link the static GmSSL archive produced by `go generate ./pkg/util/pkdb_smsoft/...`
// (or `make gmssl-build`). When the archive is missing the linker reports
// `cannot find -lgmssl`; gmssl-libs/README.md (checked in) explains how to
// build it.

/*
#cgo LDFLAGS: -L${SRCDIR}/gmssl-libs/linux-amd64 -lgmssl
*/
import "C"

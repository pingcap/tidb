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

package compressedio

import "io"

// CompressType is a test stub.
type CompressType uint8

// Snappy is a test stub compression type.
const Snappy CompressType = 1

// DecompressConfig is a test stub.
type DecompressConfig struct{}

type stubReadCloser struct{ io.Reader }

func (stubReadCloser) Close() error { return nil }

// NewReader is a test stub for compressedio.NewReader (which does NOT close its underlying reader).
func NewReader(_ CompressType, _ DecompressConfig, r io.Reader) (io.ReadCloser, error) {
	return stubReadCloser{r}, nil
}

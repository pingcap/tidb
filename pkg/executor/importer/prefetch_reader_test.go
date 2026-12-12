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

package importer

import (
	"bytes"
	"io"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPrefetchReadSeekCloser(t *testing.T) {
	data := make([]byte, 3*prefetchBlockSize+12345)
	for i := range data {
		data[i] = byte((i*31 + 7) & 0xff)
	}

	// 1. Full sequential read matches byte-for-byte.
	r := newPrefetchReadSeekCloser(bytesReadSeekCloser{bytes.NewReader(data)})
	got, err := io.ReadAll(r)
	require.NoError(t, err)
	require.Equal(t, data, got)
	require.NoError(t, r.Close())

	// 2. Seek before first Read (lazy start), then partial read, then SeekCurrent & SeekStart.
	r2 := newPrefetchReadSeekCloser(bytesReadSeekCloser{bytes.NewReader(data)})
	pos, err := r2.Seek(500, io.SeekStart)
	require.NoError(t, err)
	require.Equal(t, int64(500), pos)

	buf := make([]byte, 1000)
	_, err = io.ReadFull(r2, buf)
	require.NoError(t, err)
	require.Equal(t, data[500:1500], buf)

	pos, err = r2.Seek(200, io.SeekCurrent)
	require.NoError(t, err)
	require.Equal(t, int64(1700), pos)

	_, err = io.ReadFull(r2, buf)
	require.NoError(t, err)
	require.Equal(t, data[1700:2700], buf)

	require.NoError(t, r2.Close())
}

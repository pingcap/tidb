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

package mydump

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"testing"

	"github.com/pingcap/tidb/pkg/objstore/compressedio"
	"github.com/pingcap/tidb/pkg/objstore/objectio"
	"github.com/pingcap/tidb/pkg/objstore/storeapi"
	"github.com/stretchr/testify/require"
)

type trackingObjReader struct {
	*bytes.Reader
	readErr    error
	seekErr    error
	closeCount int
}

func (r *trackingObjReader) Read(p []byte) (int, error) {
	if r.readErr != nil {
		return 0, r.readErr
	}
	return r.Reader.Read(p)
}

func (r *trackingObjReader) Seek(offset int64, whence int) (int64, error) {
	if r.seekErr != nil {
		return 0, r.seekErr
	}
	return r.Reader.Seek(offset, whence)
}

func (r *trackingObjReader) Close() error {
	r.closeCount++
	return nil
}

func (r *trackingObjReader) GetFileSize() (int64, error) {
	return r.Size(), nil
}

type trackingWrapperReader struct {
	objectio.Reader
	readErr    error
	closeCount *int
}

func (w *trackingWrapperReader) Read(p []byte) (int, error) {
	if w.readErr != nil {
		return 0, w.readErr
	}
	return w.Reader.Read(p)
}

func (w *trackingWrapperReader) Close() error {
	*w.closeCount++
	return w.Reader.Close()
}

type trackingOpenStorage struct {
	storeapi.Storage
	reader *trackingObjReader
}

func (s *trackingOpenStorage) Open(context.Context, string, *storeapi.ReaderOption) (objectio.Reader, error) {
	return s.reader, nil
}

func makeGzipBytes(t *testing.T, payload []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	_, err := gw.Write(payload)
	require.NoError(t, err)
	require.NoError(t, gw.Close())
	return buf.Bytes()
}

func TestCalculateFileBytesClosesWrapper(t *testing.T) {
	orig := newLimitedInterceptReader
	t.Cleanup(func() { newLimitedInterceptReader = orig })

	var (
		wrapperCloseCount int
		wrapperReadErr    error
	)
	newLimitedInterceptReader = func(
		fileReader objectio.Reader,
		compressType compressedio.CompressType,
		cfg compressedio.DecompressConfig,
		n int64,
	) (objectio.Reader, error) {
		r, err := orig(fileReader, compressType, cfg, n)
		if err != nil {
			return nil, err
		}
		return &trackingWrapperReader{Reader: r, readErr: wrapperReadErr, closeCount: &wrapperCloseCount}, nil
	}

	payload := bytes.Repeat([]byte("row,1,2,3\n"), 64)
	gzData := makeGzipBytes(t, payload)

	t.Run("successful sampling closes wrapper and source", func(t *testing.T) {
		wrapperCloseCount = 0
		src := &trackingObjReader{Reader: bytes.NewReader(gzData)}
		store := &trackingOpenStorage{reader: src}

		tot, pos, err := calculateFileBytes(context.Background(), "a.csv.gz", compressedio.Gzip, store, 0)
		require.NoError(t, err)
		require.Positive(t, tot)
		require.Positive(t, pos)
		require.Equal(t, 1, wrapperCloseCount)
		require.Equal(t, 1, src.closeCount)

		wrapperCloseCount = 0
		src2 := &trackingObjReader{Reader: bytes.NewReader(gzData)}
		store2 := &trackingOpenStorage{reader: src2}
		tot2, pos2, err := calculateFileBytes(context.Background(), "a.csv.gz", compressedio.Gzip, store2, pos)
		require.NoError(t, err)
		require.Positive(t, tot2)
		require.Equal(t, pos, pos2)
		require.Equal(t, 1, wrapperCloseCount)
		require.Equal(t, 1, src2.closeCount)
	})

	t.Run("early read error closes wrapper and source", func(t *testing.T) {
		wrapperCloseCount = 0
		wrapperReadErr = errors.New("injected read error")
		t.Cleanup(func() { wrapperReadErr = nil })
		src := &trackingObjReader{Reader: bytes.NewReader(gzData)}
		store := &trackingOpenStorage{reader: src}

		_, _, err := calculateFileBytes(context.Background(), "a.csv.gz", compressedio.Gzip, store, 0)
		require.ErrorContains(t, err, "injected read error")
		require.Equal(t, 1, wrapperCloseCount)
		require.Equal(t, 1, src.closeCount)
	})

	t.Run("early seek error closes wrapper and source", func(t *testing.T) {
		wrapperCloseCount = 0
		src := &trackingObjReader{Reader: bytes.NewReader(gzData), seekErr: errors.New("injected seek error")}
		store := &trackingOpenStorage{reader: src}

		_, _, err := calculateFileBytes(context.Background(), "a.csv.gz", compressedio.Gzip, store, 0)
		require.ErrorContains(t, err, "injected seek error")
		require.Equal(t, 1, wrapperCloseCount)
		require.Equal(t, 1, src.closeCount)
	})

	t.Run("malformed gzip closes source exactly once without wrapper", func(t *testing.T) {
		wrapperCloseCount = 0
		src := &trackingObjReader{Reader: bytes.NewReader([]byte("not-a-valid-gzip-stream"))}
		store := &trackingOpenStorage{reader: src}

		_, _, err := calculateFileBytes(context.Background(), "bad.csv.gz", compressedio.Gzip, store, 0)
		require.Error(t, err)
		require.Equal(t, 0, wrapperCloseCount)
		require.Equal(t, 1, src.closeCount)
	})
}

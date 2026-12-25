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

package t

import (
	"context"
	"io"

	"github.com/pingcap/tidb/pkg/objstore/objectio"
)

// Storage is a test stub for storeapi.Storage.
type Storage interface {
	Open(ctx context.Context, path string) (objectio.Reader, error)
}

type readerWrapper struct {
	io.ReadSeekCloser
}

type parquetReader struct {
	r io.ReadSeeker
}

type fileMeta struct{ Rows int64 }

func (p *parquetReader) NumRows() int64      { return 0 }
func (p *parquetReader) MetaData() *fileMeta { return &fileMeta{} }
func (p *parquetReader) Close() error        { return nil }

func newParquetReader(r io.ReadSeeker) (*parquetReader, error) {
	return &parquetReader{r: r}, nil
}

type holder struct {
	r objectio.Reader
}

func badDirectLeak(ctx context.Context, s Storage) error {
	r, err := s.Open(ctx, "a.csv") // want `opened objectio\.Reader must be closed`
	if err != nil {
		return err
	}
	_, err = io.ReadAll(r)
	return err
}

func badDiscarded(ctx context.Context, s Storage) error {
	_, err := s.Open(ctx, "a.csv") // want `opened objectio\.Reader must be closed`
	return err
}

// Reproduces the exact #70929 bug: wrapped into a local struct, passed to parquet reader,
// neither r nor wrapper nor pr is ever closed.
func badWrappedParquetLeak(ctx context.Context, s Storage) (int64, error) {
	r, err := s.Open(ctx, "a.parquet") // want `opened objectio\.Reader must be closed`
	if err != nil {
		return 0, err
	}
	pr, err := newParquetReader(&readerWrapper{ReadSeekCloser: r})
	if err != nil {
		return 0, err
	}
	return pr.NumRows(), nil
}

func badReturnsMetadataLeak(ctx context.Context, s Storage) (*fileMeta, error) {
	r, err := s.Open(ctx, "a.parquet") // want `opened objectio\.Reader must be closed`
	if err != nil {
		return nil, err
	}
	pr, err := newParquetReader(&readerWrapper{ReadSeekCloser: r})
	if err != nil {
		return nil, err
	}
	return pr.MetaData(), nil
}

func goodDeferClose(ctx context.Context, s Storage) error {
	r, err := s.Open(ctx, "a.csv")
	if err != nil {
		return err
	}
	defer r.Close()
	_, err = io.ReadAll(r)
	return err
}

func goodDeferClosureClose(ctx context.Context, s Storage) (int64, error) {
	r, err := s.Open(ctx, "a.parquet")
	if err != nil {
		return 0, err
	}
	defer func() {
		_ = r.Close()
	}()
	pr, err := newParquetReader(&readerWrapper{ReadSeekCloser: r})
	if err != nil {
		return 0, err
	}
	return pr.NumRows(), nil
}

func mustParquetReader(r io.ReadSeeker) *parquetReader {
	return &parquetReader{r: r}
}

func goodWrapperClosedOnly(ctx context.Context, s Storage) (int64, error) {
	r, err := s.Open(ctx, "a.parquet")
	if err != nil {
		return 0, err
	}
	pr := mustParquetReader(&readerWrapper{ReadSeekCloser: r})
	defer pr.Close()
	return pr.NumRows(), nil
}

func goodWrapperClosed(ctx context.Context, s Storage) (int64, error) {
	r, err := s.Open(ctx, "a.parquet")
	if err != nil {
		return 0, err
	}
	pr, err := newParquetReader(&readerWrapper{ReadSeekCloser: r})
	if err != nil {
		_ = r.Close()
		return 0, err
	}
	defer pr.Close()
	return pr.NumRows(), nil
}

func goodReturnDirect(ctx context.Context, s Storage) (objectio.Reader, error) {
	return s.Open(ctx, "a.csv")
}

func goodReturnWrapped(ctx context.Context, s Storage) (*readerWrapper, error) {
	r, err := s.Open(ctx, "a.parquet")
	if err != nil {
		return nil, err
	}
	return &readerWrapper{ReadSeekCloser: r}, nil
}

func goodStoreOnReceiver(ctx context.Context, h *holder, s Storage) error {
	r, err := s.Open(ctx, "a.csv")
	if err != nil {
		return err
	}
	h.r = r
	return nil
}

func helperCloses(r objectio.Reader) error {
	defer r.Close()
	_, err := io.ReadAll(r)
	return err
}

func goodHelperCloses(ctx context.Context, s Storage) error {
	r, err := s.Open(ctx, "a.csv")
	if err != nil {
		return err
	}
	return helperCloses(r)
}

func goodNolint(ctx context.Context, s Storage) error {
	//nolint:readerclose
	r, err := s.Open(ctx, "a.csv")
	if err != nil {
		return err
	}
	_, err = io.ReadAll(r)
	return err
}

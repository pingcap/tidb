// Copyright 2025 PingCAP, Inc.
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

package ingestcli

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	goerrors "errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/errorpb"
	"github.com/pingcap/tidb/br/pkg/restore/split"
	"github.com/pingcap/tidb/pkg/ingestor/errdef"
	"github.com/pingcap/tidb/pkg/ingestor/ingestmetric"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/redact"
	"go.uber.org/atomic"
	"go.uber.org/zap"
)

type jsonByteSlice []byte

// MarshalJSON implements the json.Marshaler interface.
// nextgen TiKV is using Vector<u8> to store the keys, when marshalling to json,
// it's a json array, while in golang, it will be a base64 encoded string.
func (s jsonByteSlice) MarshalJSON() ([]byte, error) {
	if s == nil {
		return []byte("null"), nil
	}
	tmp := make([]int, 0, len(s))
	for _, b := range s {
		tmp = append(tmp, int(b))
	}
	return json.Marshal(tmp)
}

type nextGenResp struct {
	SstMeta nextGenSSTMeta `json:"sst_meta"`
}

type nextGenSSTMeta struct {
	ID         int64         `json:"id"`
	Smallest   jsonByteSlice `json:"smallest"`
	Biggest    jsonByteSlice `json:"biggest"`
	MetaOffset int           `json:"meta-offset"`
	CommitTs   int           `json:"commit-ts"`
}

func (m *nextGenSSTMeta) String() string {
	return fmt.Sprintf("{ID: %d, Smallest: %s, Biggest: %s, CommitTs: %d}",
		m.ID, redact.Key(m.Smallest), redact.Key(m.Biggest), m.CommitTs)
}

var _ WriteClient = &writeClient{}

// bufPipe is a bounded asynchronous pipe between WriteClient.Write and http.Client.Do
// that recycles staging buffers to avoid per-batch allocations while overlapping
// KV serialization with chunked HTTP/TCP writes to tikv-worker.
type bufPipe struct {
	dataCh         chan []byte
	freeCh         chan []byte
	doneCh         chan struct{}
	closeWriteOnce sync.Once
	closeReadOnce  sync.Once
	cur            []byte
	curOrig        []byte
}

func newBufPipe() *bufPipe {
	return &bufPipe{
		dataCh: make(chan []byte, 4),
		freeCh: make(chan []byte, 5),
		doneCh: make(chan struct{}),
	}
}

func (p *bufPipe) acquireBuf(need int) []byte {
	select {
	case b := <-p.freeCh:
		if cap(b) >= need {
			return b[:0]
		}
	default:
	}
	return make([]byte, 0, need)
}

func (p *bufPipe) sendBuf(b []byte) error {
	if len(b) == 0 {
		return nil
	}
	select {
	case <-p.doneCh:
		return io.ErrClosedPipe
	default:
	}
	select {
	case p.dataCh <- b:
		return nil
	case <-p.doneCh:
		return io.ErrClosedPipe
	}
}

func (p *bufPipe) Read(dst []byte) (int, error) {
	for len(p.cur) == 0 {
		if p.curOrig != nil {
			select {
			case p.freeCh <- p.curOrig[:0]:
			default:
			}
			p.curOrig = nil
		}
		select {
		case b, ok := <-p.dataCh:
			if !ok {
				return 0, io.EOF
			}
			p.curOrig = b
			p.cur = b
		case <-p.doneCh:
			return 0, io.ErrClosedPipe
		}
	}
	n := copy(dst, p.cur)
	p.cur = p.cur[n:]
	if len(p.cur) == 0 && p.curOrig != nil {
		select {
		case p.freeCh <- p.curOrig[:0]:
		default:
		}
		p.curOrig = nil
	}
	return n, nil
}

func (p *bufPipe) Close() error {
	p.closeReadOnce.Do(func() {
		close(p.doneCh)
	})
	return nil
}

func (p *bufPipe) CloseWrite() error {
	p.closeWriteOnce.Do(func() {
		close(p.dataCh)
	})
	return nil
}

type writeClient struct {
	tikvWorkerURL string
	clusterID     uint64
	httpClient    *http.Client
	commitTS      uint64
	initTime      time.Time

	wg         util.WaitGroupWrapper
	sendReqErr atomic.Error
	pipe       *bufPipe
	sstMeta    *nextGenSSTMeta
}

// newWriteClient creates a writeClient.
func newWriteClient(
	tikvWorkerURL string,
	clusterID uint64,
	httpClient *http.Client,
	commitTS uint64,
) *writeClient {
	return &writeClient{
		tikvWorkerURL: tikvWorkerURL,
		clusterID:     clusterID,
		commitTS:      commitTS,
		httpClient:    httpClient,
	}
}

func (w *writeClient) init(ctx context.Context) error {
	pipe := newBufPipe()
	url := fmt.Sprintf("%s/write_sst?cluster_id=%d&commit_ts=%d",
		w.tikvWorkerURL, w.clusterID, w.commitTS)
	req, err := http.NewRequestWithContext(ctx, "PUT", url, pipe)
	if err != nil {
		return errors.Trace(err)
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	w.initTime = time.Now()
	w.pipe = pipe
	w.startChunkedHTTPRequest(req)
	return nil
}

func (w *writeClient) startChunkedHTTPRequest(req *http.Request) {
	w.wg.RunWithLog(func() {
		defer func() {
			ingestmetric.WriteAPIDuration.Observe(time.Since(w.initTime).Seconds())
		}()

		resp, err := w.httpClient.Do(req)
		if err != nil {
			w.sendReqErr.Store(errors.Trace(err))
			return
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			body, err1 := io.ReadAll(resp.Body)
			if err1 != nil {
				w.sendReqErr.Store(errors.Trace(&errdef.HTTPStatusError{
					StatusCode: resp.StatusCode,
					Message:    fmt.Sprintf("failed to read response body: %s", err1.Error()),
				}))
			} else {
				w.sendReqErr.Store(errors.Trace(&errdef.HTTPStatusError{
					StatusCode: resp.StatusCode,
					Message:    fmt.Sprintf("failed to send chunked request: %s", string(body)),
				}))
			}
			return
		}
		data, err := io.ReadAll(resp.Body)
		if err != nil {
			w.sendReqErr.Store(errors.Trace(err))
			return
		}
		res := &nextGenResp{}
		if err = json.Unmarshal(data, res); err != nil {
			w.sendReqErr.Store(errors.Trace(err))
			return
		}
		w.sstMeta = &res.SstMeta
	})
}

func (w *writeClient) cause(err error) error {
	if goerrors.Is(err, io.ErrClosedPipe) {
		// we close the writer only on Recv or Close, else this error is caused by
		// closed Reader, i.e. the request failed. We need to wait the async routine
		// to finish setting sendReqErr to return the correct error.
		w.wg.Wait()
	}
	if reqErr := w.sendReqErr.Load(); reqErr != nil {
		return errors.Trace(reqErr)
	}
	return errors.Trace(err)
}

func (w *writeClient) Write(req *WriteRequest) (err error) {
	need := 0
	for _, pair := range req.Pairs {
		need += 6 + len(pair.Key) + len(pair.Value)
	}
	if need == 0 {
		return nil
	}
	buf := w.pipe.acquireBuf(need)
	for _, pair := range req.Pairs {
		buf = binary.LittleEndian.AppendUint16(buf, uint16(len(pair.Key)))
		buf = append(buf, pair.Key...)
		buf = binary.LittleEndian.AppendUint32(buf, uint32(len(pair.Value)))
		buf = append(buf, pair.Value...)
	}
	if err := w.pipe.sendBuf(buf); err != nil {
		return w.cause(err)
	}
	return nil
}

func (w *writeClient) Recv() (*WriteResponse, error) {
	if err := w.pipe.CloseWrite(); err != nil {
		return nil, errors.Trace(err)
	}
	w.wg.Wait()
	return &WriteResponse{nextGenSSTMeta: w.sstMeta}, w.cause(nil)
}

func (w *writeClient) Close() {
	//nolint: errcheck
	_ = w.pipe.CloseWrite()
	w.wg.Wait()
}

var _ Client = &client{}

type client struct {
	urlSchema     string
	tikvWorkerURL string
	clusterID     uint64
	httpClient    *http.Client
	splitCli      split.SplitClient
}

// NewClient creates a new Client instance.
func NewClient(tikvWorkerURL string, clusterID uint64, isHTTPS bool, httpClient *http.Client, splitCli split.SplitClient) Client {
	urlSchema := "http://"
	if isHTTPS {
		urlSchema = "https://"
	}
	// if tikvWorkerURL doesn't contain schema, add it.
	if !strings.HasPrefix(tikvWorkerURL, "http://") && !strings.HasPrefix(tikvWorkerURL, "https://") {
		tikvWorkerURL = urlSchema + tikvWorkerURL
	}
	return &client{
		urlSchema:     urlSchema,
		tikvWorkerURL: tikvWorkerURL,
		clusterID:     clusterID,
		httpClient:    httpClient,
		splitCli:      splitCli,
	}
}

func (c *client) WriteClient(ctx context.Context, commitTS uint64) (WriteClient, error) {
	cli := newWriteClient(c.tikvWorkerURL, c.clusterID, c.httpClient, commitTS)
	err := cli.init(ctx)
	return cli, err
}

func (c *client) Ingest(ctx context.Context, in *IngestRequest) error {
	ri := in.Region.Region
	store, err := c.splitCli.GetStore(ctx, in.Region.Leader.GetStoreId())
	if err != nil {
		return errors.Trace(err)
	}
	url := fmt.Sprintf("%s%s/ingest_s3?cluster_id=%d&region_id=%d&epoch_version=%d",
		c.urlSchema, store.GetStatusAddress(), c.clusterID, ri.Id, ri.RegionEpoch.Version)

	sstMeta := in.WriteResp.nextGenSSTMeta
	logutil.BgLogger().Debug("calling ingest", in.Region.ToZapFields(), zap.Stringer("sstMeta", sstMeta))
	data, err := json.Marshal(sstMeta)
	if err != nil {
		return errors.Trace(err)
	}
	bodyRd := bytes.NewReader(data)
	req, err := http.NewRequestWithContext(ctx, "POST", url, bodyRd)
	if err != nil {
		return errors.Trace(err)
	}

	startTime := time.Now()
	defer func() {
		ingestmetric.IngestAPIDuration.Observe(time.Since(startTime).Seconds())
	}()

	failpoint.InjectCall("mockIngestError", &err)
	if err != nil {
		return err
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return errors.Trace(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, err1 := io.ReadAll(resp.Body)
		if err1 != nil {
			return errors.Trace(&errdef.HTTPStatusError{
				StatusCode: resp.StatusCode,
				Message:    fmt.Sprintf("failed to read response body: %s", err1.Error()),
			})
		}
		var pbErr errorpb.Error
		if err := proto.Unmarshal(body, &pbErr); err != nil {
			return errors.Trace(&errdef.HTTPStatusError{
				StatusCode: resp.StatusCode,
				Message:    fmt.Sprintf("failed to unmarshal error response: %s", err.Error()),
			})
		}
		// we annotate the SST ID to help diagnose.
		pbErr.Message = fmt.Sprintf("%s(ingest SST ID %d)", pbErr.Message, sstMeta.ID)
		return NewIngestAPIError(&pbErr, nil)
	}
	return nil
}

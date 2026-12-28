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

package optimizor

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gorilla/mux"
	"github.com/pingcap/tidb/pkg/domain/serverinfo"
	"github.com/pingcap/tidb/pkg/server/handler"
	"github.com/stretchr/testify/require"
)

func TestPlanReplayerPeerDownloadStatus(t *testing.T) {
	const filename = "replayer-v2_test.zip"
	const bundle = "test bundle"
	download := downloadFileHandler{
		scheme:               "https",
		urlPath:              "plan_replayer/dump/" + filename,
		downloadedFilename:   "plan_replayer",
		reportForwardFailure: true,
	}
	peers := []*serverinfo.TopologyInfo{{IP: "127.0.0.1", StatusPort: 10081}, {IP: "127.0.0.1", StatusPort: 10082}}
	for _, tc := range []struct {
		name   string
		first  int
		second int
		want   int
	}{
		{"all missing", http.StatusNotFound, http.StatusNotFound, http.StatusNotFound},
		{"error and missing", http.StatusForbidden, http.StatusNotFound, http.StatusBadGateway},
		{"missing and error", http.StatusNotFound, http.StatusForbidden, http.StatusBadGateway},
		{"missing and transport failure", http.StatusNotFound, 0, http.StatusBadGateway},
		{"error then success", http.StatusInternalServerError, http.StatusOK, http.StatusOK},
		{"success first", http.StatusOK, http.StatusInternalServerError, http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &http.Client{Transport: peerDownloadTransport(func(req *http.Request) (*http.Response, error) {
				require.Equal(t, "/"+download.urlPath, req.URL.Path)
				require.Equal(t, "true", req.URL.Query().Get("forward"))
				status := tc.second
				if req.URL.Port() == "10081" {
					status = tc.first
				}
				if status == 0 {
					return nil, errors.New("test peer unavailable")
				}
				return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(bundle))}, nil
			})}
			req := httptest.NewRequest(http.MethodGet, "/"+download.urlPath, nil)
			req = mux.SetURLVars(req, map[string]string{handler.FileName: filename})
			w := httptest.NewRecorder()
			download.servePeerDownload(w, req, peers, client)
			require.Equal(t, tc.want, w.Code)
			if tc.want == http.StatusOK {
				require.Equal(t, bundle, w.Body.String())
				require.Equal(t, "application/zip", w.Header().Get("Content-Type"))
			}
		})
	}
}

type peerDownloadTransport func(*http.Request) (*http.Response, error)

func (f peerDownloadTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

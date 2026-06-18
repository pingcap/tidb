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

package server

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gorilla/mux"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/stretchr/testify/require"
)

func TestForwarderRoutingMetadataRoutes(t *testing.T) {
	server := &Server{cfg: config.NewConfig()}
	router := mux.NewRouter()
	server.registerForwarderRoutingMetadataRoutes(router)

	for _, prefix := range []string{"/forwarder", "/pkproxy"} {
		for _, path := range []string{
			"/routing-metadata",
			"/tablegroup-locations",
			"/table-name-to-id",
			"/partition-info",
		} {
			req := httptest.NewRequest(http.MethodGet, prefix+path, nil)
			rr := httptest.NewRecorder()
			router.ServeHTTP(rr, req)

			require.NotEqual(t, http.StatusNotFound, rr.Code, "%s%s should be registered", prefix, path)
		}
	}
}

func TestForwarderRoutingMetadataRoutesAreGetOnly(t *testing.T) {
	server := &Server{cfg: config.NewConfig()}
	router := mux.NewRouter()
	server.registerForwarderRoutingMetadataRoutes(router)

	req := httptest.NewRequest(http.MethodPost, "/forwarder/routing-metadata", nil)
	rr := httptest.NewRecorder()
	router.ServeHTTP(rr, req)

	require.Equal(t, http.StatusMethodNotAllowed, rr.Code)
}

func TestForwarderIPMiddlewareAllowedIPs(t *testing.T) {
	handler := func(cfg *config.Config, remoteAddr string) int {
		server := &Server{cfg: cfg}
		req := httptest.NewRequest(http.MethodGet, "/forwarder/routing-metadata", nil)
		req.RemoteAddr = remoteAddr
		rr := httptest.NewRecorder()
		server.pkproxyIPMiddleware(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusNoContent)
		})(rr, req)
		return rr.Code
	}

	cfg := config.NewConfig()
	cfg.Status.ForwarderAPIAllowedIPs = []string{"192.0.2.1"}
	require.Equal(t, http.StatusNoContent, handler(cfg, "192.0.2.1:1234"))

	cfg = config.NewConfig()
	cfg.Status.PkproxyAPIAllowedIPs = []string{"192.0.2.1"}
	require.Equal(t, http.StatusNoContent, handler(cfg, "192.0.2.1:1234"))

	cfg = config.NewConfig()
	cfg.Status.ForwarderAPIAllowedIPs = []string{"198.51.100.1"}
	cfg.Status.PkproxyAPIAllowedIPs = []string{"192.0.2.1"}
	require.Equal(t, http.StatusForbidden, handler(cfg, "192.0.2.1:1234"))
}

func TestFirstForwarderAttr(t *testing.T) {
	attrs := map[string]string{
		"forwarder_version": "0.1.0",
		"pkproxy_version":   "legacy",
	}

	value, ok := firstForwarderAttr(attrs, "forwarder_proxy_version", "forwarder_version", "pkproxy_version")
	require.True(t, ok)
	require.Equal(t, "0.1.0", value)

	value, ok = firstForwarderAttr(attrs, "forwarder_proxy_version", "pkproxy_version")
	require.True(t, ok)
	require.Equal(t, "legacy", value)

	_, ok = firstForwarderAttr(attrs, "missing")
	require.False(t, ok)
}

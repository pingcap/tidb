// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package ecsmeta

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func TestRegionID(t *testing.T) {
	t.Run("metadata transport", func(t *testing.T) {
		transport := httpClient.Transport.(*http.Transport)
		require.Nil(t, transport.Proxy)
		require.NotNil(t, transport.DialContext, "the default zero dialer has no connection timeout")
	})

	const token = "test-metadata-token"
	t.Run("IMDSv2 required", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.Method + " " + r.URL.Path {
			case "PUT /latest/api/token":
				if r.Header.Get("X-aliyun-ecs-metadata-token-ttl-seconds") == "" {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				fmt.Fprint(w, token)
			case "GET /latest/meta-data/region-id":
				if r.Header.Get("X-aliyun-ecs-metadata-token") != token {
					w.WriteHeader(http.StatusUnauthorized)
					return
				}
				fmt.Fprintln(w, "cn-hangzhou")
			default:
				http.NotFound(w, r)
			}
		}))
		defer server.Close()

		region, err := (&Client{endpoint: server.URL}).RegionID(t.Context())
		require.NoError(t, err)
		require.Equal(t, "cn-hangzhou", region)
	})

	for _, tc := range []struct {
		name      string
		disableV1 string
		status    int
		wantErr   string
	}{
		{"IMDSv1 only", "", http.StatusNotFound, ""},
		{"IMDSv1 disabled", "True", http.StatusNotFound, "HTTP 404"},
		{"token request denied", "", http.StatusForbidden, "HTTP 403"},
		{"empty token", "", http.StatusOK, "empty ECS metadata response"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("ALIBABA_CLOUD_IMDSV1_DISABLED", tc.disableV1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPut {
					w.WriteHeader(tc.status)
					if tc.status != http.StatusOK {
						fmt.Fprint(w, token)
					}
					return
				}
				if tc.wantErr != "" || r.Header.Get("X-aliyun-ecs-metadata-token") != "" {
					t.Error("unexpected region request")
				}
				fmt.Fprint(w, "cn-beijing")
			}))
			defer server.Close()

			region, err := (&Client{endpoint: server.URL}).RegionID(t.Context())
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				require.NotContains(t, err.Error(), token)
				if tc.status != http.StatusOK {
					require.Equal(t, "token: "+tc.wantErr, FailureReason(err))
				}
				return
			}
			require.NoError(t, err)
			require.Equal(t, "cn-beijing", region)
		})
	}
}

type slowMetadataTransport struct{}

func (slowMetadataTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	switch req.URL.Path {
	case "/latest/api/token", "/latest/meta-data/ram/security-credentials/":
		time.Sleep(8 * time.Second)
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("test"))}, nil
	default:
		<-req.Context().Done()
		return nil, req.Context().Err()
	}
}

func TestRAMRoleCredentials(t *testing.T) {
	t.Run("shared lookup deadline", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			original := httpClient
			httpClient = &http.Client{Transport: slowMetadataTransport{}}
			t.Cleanup(func() { httpClient = original })

			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			start := time.Now()
			_, err := NewClient().RAMRoleCredentials(ctx)
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.Equal(t, 30*time.Second, time.Since(start))
		})
	})

	var tokens atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method == http.MethodPut && req.URL.Path == "/latest/api/token" {
			if req.Header.Get("X-aliyun-ecs-metadata-token-ttl-seconds") == "" {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			fmt.Fprintf(w, "token-%d", tokens.Add(1))
			return
		}
		generation := tokens.Load()
		if req.Method != http.MethodGet || req.Header.Get("X-aliyun-ecs-metadata-token") != fmt.Sprintf("token-%d", generation) {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch req.URL.Path {
		case "/latest/meta-data/ram/security-credentials/":
			fmt.Fprintln(w, "test-role")
		case "/latest/meta-data/ram/security-credentials/test-role":
			expiry := "2099-01-02T03:04:05Z"
			fmt.Fprintf(w, `{"AccessKeyId":"ram-key-%d","AccessKeySecret":"ram-secret-key","SecurityToken":"ram-session-token","Expiration":"%s","Code":"Success"}`, generation, expiry)
		default:
			http.NotFound(w, req)
		}
	}))
	defer server.Close()

	client := &Client{endpoint: server.URL}
	for i := 1; i <= 2; i++ {
		cred, err := client.RAMRoleCredentials(t.Context())
		require.NoError(t, err)
		require.Equal(t, fmt.Sprintf("ram-key-%d", i), cred.AccessKeyID)
		require.Equal(t, "ram-secret-key", cred.AccessKeySecret)
		require.Equal(t, "ram-session-token", cred.SecurityToken)
		require.Equal(t, time.Date(2099, time.January, 2, 3, 4, 5, 0, time.UTC), cred.Expiration)
	}

	t.Run("missing role", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			if req.Method == http.MethodPut {
				fmt.Fprint(w, "test-token")
				return
			}
			http.Error(w, "test-secret", http.StatusNotFound)
		}))
		defer server.Close()
		_, err := (&Client{endpoint: server.URL}).RAMRoleCredentials(t.Context())
		require.Error(t, err)
		require.Equal(t, "role name: HTTP 404", FailureReason(err))
	})

	t.Run("invalid credentials are redacted", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			switch req.URL.Path {
			case "/latest/api/token":
				fmt.Fprint(w, "test-token")
			case "/latest/meta-data/ram/security-credentials/":
				fmt.Fprint(w, "test-role")
			default:
				fmt.Fprint(w, `{"AccessKeySecret":"test-secret","Expiration":"test-secret"}`)
			}
		}))
		defer server.Close()
		client := &Client{endpoint: server.URL}
		_, err := client.RAMRoleCredentials(t.Context())
		require.ErrorContains(t, err, "invalid ECS RAM credentials")
		require.NotContains(t, err.Error(), "test-secret")
		require.Equal(t, "invalid ECS RAM credentials response", FailureReason(err))
	})
}

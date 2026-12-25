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

package affinity

import (
	"context"
	"fmt"
	"net/http"
	"testing"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/stretchr/testify/require"
	pdhttp "github.com/tikv/pd/client/http"
)

type retryAffinityManager struct {
	Manager
	operation func(context.Context) error
}

func (m *retryAffinityManager) CreateAffinityGroupsIfNotExists(ctx context.Context, _ map[string][]pdhttp.AffinityGroupKeyRange) error {
	return m.operation(ctx)
}

func (m *retryAffinityManager) DeleteAffinityGroups(ctx context.Context, _ []string) error {
	return m.operation(ctx)
}

func TestAffinityRetryNilContext(t *testing.T) {
	InitManager(nil)
	require.NoError(t, CreateGroupsIfNotExists(nil, map[string][]pdhttp.AffinityGroupKeyRange{"g1": {}}))
	require.NoError(t, DeleteGroupsWithRetry(nil, []string{"g1"}))
}

func TestAffinityCreateRetry(t *testing.T) {
	groups := map[string][]pdhttp.AffinityGroupKeyRange{"g1": {{StartKey: []byte("a"), EndKey: []byte("b")}}}
	for _, tc := range []struct {
		name  string
		errs  []error
		calls int
	}{
		{"503_then_success", []error{pdStatusErr(http.StatusServiceUnavailable)}, 2},
		{"network_then_success", []error{errors.New("connection reset")}, 2},
		{"client_error", []error{pdStatusErr(http.StatusBadRequest)}, 1},
		{"unsupported_pd", []error{pdStatusErr(http.StatusNotFound)}, 1},
		{"retry_limit", []error{pdStatusErr(503), pdStatusErr(503), pdStatusErr(503), pdStatusErr(503)}, maxRetryTimes + 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			manager = &retryAffinityManager{operation: func(context.Context) error {
				calls++
				if calls <= len(tc.errs) {
					return tc.errs[calls-1]
				}
				return nil
			}}
			t.Cleanup(func() { InitManager(nil) })
			err := CreateGroupsIfNotExists(context.Background(), groups)
			if tc.calls > len(tc.errs) {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, tc.errs[tc.calls-1])
			}
			require.Equal(t, tc.calls, calls)
		})
	}
}

func TestAffinityDeleteRetry(t *testing.T) {
	for _, tc := range []struct {
		name  string
		errs  []error
		calls int
	}{
		{"503_then_success", []error{pdStatusErr(http.StatusServiceUnavailable)}, 2},
		{"network_then_success", []error{errors.New("connection reset")}, 2},
		{"client_error", []error{pdStatusErr(http.StatusBadRequest)}, 1},
		{"retry_limit", []error{pdStatusErr(503), pdStatusErr(503), pdStatusErr(503), pdStatusErr(503)}, maxRetryTimes + 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			manager = &retryAffinityManager{operation: func(context.Context) error {
				calls++
				if calls <= len(tc.errs) {
					return tc.errs[calls-1]
				}
				return nil
			}}
			t.Cleanup(func() { InitManager(nil) })
			err := DeleteGroupsWithRetry(context.Background(), []string{"g1"})
			if tc.calls > len(tc.errs) {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, tc.errs[tc.calls-1])
			}
			require.Equal(t, tc.calls, calls)
		})
	}

	t.Run("uninitialized_manager", func(t *testing.T) {
		prevManager, prevClient := manager, pdClient
		t.Cleanup(func() {
			manager, pdClient = prevManager, prevClient
		})
		manager = nil
		require.NoError(t, DeleteGroupsWithRetry(context.Background(), []string{"g1"}))
	})
}

func TestAffinityRetryCancelledContext(t *testing.T) {
	for _, deletion := range []bool{false, true} {
		for _, cancelBeforeCall := range []bool{false, true} {
			t.Run(fmt.Sprintf("delete=%v/cancel_before=%v", deletion, cancelBeforeCall), func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				if cancelBeforeCall {
					cancel()
				}
				calls := 0
				manager = &retryAffinityManager{operation: func(context.Context) error {
					calls++
					cancel()
					return pdStatusErr(http.StatusServiceUnavailable)
				}}
				t.Cleanup(func() { InitManager(nil) })
				var err error
				if deletion {
					err = DeleteGroupsWithRetry(ctx, []string{"g1"})
				} else {
					err = CreateGroupsIfNotExists(ctx, map[string][]pdhttp.AffinityGroupKeyRange{"g1": {}})
				}
				require.ErrorIs(t, err, context.Canceled)
				if cancelBeforeCall {
					require.Zero(t, calls)
				} else {
					require.Equal(t, 1, calls)
				}
			})
		}
	}
}
func (m *retryAffinityManager) CreateReplacementAffinityGroupsIfNotExists(ctx context.Context, _ map[string][]pdhttp.AffinityGroupKeyRange, _ map[string]string) error {
	return m.operation(ctx)
}

func TestAffinityReplacementRetry(t *testing.T) {
	groups := map[string][]pdhttp.AffinityGroupKeyRange{"g2": {}}
	calls := 0
	manager = &retryAffinityManager{operation: func(context.Context) error {
		calls++
		if calls == 1 {
			return pdStatusErr(http.StatusServiceUnavailable)
		}
		return nil
	}}
	t.Cleanup(func() { InitManager(nil) })
	require.NoError(t, CreateReplacementGroupsIfNotExists(context.Background(), groups, map[string]string{"g2": "g1"}))
	require.Equal(t, 2, calls)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	calls = 0
	require.ErrorIs(t, CreateReplacementGroupsIfNotExists(ctx, groups, nil), context.Canceled)
	require.Zero(t, calls)
}

func TestIsUnsupportedError(t *testing.T) {
	require.False(t, isUnsupportedError(nil))
	for _, statusCode := range []int{http.StatusNotFound, http.StatusMethodNotAllowed, http.StatusNotImplemented} {
		require.True(t, isUnsupportedError(pdStatusErr(statusCode)))
		require.True(t, isUnsupportedError(&statusCodeErr{error: errors.New("test"), statusCode: statusCode}))
		require.True(t, isUnsupportedError(errors.Trace(&statusCodeErr{error: errors.New("test"), statusCode: statusCode})))
	}
	for _, statusCode := range []int{http.StatusInternalServerError, http.StatusServiceUnavailable} {
		require.False(t, isUnsupportedError(&statusCodeErr{error: errors.New("Not Implemented"), statusCode: statusCode}))
	}
	require.False(t, isUnsupportedError(pdStatusErrWithBody(http.StatusNotFound, pdGroupNotFoundBody)))

	// Without a PD response status, the error may come from the transport, for
	// example a proxy rejecting CONNECT, so PD may still support the API.
	require.False(t, isUnsupportedError(errors.New(`Post "https://pd:2379/pd/api/v2/affinity-groups": Method Not Allowed`)))
	require.False(t, isUnsupportedError(errors.New("proxyconnect tcp: 405 Method Not Allowed")))
	require.False(t, isUnsupportedError(errors.New("proxyconnect tcp: 501 Not Implemented")))
	require.False(t, isUnsupportedError(errors.New("404 page not found")))
	require.False(t, isUnsupportedError(pdHTTPServiceErr("404 page not found")))

	require.False(t, isUnsupportedError(pdStatusErr(http.StatusInternalServerError)))
	require.False(t, isUnsupportedError(pdStatusErr(http.StatusServiceUnavailable)))
	require.False(t, isUnsupportedError(pdStatusErr(http.StatusBadRequest)))
	require.False(t, isUnsupportedError(fmt.Errorf("request pd http api failed with status: '500 Internal Server Error', body: 'unsupported internal state'")))
	require.False(t, isUnsupportedError(fmt.Errorf("request pd http api failed with status: '503 Service Unavailable', body: 'unsupported temporarily'")))
	require.False(t, isUnsupportedError(pdHTTPServiceErr("affinity api unsupported")))
	require.False(t, isUnsupportedError(errors.New("unsupported codec error")))
	require.False(t, isUnsupportedError(context.DeadlineExceeded))
	require.False(t, isUnsupportedError(errors.New("dial tcp 127.0.0.1:2379: connect: connection refused")))
	require.False(t, isUnsupportedError(pdHTTPServiceErr("mock service error")))
}

// statusCodeErr carries a PD response status like the InfoSyncer PD HTTP
// response handler does.
type statusCodeErr struct {
	error
	statusCode int
}

func (err *statusCodeErr) HTTPStatusCode() int { return err.statusCode }

func pdHTTPServiceErr(msg string) error {
	return terror.ClassDomain.Synthesize(terror.ErrCode(errno.ErrHTTPServiceError), fmt.Sprintf("HTTP request failed with status %s", msg))
}

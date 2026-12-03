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
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/pingcap/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	pdhttp "github.com/tikv/pd/client/http"
	"github.com/tikv/pd/client/servicediscovery"
)

type mockPDClient struct {
	pdhttp.Client
	mock.Mock
}

func (m *mockPDClient) CreateAffinityGroups(
	ctx context.Context,
	groups map[string][]pdhttp.AffinityGroupKeyRange,
	opts ...pdhttp.CreateAffinityGroupsOption,
) (map[string]*pdhttp.AffinityGroupState, error) {
	args := m.Called(ctx, groups, len(opts))
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(map[string]*pdhttp.AffinityGroupState), args.Error(1)
}

func (m *mockPDClient) GetAffinityGroups(ctx context.Context, ids []string) (map[string]*pdhttp.AffinityGroupState, error) {
	args := m.Called(ctx, ids)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(map[string]*pdhttp.AffinityGroupState), args.Error(1)
}

func (m *mockPDClient) GetAffinityGroupsByPrefix(ctx context.Context, prefix string) (map[string]*pdhttp.AffinityGroupState, error) {
	args := m.Called(ctx, prefix)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(map[string]*pdhttp.AffinityGroupState), args.Error(1)
}

func (m *mockPDClient) BatchDeleteAffinityGroups(ctx context.Context, ids []string, force bool) error {
	return m.Called(ctx, ids, force).Error(0)
}

func (m *mockPDClient) GetRegionLabelRulesByIDs(ctx context.Context, ruleIDs []string) ([]*pdhttp.LabelRule, error) {
	args := m.Called(ctx, ruleIDs)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).([]*pdhttp.LabelRule), args.Error(1)
}

func TestDeleteAffinityGroups(t *testing.T) {
	for _, tc := range []struct {
		name    string
		err     error
		wantErr bool
	}{
		{"already absent", nil, false},
		{"group not found", pdStatusErrWithBody(http.StatusNotFound, pdGroupNotFoundBody), false},
		{"unsupported 404", pdStatusErr(http.StatusNotFound), false},
		{"unsupported 405", pdStatusErr(http.StatusMethodNotAllowed), false},
		{"unsupported 501", pdStatusErr(http.StatusNotImplemented), false},
		{"service unavailable", pdStatusErr(http.StatusServiceUnavailable), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &mockPDClient{}
			manager := NewPDManager(client)
			ctx := context.Background()
			ids := []string{"g1"}
			client.On("BatchDeleteAffinityGroups", ctx, ids, true).Return(tc.err).Once()
			err := manager.DeleteAffinityGroups(ctx, ids)
			if tc.wantErr {
				require.ErrorIs(t, err, tc.err)
			} else {
				require.NoError(t, err)
			}
			client.AssertExpectations(t)
		})
	}

	t.Run("batches over 100 groups and continues past group not found", func(t *testing.T) {
		client := &mockPDClient{}
		manager := NewPDManager(client)
		ctx := context.Background()
		ids := make([]string, 125)
		for i := range ids {
			ids[i] = fmt.Sprintf("g%03d", i)
		}
		client.On("BatchDeleteAffinityGroups", ctx, ids[:100], true).
			Return(pdStatusErrWithBody(http.StatusNotFound, pdGroupNotFoundBody)).Once()
		client.On("BatchDeleteAffinityGroups", ctx, ids[100:], true).Return(nil).Once()
		require.NoError(t, manager.DeleteAffinityGroups(ctx, ids))
		client.AssertExpectations(t)
	})
}

func TestCreateAffinityGroupsIfNotExistsUseSkipExistCheck(t *testing.T) {
	ctx := context.Background()
	client := &mockPDClient{}
	manager := &pdManager{Client: client}

	groups := map[string][]pdhttp.AffinityGroupKeyRange{
		"g1": {{StartKey: []byte("a"), EndKey: []byte("b")}},
	}
	client.On("CreateAffinityGroups", mock.Anything, groups, 1).Return(map[string]*pdhttp.AffinityGroupState{"g1": affinityGroupState("g1")}, nil).Once()

	require.NoError(t, manager.CreateAffinityGroupsIfNotExists(ctx, groups))
	client.AssertExpectations(t)
	client.AssertNotCalled(t, "GetAffinityGroups", mock.Anything, mock.Anything)
}

func TestCreateGroupsIfNotExistsReturnsConflictWithoutRetry(t *testing.T) {
	ctx := t.Context()
	client := &mockPDClient{}
	prevManager, prevClient := manager, pdClient
	InitManager(client)
	t.Cleanup(func() {
		manager, pdClient = prevManager, prevClient
	})

	conflict := pdStatusErr(http.StatusConflict)
	groups := map[string][]pdhttp.AffinityGroupKeyRange{
		"g1": {{StartKey: []byte("a"), EndKey: []byte("b")}},
	}
	// PD skips existing groups, so a conflict from this request is returned as-is.
	client.On("CreateAffinityGroups", ctx, groups, 1).Return(nil, conflict).Once()

	require.ErrorIs(t, CreateGroupsIfNotExists(ctx, groups), conflict)
	client.AssertExpectations(t)
	client.AssertNotCalled(t, "GetAffinityGroups", mock.Anything, mock.Anything)
}

func TestCreateAffinityGroupsIfNotExistsReturnsPDRequestErrors(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"range conflict", pdStatusErr(http.StatusBadRequest)},
		{"no HTTP status", errors.New("mock service error")},
		{"group conflict", pdStatusErr(http.StatusConflict)},
		{"internal server error", pdStatusErr(http.StatusInternalServerError)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &mockPDClient{}
			manager := &pdManager{Client: client}
			groups := map[string][]pdhttp.AffinityGroupKeyRange{
				"g1": {{StartKey: []byte("a"), EndKey: []byte("b")}},
			}
			client.On("CreateAffinityGroups", mock.Anything, groups, 1).Return(nil, tc.err).Once()

			require.ErrorIs(t, manager.CreateAffinityGroupsIfNotExists(context.Background(), groups), tc.err)
			client.AssertExpectations(t)
			client.AssertNotCalled(t, "GetAffinityGroups", mock.Anything, mock.Anything)
		})
	}
}

func TestCreateAffinityGroupsIfNotExistsRejectsIncompleteResponse(t *testing.T) {
	groups := map[string][]pdhttp.AffinityGroupKeyRange{
		"g1": {{StartKey: []byte("a"), EndKey: []byte("b")}},
		"g2": {{StartKey: []byte("c"), EndKey: []byte("d")}},
	}
	for _, tc := range []struct {
		name  string
		state *pdhttp.AffinityGroupState
	}{
		{"missing", nil},
		{"nil", nil},
		{"zero value", &pdhttp.AffinityGroupState{}},
		{"wrong ID", affinityGroupState("other")},
		{"no ranges", &pdhttp.AffinityGroupState{AffinityGroup: pdhttp.AffinityGroup{ID: "g2"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &mockPDClient{}
			manager := &pdManager{Client: client}
			response := map[string]*pdhttp.AffinityGroupState{"g1": affinityGroupState("g1")}
			if tc.name != "missing" {
				response["g2"] = tc.state
			}
			client.On("CreateAffinityGroups", mock.Anything, groups, 1).Return(response, nil).Once()

			require.ErrorContains(t, manager.CreateAffinityGroupsIfNotExists(context.Background(), groups), "g2")
			client.AssertExpectations(t)
		})
	}
}

func TestGetAffinityGroupsFilterDirectResponse(t *testing.T) {
	ctx := context.Background()
	client := &mockPDClient{}
	manager := &pdManager{Client: client}

	ids := []string{"g1", "g2"}
	client.On("GetAffinityGroups", mock.Anything, ids).Return(
		map[string]*pdhttp.AffinityGroupState{
			"g1": affinityGroupState("g1"),
			"g2": affinityGroupState("g2"),
			"g3": affinityGroupState("g3"),
		}, nil,
	).Once()

	result, err := manager.GetAffinityGroups(ctx, ids)
	require.NoError(t, err)
	require.Len(t, result, 2)
	require.Contains(t, result, "g1")
	require.Contains(t, result, "g2")
	require.NotContains(t, result, "g3")
	client.AssertExpectations(t)
}

func TestGetAffinityGroupsBatches(t *testing.T) {
	for _, test := range []struct {
		name       string
		count      int
		suffix     string
		batchSizes []int
	}{
		{name: "ID count and duplicates", count: 250, batchSizes: []int{100, 100, 50}},
		{name: "escaped query bytes", count: 30, suffix: strings.Repeat("/", 200), batchSizes: []int{6, 6, 6, 6, 6}},
	} {
		t.Run(test.name, func(t *testing.T) {
			client := &mockPDClient{}
			manager := &pdManager{Client: client}
			ids := make([]string, test.count)
			expected := make(map[string]*pdhttp.AffinityGroupState, test.count)
			for i := range ids {
				ids[i] = fmt.Sprintf("g%03d%s", i, test.suffix)
				expected[ids[i]] = affinityGroupState(ids[i])
			}
			start := 0
			for _, size := range test.batchSizes {
				batch := ids[start : start+size]
				require.LessOrEqual(t, len(batch), maxAffinityGroupIDsCount)
				require.LessOrEqual(t, affinityGroupIDsEscapedQueryLen(batch), maxAffinityGroupIDsQueryLen)
				states := make(map[string]*pdhttp.AffinityGroupState, len(batch))
				for _, id := range batch {
					states[id] = expected[id]
				}
				client.On("GetAffinityGroups", mock.Anything, batch).Return(states, nil).Once()
				start += size
			}
			ids = append(ids, ids[0], ids[len(ids)-1])
			original := append([]string(nil), ids...)
			result, err := manager.GetAffinityGroups(context.Background(), ids)
			require.NoError(t, err)
			require.Equal(t, expected, result)
			require.Equal(t, original, ids)
			client.AssertExpectations(t)
			client.AssertNumberOfCalls(t, "GetAffinityGroups", len(test.batchSizes))
		})
	}

	t.Run("unsupported endpoint stops after first batch", func(t *testing.T) {
		client := &mockPDClient{}
		manager := &pdManager{Client: client}
		manyIDs := make([]string, maxAffinityGroupIDsCount+1)
		for i := range manyIDs {
			manyIDs[i] = fmt.Sprintf("g%03d", i)
		}
		client.On("GetAffinityGroups", mock.Anything, manyIDs[:maxAffinityGroupIDsCount]).Return(nil, pdStatusErr(http.StatusNotFound)).Once()
		got, err := manager.GetAffinityGroups(context.Background(), manyIDs)
		require.NoError(t, err)
		require.Empty(t, got)
		client.AssertExpectations(t)
	})
}

func TestAffinityGroupIDsEscapedQueryLenBoundary(t *testing.T) {
	require.Equal(t, maxAffinityGroupIDsQueryLen, affinityGroupIDsEscapedQueryLen([]string{strings.Repeat("/", 1364)}))
	require.Equal(t, maxAffinityGroupIDsQueryLen+3, affinityGroupIDsEscapedQueryLen([]string{strings.Repeat("/", 1365)}))
}

func TestGetAffinityGroupsBatchQueryBoundary(t *testing.T) {
	client := &mockPDClient{}
	manager := &pdManager{Client: client}
	ids := []string{strings.Repeat("/", 1364), "other"}
	expected := map[string]*pdhttp.AffinityGroupState{
		ids[0]: affinityGroupState(ids[0]),
		ids[1]: affinityGroupState(ids[1]),
	}
	for _, id := range ids {
		client.On("GetAffinityGroups", mock.Anything, []string{id}).Return(
			map[string]*pdhttp.AffinityGroupState{id: expected[id]}, nil,
		).Once()
	}
	result, err := manager.GetAffinityGroups(context.Background(), ids)
	require.NoError(t, err)
	require.Equal(t, expected, result)
	client.AssertExpectations(t)
}

func TestIsPDHTTPStatusErrorMatchByCodeOnly(t *testing.T) {
	err := fmt.Errorf("request pd http api failed with status: '400 UnknownText', body: 'test'")
	require.True(t, isPDHTTPStatusError(err, http.StatusBadRequest))
	require.False(t, isPDHTTPStatusError(err, http.StatusConflict))
}

func affinityGroupState(id string) *pdhttp.AffinityGroupState {
	return &pdhttp.AffinityGroupState{AffinityGroup: pdhttp.AffinityGroup{ID: id}, RangeCount: 1}
}

func pdStatusErr(statusCode int) error {
	return fmt.Errorf("request pd http api failed with status: '%d %s', body: 'test'", statusCode, http.StatusText(statusCode))
}

func TestCreateGroupsIfNotExistsNilContextForwardsNonNil(t *testing.T) {
	prevManager, prevClient := manager, pdClient
	t.Cleanup(func() {
		manager = prevManager
		pdClient = prevClient
	})
	client := &mockPDClient{}
	InitManager(client)

	groups := map[string][]pdhttp.AffinityGroupKeyRange{
		"g1": {{StartKey: []byte("a"), EndKey: []byte("b")}},
	}
	client.On("CreateAffinityGroups", mock.MatchedBy(func(ctx context.Context) bool {
		return ctx != nil
	}), groups, 1).Return(map[string]*pdhttp.AffinityGroupState{"g1": affinityGroupState("g1")}, nil).Once()

	//nolint:staticcheck // SA1012: intentionally test nil context normalization
	require.NoError(t, CreateGroupsIfNotExists(nil, groups))
	client.AssertExpectations(t)
}

// policyPDClient fakes the PD HTTP client for the balance policy requests. It
// records the requests and returns the queued errors before it answers.
type policyPDClient struct {
	pdhttp.Client
	batchErrs   []error
	batchCalls  [][]string
	singleCalls []string
}

func (c *policyPDClient) UpdateAffinityGroupPolicies(
	_ context.Context, ids []string, _ string,
) (map[string]*pdhttp.AffinityGroupState, error) {
	c.batchCalls = append(c.batchCalls, append([]string(nil), ids...))
	if len(c.batchErrs) > 0 {
		err := c.batchErrs[0]
		c.batchErrs = c.batchErrs[1:]
		if err != nil {
			return nil, err
		}
	}
	return nil, nil
}

func (c *policyPDClient) UpdateAffinityGroupPolicy(
	_ context.Context, id string, _ string,
) (*pdhttp.AffinityGroupState, error) {
	c.singleCalls = append(c.singleCalls, id)
	return nil, errors.New("unexpected single-group policy request")
}

// pdGroupNotFoundBody is the body of the 404 response of PD for a missing group.
const pdGroupNotFoundBody = `"[PD:affinity:ErrAffinityGroupNotFound]affinity group g2 not found"`

func pdStatusErrWithBody(code int, body string) error {
	return fmt.Errorf("request pd http api failed with status: '%d %s', body: '%s'", code, http.StatusText(code), body)
}

func TestUpdateAffinityGroupPolicies(t *testing.T) {
	ctx := context.Background()
	client := &policyPDClient{}
	manager := &pdManager{Client: client}

	require.NoError(t, manager.UpdateAffinityGroupPolicies(ctx, nil, "fixed"))
	require.Empty(t, client.batchCalls)

	// PD receives all the IDs, even above the old client batch limit.
	ids := make([]string, 1025)
	for i := range ids {
		ids[i] = fmt.Sprintf("_tidb_pt_1_p%d", i+2)
	}
	require.NoError(t, manager.UpdateAffinityGroupPolicies(ctx, ids, "fixed"))
	require.Equal(t, [][]string{ids}, client.batchCalls)
	require.Empty(t, client.singleCalls)

	// A server failure is returned as-is and remains retryable.
	serverErr := pdStatusErr(http.StatusInternalServerError)
	client = &policyPDClient{batchErrs: []error{serverErr}}
	manager = &pdManager{Client: client}
	err := manager.UpdateAffinityGroupPolicies(ctx, ids, "fixed")
	require.ErrorIs(t, err, serverErr)
	require.True(t, IsRetryablePolicyError(err))

	// A missing group is reported by its error code.
	client = &policyPDClient{batchErrs: []error{pdStatusErrWithBody(http.StatusNotFound, pdGroupNotFoundBody)}}
	manager = &pdManager{Client: client}
	err = manager.UpdateAffinityGroupPolicies(ctx, []string{"g1", "g2"}, "auto")
	require.ErrorIs(t, err, ErrGroupNotFound)
	require.ErrorContains(t, err, "affinity group g2 not found")
	require.False(t, IsRetryablePolicyError(err))
	require.Empty(t, client.singleCalls)
}

func TestUpdateAffinityGroupPoliciesWithoutBatchAPI(t *testing.T) {
	ctx := context.Background()
	routeNotFound := pdStatusErrWithBody(http.StatusNotFound, "404 page not found")

	for _, err := range []error{routeNotFound, pdStatusErr(http.StatusMethodNotAllowed)} {
		client := &policyPDClient{batchErrs: []error{err}}
		manager := &pdManager{Client: client}
		err = manager.UpdateAffinityGroupPolicies(ctx, []string{"g1", "g2"}, "fixed")
		require.ErrorIs(t, err, ErrPolicyNotSupported)
		require.False(t, IsRetryablePolicyError(err))
		require.Len(t, client.batchCalls, 1)
		require.Empty(t, client.singleCalls)
	}
}

func TestUpdateGroupPoliciesWithRetry(t *testing.T) {
	ctx := context.Background()
	client := &policyPDClient{}
	manager = &pdManager{Client: client}
	t.Cleanup(func() { InitManager(nil) })

	// An error without an HTTP status or with a 5xx status is retried.
	client.batchErrs = []error{errors.New("connection refused"), pdStatusErr(http.StatusServiceUnavailable), context.DeadlineExceeded}
	require.NoError(t, UpdateGroupPoliciesWithRetry(ctx, []string{"g1"}, "fixed"))
	require.Len(t, client.batchCalls, 4)

	client.batchCalls = nil
	client.batchErrs = []error{pdStatusErr(http.StatusBadRequest)}
	require.Error(t, UpdateGroupPoliciesWithRetry(ctx, []string{"g1"}, "fixed"))
	require.Len(t, client.batchCalls, 1)

	client.batchCalls = nil
	client.batchErrs = []error{pdStatusErr(http.StatusInternalServerError), pdStatusErr(http.StatusInternalServerError),
		pdStatusErr(http.StatusInternalServerError), pdStatusErr(http.StatusInternalServerError)}
	require.Error(t, UpdateGroupPoliciesWithRetry(ctx, []string{"g1"}, "fixed"))
	require.Len(t, client.batchCalls, maxRetryTimes+1)

	ctx, cancel := context.WithCancel(ctx)
	cancel()
	client.batchCalls = nil
	client.batchErrs = []error{ctx.Err()}
	require.ErrorIs(t, UpdateGroupPoliciesWithRetry(ctx, []string{"g1"}, "fixed"), context.Canceled)
	require.Empty(t, client.batchCalls)
	require.True(t, IsRetryablePolicyError(context.Canceled))
	require.True(t, IsRetryablePolicyError(context.DeadlineExceeded))
}

func TestCreateReplacementAffinityGroupsWirePayload(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		assert.Equal(t, http.MethodPost, r.Method)
		assert.Equal(t, "/pd/api/v2/affinity-groups", r.URL.Path)
		assert.Equal(t, "true", r.URL.Query().Get("skip_exist_check"))
		body, err := io.ReadAll(r.Body)
		if !assert.NoError(t, err) {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		assert.JSONEq(t, `{"affinity_groups":{
			"g2":{"ranges":[{"start_key":"YQ==","end_key":"Yg=="}],"inherit_policy_from":"g1"},
			"g3":{"ranges":[{"start_key":"Yg==","end_key":"Yw=="}],"inherit_policy_from":"g0"},
			"g4":{"ranges":[{"start_key":"Yw==","end_key":"ZA=="}]}}}`, string(body))
		w.Header().Set("Content-Type", "application/json")
		_, err = io.WriteString(w, `{"affinity_groups":{
			"g2":{"id":"g2","range_count":1},"g3":{"id":"g3","range_count":1},"g4":{"id":"g4","range_count":1}}}`)
		assert.NoError(t, err)
	}))
	t.Cleanup(server.Close)

	discovery := servicediscovery.NewMockServiceDiscovery([]string{server.URL}, nil)
	require.NoError(t, discovery.Init())
	client := pdhttp.NewClientWithServiceDiscovery(t.Name(), discovery)
	t.Cleanup(client.Close)
	groups := map[string][]pdhttp.AffinityGroupKeyRange{
		"g2": {{StartKey: []byte("a"), EndKey: []byte("b")}},
		"g3": {{StartKey: []byte("b"), EndKey: []byte("c")}},
		"g4": {{StartKey: []byte("c"), EndKey: []byte("d")}},
	}
	require.NoError(t, NewPDManager(client).CreateReplacementAffinityGroupsIfNotExists(
		t.Context(), groups, map[string]string{"g2": "g1", "g3": "g0"}))
	require.Equal(t, int32(1), requests.Load())
}

func TestCreateReplacementAffinityGroups(t *testing.T) {
	ctx := t.Context()
	// The mock manager copies the policy of an existing source group.
	mockManager := NewMockManager()
	require.NoError(t, mockManager.CreateAffinityGroupsIfNotExists(ctx, map[string][]pdhttp.AffinityGroupKeyRange{"g1": nil}))
	require.NoError(t, mockManager.UpdateAffinityGroupPolicies(ctx, []string{"g1"}, "fixed"))
	require.NoError(t, mockManager.CreateReplacementAffinityGroupsIfNotExists(ctx, map[string][]pdhttp.AffinityGroupKeyRange{
		"g2": nil, "g3": nil,
	}, map[string]string{"g2": "g1", "g3": "missing"}))
	states, err := mockManager.GetAffinityGroups(ctx, []string{"g2", "g3"})
	require.NoError(t, err)
	require.Equal(t, "fixed", states["g2"].BalancePolicy)
	require.Empty(t, states["g3"].BalancePolicy)
	require.ErrorIs(t, mockManager.UpdateAffinityGroupPolicies(ctx, []string{"g1", "missing"}, "auto"), ErrGroupNotFound)
}

func TestGetAffinityGroupsByPrefixPDManager(t *testing.T) {
	ctx := context.Background()
	client := &mockPDClient{}
	mgr := &pdManager{Client: client}

	expected := map[string]*pdhttp.AffinityGroupState{
		"g1": affinityGroupState("g1"),
		"g2": affinityGroupState("g2"),
	}
	client.On("GetAffinityGroupsByPrefix", mock.Anything, "_tidb_").Return(expected, nil).Once()

	got, err := mgr.GetAffinityGroupsByPrefix(ctx, "_tidb_")
	require.NoError(t, err)
	require.Equal(t, expected, got)

	for _, code := range []int{http.StatusNotFound, http.StatusMethodNotAllowed, http.StatusNotImplemented} {
		client.On("GetAffinityGroupsByPrefix", mock.Anything, "_tidb_").Return(nil, pdStatusErr(code)).Once()
		got, err = mgr.GetAffinityGroupsByPrefix(ctx, "_tidb_")
		require.ErrorIs(t, err, ErrAffinityNotSupported)
		require.Nil(t, got)
	}

	transientErr := pdStatusErr(http.StatusServiceUnavailable)
	client.On("GetAffinityGroupsByPrefix", mock.Anything, "_tidb_").Return(nil, transientErr).Once()
	_, err = mgr.GetAffinityGroupsByPrefix(ctx, "_tidb_")
	require.ErrorIs(t, err, transientErr)

	client.AssertExpectations(t)
}

func TestGetAffinityGroupsByPrefixMockManager(t *testing.T) {
	ctx := context.Background()
	mgr := NewMockManager()

	require.NoError(t, mgr.CreateAffinityGroupsIfNotExists(ctx, map[string][]pdhttp.AffinityGroupKeyRange{
		"g1":    {{StartKey: []byte("a"), EndKey: []byte("b")}},
		"g2":    {{StartKey: []byte("c"), EndKey: []byte("d")}},
		"other": {{StartKey: []byte("e"), EndKey: []byte("f")}},
	}))

	got, err := mgr.GetAffinityGroupsByPrefix(ctx, "g")
	require.NoError(t, err)
	require.Len(t, got, 2)
	require.Equal(t, 1, got["g1"].RangeCount)

	// Mutating the returned map or struct copy must not mutate internal mock state.
	got["g1"].RangeCount = 99
	delete(got, "g2")

	gotAgain, err := mgr.GetAffinityGroupsByPrefix(ctx, "g")
	require.NoError(t, err)
	require.Len(t, gotAgain, 2)
	require.Equal(t, 1, gotAgain["g1"].RangeCount)
	require.Contains(t, gotAgain, "g2")
}

func TestGetAffinityGroupKeyRangesPDManager(t *testing.T) {
	ctx := context.Background()

	t.Run("empty and blank IDs skip PD request", func(t *testing.T) {
		client := &mockPDClient{}
		mgr := &pdManager{Client: client}

		got, err := mgr.GetAffinityGroupKeyRanges(ctx, nil)
		require.NoError(t, err)
		require.Empty(t, got)

		got, err = mgr.GetAffinityGroupKeyRanges(ctx, []string{"", ""})
		require.NoError(t, err)
		require.Empty(t, got)

		prevMgr := manager
		manager = nil
		t.Cleanup(func() { manager = prevMgr })
		got, err = GetGroupKeyRanges(ctx, []string{"g1"})
		require.NoError(t, err)
		require.Empty(t, got)

		client.AssertNotCalled(t, "GetRegionLabelRulesByIDs", mock.Anything, mock.Anything)
	})

	t.Run("batches over 100 IDs and decodes PD JSON label rule data", func(t *testing.T) {
		client := &mockPDClient{}
		prevMgr, prevCli := manager, pdClient
		InitManager(client)
		t.Cleanup(func() {
			manager, pdClient = prevMgr, prevCli
		})

		ids := make([]string, 125)
		ruleIDs := make([]string, 125)
		expected := make(map[string][]pdhttp.AffinityGroupKeyRange, 125)
		for i := range ids {
			id := fmt.Sprintf("_tidb_t_%d", 1000+i)
			ids[i] = id
			ruleIDs[i] = "affinity_group/" + id
			start := []byte(fmt.Sprintf("t%04d", i))
			end := []byte(fmt.Sprintf("t%04d", i+1))
			expected[id] = []pdhttp.AffinityGroupKeyRange{{StartKey: start, EndKey: end}}
		}
		expected[ids[1]] = []pdhttp.AffinityGroupKeyRange{
			{StartKey: []byte("r1_a"), EndKey: []byte("r1_b")},
			{StartKey: []byte("r2_a"), EndKey: []byte("r2_b")},
		}

		makeRuleBatch := func(batchIDs []string) []*pdhttp.LabelRule {
			rules := make([]*pdhttp.LabelRule, len(batchIDs))
			for i, id := range batchIDs {
				ranges := expected[id]
				items := make([]any, len(ranges))
				for j, r := range ranges {
					items[j] = map[string]any{
						"start_key": hex.EncodeToString(r.StartKey),
						"end_key":   hex.EncodeToString(r.EndKey),
					}
				}
				rules[i] = &pdhttp.LabelRule{
					ID:       "affinity_group/" + id,
					RuleType: "key-range",
					Data:     items,
				}
			}
			return rules
		}

		client.On("GetRegionLabelRulesByIDs", ctx, ruleIDs[:100]).Return(makeRuleBatch(ids[:100]), nil).Once()
		client.On("GetRegionLabelRulesByIDs", ctx, ruleIDs[100:]).Return(makeRuleBatch(ids[100:]), nil).Once()

		callIDs := make([]string, 0, len(ids)+3)
		callIDs = append(callIDs, ids...)
		callIDs = append(callIDs, ids[0], "", ids[len(ids)-1])
		origCallIDs := append([]string(nil), callIDs...)

		got, err := GetGroupKeyRanges(ctx, callIDs)
		require.NoError(t, err)
		require.Equal(t, expected, got)
		require.Equal(t, origCallIDs, callIDs)
		client.AssertExpectations(t)
	})

	t.Run("non-key-range unrequested and malformed rules fail closed without breaking valid groups", func(t *testing.T) {
		client := &mockPDClient{}
		mgr := &pdManager{Client: client}

		reqIDs := []string{
			"valid",
			"wrong_type",
			"nil_data",
			"empty_data",
			"bad_hex",
			"missing_end",
			"non_string_key",
			"non_map_elem",
			"dup_corrupt",
			"dup_conflicting_valid",
		}
		ruleIDs := make([]string, len(reqIDs))
		for i, id := range reqIDs {
			ruleIDs[i] = "affinity_group/" + id
		}

		rules := []*pdhttp.LabelRule{
			nil,
			{ID: "schema/test/t1", RuleType: "key-range", Data: []any{map[string]any{"start_key": "61", "end_key": "62"}}},
			{ID: "affinity_group/", RuleType: "key-range", Data: []any{map[string]any{"start_key": "61", "end_key": "62"}}},
			{ID: "affinity_group/unrequested", RuleType: "key-range", Data: []any{map[string]any{"start_key": "61", "end_key": "62"}}},
			{ID: "affinity_group/valid", RuleType: "key-range", Data: []any{map[string]any{"start_key": "7480", "end_key": "7481"}}},
			{ID: "affinity_group/wrong_type", RuleType: "key-prefix", Data: []any{map[string]any{"start_key": "7480", "end_key": "7481"}}},
			{ID: "affinity_group/nil_data", RuleType: "key-range", Data: nil},
			{ID: "affinity_group/empty_data", RuleType: "key-range", Data: []any{}},
			{ID: "affinity_group/bad_hex", RuleType: "key-range", Data: []any{map[string]any{"start_key": "zzzz", "end_key": "7481"}}},
			{ID: "affinity_group/missing_end", RuleType: "key-range", Data: []any{map[string]any{"start_key": "7480"}}},
			{ID: "affinity_group/non_string_key", RuleType: "key-range", Data: []any{map[string]any{"start_key": 123, "end_key": "7481"}}},
			{ID: "affinity_group/non_map_elem", RuleType: "key-range", Data: []any{"not-a-map"}},
			{ID: "affinity_group/dup_corrupt", RuleType: "key-range", Data: []any{map[string]any{"start_key": "7480", "end_key": "7481"}}},
			{ID: "affinity_group/dup_corrupt", RuleType: "key-range", Data: []any{map[string]any{"start_key": "bad", "end_key": "7481"}}},
			{ID: "affinity_group/dup_conflicting_valid", RuleType: "key-range", Data: []any{map[string]any{"start_key": "7480", "end_key": "7481"}}},
			{ID: "affinity_group/dup_conflicting_valid", RuleType: "key-range", Data: []any{map[string]any{"start_key": "7800", "end_key": "7801"}}},
		}
		client.On("GetRegionLabelRulesByIDs", ctx, ruleIDs).Return(rules, nil).Once()

		got, err := mgr.GetAffinityGroupKeyRanges(ctx, reqIDs)
		require.NoError(t, err)
		require.Equal(t, map[string][]pdhttp.AffinityGroupKeyRange{
			"valid": {{StartKey: []byte{0x74, 0x80}, EndKey: []byte{0x74, 0x81}}},
		}, got)
		client.AssertExpectations(t)
	})

	t.Run("unsupported and transient error handling", func(t *testing.T) {
		client := &mockPDClient{}
		mgr := &pdManager{Client: client}
		ruleIDs := []string{"affinity_group/g1"}

		for _, code := range []int{http.StatusNotFound, http.StatusMethodNotAllowed, http.StatusNotImplemented} {
			client.On("GetRegionLabelRulesByIDs", ctx, ruleIDs).Return(nil, pdStatusErr(code)).Once()
			got, err := mgr.GetAffinityGroupKeyRanges(ctx, []string{"g1"})
			require.ErrorIs(t, err, ErrAffinityNotSupported)
			require.Nil(t, got)
		}

		for _, transientErr := range []error{
			pdStatusErr(http.StatusServiceUnavailable),
			errors.New("dial tcp timeout"),
		} {
			client.On("GetRegionLabelRulesByIDs", ctx, ruleIDs).Return(nil, transientErr).Once()
			got, err := mgr.GetAffinityGroupKeyRanges(ctx, []string{"g1"})
			require.ErrorIs(t, err, transientErr)
			require.Nil(t, got)
		}
		client.AssertExpectations(t)
	})
}

func TestGetAffinityGroupKeyRangesMockManager(t *testing.T) {
	ctx := context.Background()
	mgr := NewMockManager()

	inStart := []byte("start_g1")
	inEnd := []byte("end_g1")
	require.NoError(t, mgr.CreateAffinityGroupsIfNotExists(ctx, map[string][]pdhttp.AffinityGroupKeyRange{
		"g1": {{StartKey: inStart, EndKey: inEnd}},
		"g2": {{StartKey: []byte("c"), EndKey: []byte("d")}},
	}))
	// Mutating caller input after create must not affect stored ranges.
	inStart[0] = 'X'

	// Re-creating existing g1 with different ranges is a no-op (SkipExistCheck).
	require.NoError(t, mgr.CreateReplacementAffinityGroupsIfNotExists(ctx, map[string][]pdhttp.AffinityGroupKeyRange{
		"g1": {{StartKey: []byte("overwritten"), EndKey: []byte("overwritten_end")}},
		"g3": {{StartKey: []byte("e"), EndKey: []byte("f")}},
	}, nil))

	got, err := mgr.GetAffinityGroupKeyRanges(ctx, []string{"g1", "g3", "missing"})
	require.NoError(t, err)
	require.Equal(t, map[string][]pdhttp.AffinityGroupKeyRange{
		"g1": {{StartKey: []byte("start_g1"), EndKey: []byte("end_g1")}},
		"g3": {{StartKey: []byte("e"), EndKey: []byte("f")}},
	}, got)

	// Mutating returned slice/bytes must not affect subsequent reads.
	got["g1"][0].StartKey[0] = 'Z'
	got["g1"] = append(got["g1"], pdhttp.AffinityGroupKeyRange{StartKey: []byte("extra")})

	require.NoError(t, mgr.DeleteAffinityGroups(ctx, []string{"g3"}))
	gotAgain, err := mgr.GetAffinityGroupKeyRanges(ctx, []string{"g1", "g2", "g3"})
	require.NoError(t, err)
	require.Equal(t, map[string][]pdhttp.AffinityGroupKeyRange{
		"g1": {{StartKey: []byte("start_g1"), EndKey: []byte("end_g1")}},
		"g2": {{StartKey: []byte("c"), EndKey: []byte("d")}},
	}, gotAgain)
}

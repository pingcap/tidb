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

func (m *mockPDClient) GetRegionLabelRulesByIDs(ctx context.Context, ids []string) ([]*pdhttp.LabelRule, error) {
	args := m.Called(ctx, ids)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).([]*pdhttp.LabelRule), args.Error(1)
}

func (m *mockPDClient) BatchDeleteAffinityGroups(ctx context.Context, ids []string, force bool) error {
	return m.Called(ctx, ids, force).Error(0)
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
	require.True(t, IsPDHTTPStatusError(err, http.StatusBadRequest))
	require.False(t, IsPDHTTPStatusError(err, http.StatusConflict))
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
		require.NoError(t, err)
		require.Empty(t, got)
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

func TestGetGroupRanges(t *testing.T) {
	prevManager := manager
	t.Cleanup(func() { manager = prevManager })
	ctx := context.Background()
	manager = nil
	_, err := GetGroupRanges(ctx, []string{"g"})
	require.ErrorContains(t, err, "not initialized")

	client := &mockPDClient{}
	manager = NewPDManager(client)
	hexRange := map[string]any{"start_key": "61", "end_key": "62"}
	rule := func(id string, data any) *pdhttp.LabelRule {
		return &pdhttp.LabelRule{ID: "affinity_group/" + id, Data: data}
	}
	ids := []string{"ok", "absent", "empty", "bad_type", "bad_hex", "no_end"}
	ruleIDs := make([]string, 0, len(ids))
	for _, id := range ids {
		ruleIDs = append(ruleIDs, "affinity_group/"+id)
	}
	// Transient errors are retried.
	client.On("GetRegionLabelRulesByIDs", mock.Anything, ruleIDs).Return(nil, pdStatusErr(http.StatusServiceUnavailable)).Once()
	client.On("GetRegionLabelRulesByIDs", mock.Anything, ruleIDs).Return([]*pdhttp.LabelRule{
		rule("ok", []any{hexRange}),
		rule("empty", []any{}),
		rule("bad_type", "x"),
		rule("bad_hex", []any{map[string]any{"start_key": "zz", "end_key": "62"}}),
		rule("no_end", []any{hexRange, map[string]any{"start_key": "61"}}),
	}, nil).Once()
	got, err := GetGroupRanges(ctx, ids)
	require.NoError(t, err)
	require.Equal(t, map[string][]pdhttp.AffinityGroupKeyRange{
		"ok":       {{StartKey: []byte("a"), EndKey: []byte("b")}},
		"empty":    {},
		"bad_type": nil, "bad_hex": nil, "no_end": nil,
	}, got)

	// A rejected request is not retried.
	client.On("GetRegionLabelRulesByIDs", mock.Anything, []string{"affinity_group/g"}).Return(nil, pdStatusErr(http.StatusBadRequest)).Once()
	_, err = GetGroupRanges(ctx, []string{"g"})
	require.Error(t, err)
	require.False(t, IsRetryableGroupError(err))
	require.False(t, IsRetryableGroupError(errors.Annotate(ErrAPINotSupported, "x")))
	client.AssertExpectations(t)

	// The mock manager keeps the ranges of a group until it is deleted.
	manager = NewMockManager()
	ranges := []pdhttp.AffinityGroupKeyRange{{StartKey: []byte("a"), EndKey: []byte("b")}}
	require.NoError(t, manager.CreateAffinityGroupsIfNotExists(ctx, map[string][]pdhttp.AffinityGroupKeyRange{"g": ranges}))
	require.NoError(t, manager.CreateAffinityGroupsIfNotExists(ctx, map[string][]pdhttp.AffinityGroupKeyRange{"g": nil}))
	got, err = GetGroupRanges(ctx, []string{"g", "other"})
	require.NoError(t, err)
	require.Equal(t, map[string][]pdhttp.AffinityGroupKeyRange{"g": ranges}, got)
	require.NoError(t, manager.DeleteAffinityGroups(ctx, []string{"g"}))
	got, err = GetGroupRanges(ctx, []string{"g"})
	require.NoError(t, err)
	require.Empty(t, got)
}

func TestStrictGetAffinityGroupsReportUnsupported(t *testing.T) {
	ctx := context.Background()
	prevManager, prevClient := manager, pdClient
	t.Cleanup(func() {
		manager, pdClient = prevManager, prevClient
	})

	// Uninitialized package state fails closed for strict reads without panicking.
	manager, pdClient = nil, nil
	got, err := GetGroups(ctx, []string{"g1"})
	require.NoError(t, err)
	require.Empty(t, got)
	got, err = GetExistingGroups(ctx, nil)
	require.NoError(t, err)
	require.Empty(t, got)
	_, err = GetExistingGroups(ctx, []string{"g1"})
	require.ErrorContains(t, err, "not initialized")
	_, err = GetExistingGroupsByPrefix(ctx, "g")
	require.ErrorContains(t, err, "not initialized")

	// Strict reads route through manager even when pdClient is nil, fail fast on
	// 404/405/501 without retrying, and distinguish PD group-not-found from an
	// unsupported endpoint.
	client := &mockPDClient{}
	manager = NewPDManager(client)
	pdClient = nil

	for _, code := range []int{http.StatusNotFound, http.StatusMethodNotAllowed, http.StatusNotImplemented} {
		client.On("GetAffinityGroups", mock.Anything, []string{"g1"}).Return(nil, pdStatusErr(code)).Twice()
		got, err = GetGroups(ctx, []string{"g1"})
		require.NoError(t, err)
		require.Empty(t, got)
		_, err = GetExistingGroups(ctx, []string{"g1"})
		require.ErrorIs(t, err, ErrAPINotSupported)

		client.On("GetAffinityGroupsByPrefix", mock.Anything, "g").Return(nil, pdStatusErr(code)).Twice()
		got, err = GetGroupsByPrefix(ctx, "g")
		require.NoError(t, err)
		require.Empty(t, got)
		_, err = GetExistingGroupsByPrefix(ctx, "g")
		require.ErrorIs(t, err, ErrAPINotSupported)
	}

	groupNotFoundErr := pdStatusErrWithBody(http.StatusNotFound, pdGroupNotFoundBody)
	client.On("GetAffinityGroups", mock.Anything, []string{"g1"}).Return(nil, groupNotFoundErr).Once()
	_, err = GetExistingGroups(ctx, []string{"g1"})
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrAPINotSupported)

	// Transient 5xx / network errors retry and recover.
	expected := map[string]*pdhttp.AffinityGroupState{"g1": affinityGroupState("g1")}
	InitManager(client)
	client.On("GetAffinityGroups", mock.Anything, []string{"g1"}).Return(nil, pdStatusErr(http.StatusServiceUnavailable)).Once()
	client.On("GetAffinityGroups", mock.Anything, []string{"g1"}).Return(nil, errors.New("connection reset")).Once()
	client.On("GetAffinityGroups", mock.Anything, []string{"g1"}).Return(expected, nil).Once()
	got, err = GetExistingGroups(ctx, []string{"g1"})
	require.NoError(t, err)
	require.Equal(t, expected, got)

	client.On("GetAffinityGroupsByPrefix", mock.Anything, "g").Return(nil, pdStatusErr(http.StatusServiceUnavailable)).Once()
	client.On("GetAffinityGroupsByPrefix", mock.Anything, "g").Return(nil, errors.New("connection reset")).Once()
	client.On("GetAffinityGroupsByPrefix", mock.Anything, "g").Return(expected, nil).Once()
	got, err = GetExistingGroupsByPrefix(ctx, "g")
	require.NoError(t, err)
	require.Equal(t, expected, got)

	// Explicit nil state entries from PD are ignored rather than treated as present.
	client.On("GetAffinityGroups", mock.Anything, []string{"g1", "g_nil"}).Return(map[string]*pdhttp.AffinityGroupState{
		"g1":    affinityGroupState("g1"),
		"g_nil": nil,
	}, nil).Once()
	got, err = GetExistingGroups(ctx, []string{"g1", "g_nil"})
	require.NoError(t, err)
	require.Equal(t, expected, got)

	client.On("GetAffinityGroupsByPrefix", mock.Anything, "g").Return(map[string]*pdhttp.AffinityGroupState{
		"g1":    affinityGroupState("g1"),
		"g_nil": nil,
	}, nil).Once()
	got, err = GetExistingGroupsByPrefix(ctx, "g")
	require.NoError(t, err)
	require.Equal(t, expected, got)

	// Exhausting maxRetryTimes fails closed on persistent 503s.
	client.On("GetAffinityGroups", mock.Anything, []string{"g_exhaust"}).Return(nil, pdStatusErr(http.StatusServiceUnavailable)).Times(maxRetryTimes + 1)
	_, err = GetExistingGroups(ctx, []string{"g_exhaust"})
	require.ErrorContains(t, err, "503")

	client.On("GetAffinityGroupsByPrefix", mock.Anything, "g_exhaust").Return(nil, pdStatusErr(http.StatusServiceUnavailable)).Times(maxRetryTimes + 1)
	_, err = GetExistingGroupsByPrefix(ctx, "g_exhaust")
	require.ErrorContains(t, err, "503")

	// Cancelled contexts abort strict reads immediately without calling PD.
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	_, err = GetExistingGroups(canceledCtx, []string{"g1"})
	require.ErrorIs(t, err, context.Canceled)
	_, err = GetExistingGroupsByPrefix(canceledCtx, "g")
	require.ErrorIs(t, err, context.Canceled)

	// Multi-batch (> maxAffinityGroupIDsCount) strict reads still fail fast with
	// ErrAPINotSupported when a later batch hits an unsupported endpoint.
	manyIDs := make([]string, maxAffinityGroupIDsCount+1)
	for i := range manyIDs {
		manyIDs[i] = fmt.Sprintf("g%03d", i)
	}
	client.On("GetAffinityGroups", mock.Anything, manyIDs[:maxAffinityGroupIDsCount]).Return(map[string]*pdhttp.AffinityGroupState{
		manyIDs[0]: affinityGroupState(manyIDs[0]),
	}, nil).Once()
	client.On("GetAffinityGroups", mock.Anything, manyIDs[maxAffinityGroupIDsCount:]).Return(nil, pdStatusErr(http.StatusNotImplemented)).Once()
	_, err = GetExistingGroups(ctx, manyIDs)
	require.ErrorIs(t, err, ErrAPINotSupported)

	client.AssertExpectations(t)
}

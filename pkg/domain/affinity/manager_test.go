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
	"strings"
	"testing"

	"github.com/pingcap/errors"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	pdhttp "github.com/tikv/pd/client/http"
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
		{"unsupported endpoint", pdStatusErr(http.StatusNotFound), false},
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

func testCreateGroupsIfNotExistsRechecksSingleGroupConflict(t *testing.T) {
	ctx := context.Background()
	conflict := pdStatusErr(http.StatusConflict)
	groups := map[string][]pdhttp.AffinityGroupKeyRange{
		"g1": {{StartKey: []byte("a"), EndKey: []byte("b")}},
	}
	for _, tc := range []struct {
		name       string
		rangeCount int
		attempts   int
	}{
		{"positive range count", 1, 1},
		{"zero range count", 0, maxRetryTimes + 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &mockPDClient{}
			InitManager(client)
			t.Cleanup(func() { InitManager(nil) })
			state := affinityGroupState("g1")
			state.RangeCount = tc.rangeCount
			states := map[string]*pdhttp.AffinityGroupState{"g1": state}
			ids := []string{"g1"}
			var calls []*mock.Call
			for range tc.attempts {
				calls = append(calls,
					client.On("CreateAffinityGroups", ctx, groups, 1).Return(nil, conflict).Once(),
					client.On("GetAffinityGroups", ctx, ids).Return(states, nil).Once(),
				)
				if tc.rangeCount > 0 {
					continue
				}
				calls = append(calls,
					client.On("CreateAffinityGroups", ctx, groups, 0).Return(nil, conflict).Once(),
					client.On("GetAffinityGroups", ctx, ids).Return(states, nil).Once(),
				)
			}
			mock.InOrder(calls...)

			err := CreateGroupsIfNotExists(ctx, groups)
			if tc.rangeCount > 0 {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, conflict)
			}
			client.AssertExpectations(t)
		})
	}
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
	createOpts  int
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

func (c *policyPDClient) CreateAffinityGroups(
	_ context.Context,
	groups map[string][]pdhttp.AffinityGroupKeyRange,
	opts ...pdhttp.CreateAffinityGroupsOption,
) (map[string]*pdhttp.AffinityGroupState, error) {
	c.createOpts = len(opts)
	states := make(map[string]*pdhttp.AffinityGroupState, len(groups))
	for id := range groups {
		states[id] = affinityGroupState(id)
	}
	return states, nil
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

	// A request has at most 1024 groups.
	ids := make([]string, maxPolicyGroupIDsPerRequest+1)
	for i := range ids {
		ids[i] = fmt.Sprintf("_tidb_pt_1_p%d", i+2)
	}
	require.NoError(t, manager.UpdateAffinityGroupPolicies(ctx, ids, "fixed"))
	require.Len(t, client.batchCalls, 2)
	require.Len(t, client.batchCalls[0], maxPolicyGroupIDsPerRequest)
	require.Equal(t, ids[maxPolicyGroupIDsPerRequest:], client.batchCalls[1])
	require.Empty(t, client.singleCalls)

	// A failure after the first request tells how many groups have the policy.
	client = &policyPDClient{batchErrs: []error{nil, pdStatusErr(http.StatusInternalServerError)}}
	manager = &pdManager{Client: client}
	err := manager.UpdateAffinityGroupPolicies(ctx, ids, "fixed")
	require.ErrorContains(t, err, fmt.Sprintf("set the balance policy of %d of %d affinity groups before the failure",
		maxPolicyGroupIDsPerRequest, len(ids)))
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

func TestCreateReplacementAffinityGroups(t *testing.T) {
	ctx := context.Background()
	groups := map[string][]pdhttp.AffinityGroupKeyRange{"g2": {{StartKey: []byte("a"), EndKey: []byte("b")}}}

	client := &policyPDClient{}
	manager := &pdManager{Client: client}
	require.NoError(t, manager.CreateReplacementAffinityGroupsIfNotExists(ctx, groups, map[string]string{"g2": "g1"}))
	require.Equal(t, 2, client.createOpts, "skip_exist_check and inherit_policy_from")
	require.NoError(t, manager.CreateAffinityGroupsIfNotExists(ctx, groups))
	require.Equal(t, 1, client.createOpts, "skip_exist_check only")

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

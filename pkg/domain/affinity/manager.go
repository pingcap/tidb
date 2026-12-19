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

package affinity

import (
	"context"
	stderrors "errors"
	"maps"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"

	"github.com/pingcap/errors"
	pdhttp "github.com/tikv/pd/client/http"
)

// Manager manages affinity groups with PD.
type Manager interface {
	CreateAffinityGroupsIfNotExists(ctx context.Context, groups map[string][]pdhttp.AffinityGroupKeyRange) error
	// CreateReplacementAffinityGroupsIfNotExists is CreateAffinityGroupsIfNotExists,
	// except that a new group takes the balance policy of the group that
	// inheritPolicyFrom maps its ID to.
	CreateReplacementAffinityGroupsIfNotExists(ctx context.Context, groups map[string][]pdhttp.AffinityGroupKeyRange, inheritPolicyFrom map[string]string) error
	DeleteAffinityGroups(ctx context.Context, ids []string) error
	GetAffinityGroups(ctx context.Context, ids []string) (map[string]*pdhttp.AffinityGroupState, error)
	GetAffinityGroupsByPrefix(ctx context.Context, prefix string) (map[string]*pdhttp.AffinityGroupState, error)
	// UpdateAffinityGroupPolicies sets the balance policy of the affinity groups.
	// It returns ErrGroupNotFound if a group does not exist, and
	// ErrPolicyNotSupported if PD has no API to set balance policies.
	UpdateAffinityGroupPolicies(ctx context.Context, ids []string, policy string) error
}

type pdManager struct {
	pdhttp.Client
}

const (
	// Keep each ids query under a conservative URI budget to avoid request-line
	// limits in proxies and gateways.
	maxAffinityGroupIDsQueryLen = 4096
	// Cap the number of IDs in each PD request.
	maxAffinityGroupIDsCount = 100
	// pdGroupNotFoundCode is in the body of the 404 response of PD for a missing
	// group. A 404 response without it means that PD does not have the API.
	pdGroupNotFoundCode = "PD:affinity:ErrAffinityGroupNotFound"
)

// NewPDManager creates a new affinity manager that uses PD HTTP client.
func NewPDManager(client pdhttp.Client) Manager {
	return &pdManager{client}
}

// CreateAffinityGroupsIfNotExists creates affinity groups in PD.
// PD skips existing groups. The returned state must have key ranges for every group.
func (m *pdManager) CreateAffinityGroupsIfNotExists(ctx context.Context, groups map[string][]pdhttp.AffinityGroupKeyRange) error {
	return m.CreateReplacementAffinityGroupsIfNotExists(ctx, groups, nil)
}

// CreateReplacementAffinityGroupsIfNotExists creates affinity groups in PD as
// CreateAffinityGroupsIfNotExists does. A new group takes the balance policy of
// the group that inheritPolicyFrom maps its ID to; PD skips a source group that
// does not exist, and an older PD ignores the field.
func (m *pdManager) CreateReplacementAffinityGroupsIfNotExists(ctx context.Context, groups map[string][]pdhttp.AffinityGroupKeyRange, inheritPolicyFrom map[string]string) error {
	if len(groups) == 0 {
		return nil
	}

	opts := []pdhttp.CreateAffinityGroupsOption{pdhttp.WithSkipExistCheck()}
	if len(inheritPolicyFrom) > 0 {
		opts = append(opts, pdhttp.WithInheritPolicyFrom(inheritPolicyFrom))
	}
	states, err := m.Client.CreateAffinityGroups(ctx, groups, opts...)
	if err != nil {
		return err
	}
	return validateCreatedAffinityGroups(groups, states)
}

// UpdateAffinityGroupPolicies sets the balance policy of the affinity groups in PD.
func (m *pdManager) UpdateAffinityGroupPolicies(ctx context.Context, ids []string, policy string) error {
	if len(ids) == 0 {
		return nil
	}
	// PD checks all groups before splitting the writes into transactions.
	_, err := m.Client.UpdateAffinityGroupPolicies(ctx, ids, policy)
	switch {
	case isPDGroupNotFound(err):
		return errors.Annotate(ErrGroupNotFound, err.Error())
	case isPDRouteNotFound(err):
		return errors.Annotate(ErrPolicyNotSupported, err.Error())
	}
	return err
}

func isPDGroupNotFound(err error) bool {
	return IsPDHTTPStatusError(err, http.StatusNotFound) && strings.Contains(err.Error(), pdGroupNotFoundCode)
}

// isPDRouteNotFound reports whether PD answered that it has no such API.
func isPDRouteNotFound(err error) bool {
	return IsPDHTTPStatusError(err, http.StatusNotFound) && !strings.Contains(err.Error(), pdGroupNotFoundCode) ||
		IsPDHTTPStatusError(err, http.StatusMethodNotAllowed)
}

// DeleteAffinityGroups force-deletes affinity groups in PD in bounded batches.
// It succeeds if the groups are already absent or the PD version lacks the affinity endpoint.
func (m *pdManager) DeleteAffinityGroups(ctx context.Context, ids []string) error {
	for i := 0; i < len(ids); i += maxAffinityGroupIDsCount {
		end := min(i+maxAffinityGroupIDsCount, len(ids))
		err := m.Client.BatchDeleteAffinityGroups(ctx, ids[i:end], true)
		// PD ignores missing group IDs for a forced batch delete. Older PD
		// versions without the affinity endpoint return unsupported status codes.
		if isUnsupportedError(err) {
			return nil
		}
		if err != nil && !isPDGroupNotFound(err) {
			return err
		}
	}
	return nil
}

// GetAffinityGroups gets affinity groups from PD.
func (m *pdManager) GetAffinityGroups(ctx context.Context, ids []string) (map[string]*pdhttp.AffinityGroupState, error) {
	return m.getAffinityGroups(ctx, ids, false)
}

// getAffinityGroups is GetAffinityGroups. If strict, it returns
// ErrAPINotSupported instead of an empty result when PD has no such API.
func (m *pdManager) getAffinityGroups(ctx context.Context, ids []string, strict bool) (map[string]*pdhttp.AffinityGroupState, error) {
	if len(ids) == 0 {
		return make(map[string]*pdhttp.AffinityGroupState), nil
	}

	uniqueIDs := make([]string, 0, len(ids))
	seen := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		if _, exists := seen[id]; exists {
			continue
		}
		if affinityGroupIDsEscapedQueryLen([]string{id}) > maxAffinityGroupIDsQueryLen {
			return nil, errors.Errorf("affinity group ID exceeds the PD query length budget: %q", id)
		}
		seen[id] = struct{}{}
		uniqueIDs = append(uniqueIDs, id)
	}

	result := make(map[string]*pdhttp.AffinityGroupState, len(uniqueIDs))
	for start := 0; start < len(uniqueIDs); {
		end, queryLen := start, 0
		for end < len(uniqueIDs) && end-start < maxAffinityGroupIDsCount {
			idQueryLen := affinityGroupIDsEscapedQueryLen(uniqueIDs[end : end+1])
			if end > start {
				idQueryLen++ // The separator between ids parameters.
			}
			if queryLen+idQueryLen > maxAffinityGroupIDsQueryLen {
				break
			}
			queryLen += idQueryLen
			end++
		}

		batch := uniqueIDs[start:end]
		groups, err := m.Client.GetAffinityGroups(ctx, batch)
		if isUnsupportedError(err) {
			if strict {
				return nil, errors.Annotate(ErrAPINotSupported, err.Error())
			}
			// A PD without the affinity endpoint has no more states to return.
			return result, nil
		}
		if err != nil {
			return nil, err
		}
		for _, id := range batch {
			if group := groups[id]; group != nil {
				result[id] = group
			}
		}
		start = end
	}
	return result, nil
}

// GetAffinityGroupsByPrefix gets the affinity groups whose IDs start with prefix from PD.
func (m *pdManager) GetAffinityGroupsByPrefix(ctx context.Context, prefix string) (map[string]*pdhttp.AffinityGroupState, error) {
	return m.getAffinityGroupsByPrefix(ctx, prefix, false)
}

// getAffinityGroupsByPrefix is GetAffinityGroupsByPrefix. If strict, it returns
// ErrAPINotSupported instead of an empty result when PD has no such API.
func (m *pdManager) getAffinityGroupsByPrefix(ctx context.Context, prefix string, strict bool) (map[string]*pdhttp.AffinityGroupState, error) {
	groups, err := m.Client.GetAffinityGroupsByPrefix(ctx, prefix)
	if isUnsupportedError(err) {
		if strict {
			return nil, errors.Annotate(ErrAPINotSupported, err.Error())
		}
		return make(map[string]*pdhttp.AffinityGroupState), nil
	}
	if err != nil {
		return nil, err
	}
	for id, group := range groups {
		if group == nil {
			delete(groups, id)
		}
	}
	return groups, nil
}

func isValidAffinityGroupState(id string, state *pdhttp.AffinityGroupState) bool {
	return state != nil && state.ID == id && state.RangeCount > 0
}

func validateCreatedAffinityGroups(groups map[string][]pdhttp.AffinityGroupKeyRange, states map[string]*pdhttp.AffinityGroupState) error {
	for id := range groups {
		if !isValidAffinityGroupState(id, states[id]) {
			return errors.Errorf("PD returned no valid affinity group state for group %q after creation", id)
		}
	}
	return nil
}

func affinityGroupIDsEscapedQueryLen(ids []string) int {
	if len(ids) == 0 {
		return 0
	}
	total := 0
	for i, id := range ids {
		if i == 0 {
			total += len("ids=")
		} else {
			total += len("&ids=")
		}
		total += len(url.QueryEscape(id))
	}
	return total
}

// IsPDHTTPStatusError reports whether err carries a PD HTTP status equal to statusCode.
func IsPDHTTPStatusError(err error, statusCode int) bool {
	code, ok := extractPDHTTPStatusCode(err)
	return ok && code == statusCode
}

func extractPDHTTPStatusCode(err error) (int, bool) {
	if err == nil {
		return 0, false
	}

	var statusErr interface{ HTTPStatusCode() int }
	if stderrors.As(err, &statusErr) {
		return statusErr.HTTPStatusCode(), true
	}

	const statusPrefix = "request pd http api failed with status: '"
	status, ok := strings.CutPrefix(errors.Cause(err).Error(), statusPrefix)
	if !ok {
		return 0, false
	}

	end := 0
	for end < len(status) && status[end] >= '0' && status[end] <= '9' {
		end++
	}
	if end == 0 {
		return 0, false
	}

	code, convErr := strconv.Atoi(status[:end])
	if convErr != nil {
		return 0, false
	}
	return code, true
}

type mockManager struct {
	sync.RWMutex
	groups map[string]*pdhttp.AffinityGroupState
}

// NewMockManager creates a mock affinity manager for testing.
func NewMockManager() Manager {
	return &mockManager{
		groups: make(map[string]*pdhttp.AffinityGroupState),
	}
}

func (m *mockManager) CreateAffinityGroupsIfNotExists(ctx context.Context, groups map[string][]pdhttp.AffinityGroupKeyRange) error {
	return m.CreateReplacementAffinityGroupsIfNotExists(ctx, groups, nil)
}

func (m *mockManager) CreateReplacementAffinityGroupsIfNotExists(_ context.Context, groups map[string][]pdhttp.AffinityGroupKeyRange, inheritPolicyFrom map[string]string) error {
	if len(groups) == 0 {
		return nil
	}
	m.Lock()
	defer m.Unlock()

	if m.groups == nil {
		m.groups = make(map[string]*pdhttp.AffinityGroupState)
	}

	// Idempotent: only create groups that don't already exist. As in PD, a new
	// group takes the policy of its source group as the source was before this
	// request.
	created := make(map[string]*pdhttp.AffinityGroupState, len(groups))
	for id, ranges := range groups {
		if _, exists := m.groups[id]; !exists {
			state := &pdhttp.AffinityGroupState{
				AffinityGroup: pdhttp.AffinityGroup{
					ID: id,
				},
				RangeCount: len(ranges),
			}
			if source, ok := m.groups[inheritPolicyFrom[id]]; ok {
				state.BalancePolicy = source.BalancePolicy
			}
			created[id] = state
		}
	}
	maps.Copy(m.groups, created)
	return nil
}

func (m *mockManager) UpdateAffinityGroupPolicies(_ context.Context, ids []string, policy string) error {
	m.Lock()
	defer m.Unlock()
	for _, id := range ids {
		if _, ok := m.groups[id]; !ok {
			return errors.Annotatef(ErrGroupNotFound, "affinity group %s not found", id)
		}
	}
	for _, id := range ids {
		// Replace the state instead of changing it, as the caller of
		// GetAffinityGroups may still read the old one.
		state := *m.groups[id]
		state.BalancePolicy = policy
		m.groups[id] = &state
	}
	return nil
}

func (m *mockManager) DeleteAffinityGroups(_ context.Context, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	m.Lock()
	for _, id := range ids {
		delete(m.groups, id)
	}
	m.Unlock()
	return nil
}

func (m *mockManager) GetAffinityGroups(_ context.Context, ids []string) (map[string]*pdhttp.AffinityGroupState, error) {
	m.RLock()
	defer m.RUnlock()

	result := make(map[string]*pdhttp.AffinityGroupState)
	for _, id := range ids {
		if state, ok := m.groups[id]; ok {
			result[id] = state
		}
	}
	return result, nil
}

func (m *mockManager) GetAffinityGroupsByPrefix(_ context.Context, prefix string) (map[string]*pdhttp.AffinityGroupState, error) {
	m.RLock()
	defer m.RUnlock()

	result := make(map[string]*pdhttp.AffinityGroupState)
	for id, state := range m.groups {
		if !strings.HasPrefix(id, prefix) {
			continue
		}
		copied := *state
		result[id] = &copied
	}
	return result, nil
}

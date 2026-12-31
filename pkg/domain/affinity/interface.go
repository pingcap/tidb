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
	"net/http"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/util/logutil"
	pdhttp "github.com/tikv/pd/client/http"
	"go.uber.org/zap"
)

const (
	// maxRetryTimes is the max retry times for affinity group operations
	maxRetryTimes = 3
	// retryInterval is the sleep time before next retry
	retryInterval = 200 * time.Millisecond
)

var (
	manager  Manager
	pdClient pdhttp.Client
)

var (
	// ErrGroupNotFound means that PD has no affinity group with a requested ID.
	ErrGroupNotFound = errors.New("affinity group not found in PD")
	// ErrAPINotSupported means that PD has no API to read affinity groups.
	ErrAPINotSupported = errors.New("PD does not support the affinity group API")
	// ErrPolicyNotSupported means that PD has no API to set the balance policy of affinity groups.
	ErrPolicyNotSupported = errors.New("PD does not support the balance policy of affinity groups")
)

// InitManager initializes the package-level affinity manager and PD client.
// This is called by infosync during initialization.
func InitManager(pdCli pdhttp.Client) {
	if pdCli == nil {
		manager = NewMockManager()
	} else {
		manager = NewPDManager(pdCli)
	}
	pdClient = pdCli
}

// CreateGroupsIfNotExists creates affinity groups in PD (idempotent).
// PD skips groups that already exist.
// This makes the operation safe for DDL job retries (e.g., after Owner switch or network failures).
func CreateGroupsIfNotExists(ctx context.Context, groups map[string][]pdhttp.AffinityGroupKeyRange) error {
	if len(groups) == 0 {
		return nil
	}
	return retryTransientError(ctx, func(reqCtx context.Context) error {
		return manager.CreateAffinityGroupsIfNotExists(reqCtx, groups)
	}, isRetryableError)
}

// CreateReplacementGroupsIfNotExists is CreateGroupsIfNotExists for groups that
// replace others, such as the groups of the tables and partitions that TRUNCATE
// gives new IDs. A new group takes the balance policy of the group that
// inheritPolicyFrom maps its ID to. PD skips a source group that does not exist,
// and a group that exists keeps its policy, so a retried DDL job does not reset
// it. A PD without balance policies ignores the mapping.
func CreateReplacementGroupsIfNotExists(ctx context.Context, groups map[string][]pdhttp.AffinityGroupKeyRange, inheritPolicyFrom map[string]string) error {
	if len(groups) == 0 {
		return nil
	}
	return retryTransientError(ctx, func(reqCtx context.Context) error {
		return manager.CreateReplacementAffinityGroupsIfNotExists(reqCtx, groups, inheritPolicyFrom)
	}, isRetryableError)
}

// UpdateGroupPoliciesWithRetry sets the balance policy of affinity groups in PD.
// It retries an error that may pass, such as an unavailable PD, and returns
// ErrGroupNotFound or ErrPolicyNotSupported without a retry. After a failure,
// some groups may have the policy already, and setting it again finishes the
// change, because PD does not write a group that has the policy.
func UpdateGroupPoliciesWithRetry(ctx context.Context, ids []string, policy string) error {
	if len(ids) == 0 {
		return nil
	}
	return retryTransientError(ctx, func(reqCtx context.Context) error {
		return manager.UpdateAffinityGroupPolicies(reqCtx, ids, policy)
	}, IsRetryablePolicyError)
}

// retryTransientError retries idempotent PD requests without holding up a
// cancelled job step. maxRetryTimes counts retries after the first request.
func retryTransientError(ctx context.Context, operation func(context.Context) error, isRetryable func(error) bool) error {
	if ctx == nil {
		ctx = context.Background()
	}
	for i := 0; ; i++ {
		if err := ctx.Err(); err != nil {
			return errors.Trace(err)
		}
		err := operation(ctx)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return errors.Trace(ctx.Err())
		}
		if !isRetryable(err) || i == maxRetryTimes {
			return err
		}
		select {
		case <-ctx.Done():
			return errors.Trace(ctx.Err())
		case <-time.After(retryInterval):
		}
	}
}

func isRetryableError(err error) bool {
	if err == nil {
		return false
	}
	code, ok := extractPDHTTPStatusCode(err)
	return !ok || code >= http.StatusInternalServerError
}

// IsRetryablePolicyError reports whether an error of a policy request may pass:
// an error without an HTTP status, such as a network error, or a 5xx status.
// A cancelled or timed-out request can be retried with a new job step context.
func IsRetryablePolicyError(err error) bool {
	switch errors.Cause(err) {
	case nil, ErrGroupNotFound, ErrPolicyNotSupported:
		return false
	}
	return isRetryableError(err)
}

// DeleteGroups removes affinity groups in PD with force=true. It succeeds if
// the groups are already absent or PD does not support affinity groups.
func DeleteGroups(ctx context.Context, ids []string) error {
	if len(ids) == 0 || manager == nil {
		return nil
	}
	return manager.DeleteAffinityGroups(ctx, ids)
}

// DeleteGroupsWithRetry deletes groups with retry logic.
// This is a best-effort cleanup operation. Errors are logged on final failure.
func DeleteGroupsWithRetry(ctx context.Context, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	var err error
	for i := 0; i <= maxRetryTimes; i++ {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		err = DeleteGroups(ctx, ids)
		if err == nil {
			return nil
		}
		if i != maxRetryTimes {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(retryInterval):
			}
		} else {
			// Only log error on final retry failure
			logutil.BgLogger().Error("Failed to delete affinity groups after retries", zap.Error(err), zap.Strings("groupIDs", ids))
		}
	}
	return err
}

// IsRetryableGroupError reports whether an error of a request that reads or
// writes affinity groups may pass. PD answers that it rejects the request, or
// that it has no such API, are not retryable.
func IsRetryableGroupError(err error) bool {
	if errors.Cause(err) == ErrAPINotSupported {
		return false
	}
	return isRetryableError(err)
}

// GetGroups gets affinity groups by their IDs.
func GetGroups(ctx context.Context, ids []string) (map[string]*pdhttp.AffinityGroupState, error) {
	if len(ids) == 0 || manager == nil {
		return make(map[string]*pdhttp.AffinityGroupState), nil
	}
	return manager.GetAffinityGroups(ctx, ids)
}

// GetExistingGroups is GetGroups, except that it retries transient PD errors,
// fails if the affinity manager is uninitialized, and returns ErrAPINotSupported
// rather than an empty result if PD does not support the affinity group API, so
// the caller can tell an absent group from one that cannot be read.
func GetExistingGroups(ctx context.Context, ids []string) (map[string]*pdhttp.AffinityGroupState, error) {
	if len(ids) == 0 {
		return make(map[string]*pdhttp.AffinityGroupState), nil
	}
	mgr := manager
	if mgr == nil {
		return nil, errors.New("affinity manager is not initialized")
	}
	var groups map[string]*pdhttp.AffinityGroupState
	err := retryTransientError(ctx, func(reqCtx context.Context) error {
		var err error
		if pm, ok := mgr.(*pdManager); ok {
			groups, err = pm.getAffinityGroups(reqCtx, ids, true)
		} else {
			groups, err = mgr.GetAffinityGroups(reqCtx, ids)
		}
		return err
	}, IsRetryableGroupError)
	if err != nil {
		return nil, err
	}
	return groups, nil
}

// GetGroupRanges gets the key ranges that PD holds for affinity groups. The
// result has no entry for a group without ranges, and a nil entry for a group
// whose ranges cannot be parsed. It retries transient PD errors.
func GetGroupRanges(ctx context.Context, ids []string) (map[string][]pdhttp.AffinityGroupKeyRange, error) {
	mgr := manager
	if mgr == nil {
		return nil, errors.New("affinity manager is not initialized")
	}
	var ranges map[string][]pdhttp.AffinityGroupKeyRange
	err := retryTransientError(ctx, func(reqCtx context.Context) (err error) {
		ranges, err = mgr.GetAffinityGroupRanges(reqCtx, ids)
		return err
	}, IsRetryableGroupError)
	return ranges, err
}

// GetExistingGroupsByPrefix is GetGroupsByPrefix, except that it retries
// transient PD errors, fails if the affinity manager is uninitialized, and
// returns ErrAPINotSupported rather than an empty result if PD does not support
// the affinity group API.
func GetExistingGroupsByPrefix(ctx context.Context, prefix string) (map[string]*pdhttp.AffinityGroupState, error) {
	mgr := manager
	if mgr == nil {
		return nil, errors.New("affinity manager is not initialized")
	}
	var groups map[string]*pdhttp.AffinityGroupState
	err := retryTransientError(ctx, func(reqCtx context.Context) error {
		var err error
		if pm, ok := mgr.(*pdManager); ok {
			groups, err = pm.getAffinityGroupsByPrefix(reqCtx, prefix, true)
		} else {
			groups, err = mgr.GetAffinityGroupsByPrefix(reqCtx, prefix)
		}
		return err
	}, IsRetryableGroupError)
	if err != nil {
		return nil, err
	}
	return groups, nil
}

// GetGroupsByPrefix gets the affinity groups in PD whose IDs start with prefix.
// PD versions without prefix filtering return all groups, so callers must
// still filter the result.
func GetGroupsByPrefix(ctx context.Context, prefix string) (map[string]*pdhttp.AffinityGroupState, error) {
	if manager == nil {
		return make(map[string]*pdhttp.AffinityGroupState), nil
	}
	return manager.GetAffinityGroupsByPrefix(ctx, prefix)
}

// isUnsupportedError reports whether err carries a PD HTTP response status
// showing that PD does not support the affinity group HTTP API (404/405/501 on
// an older PD). Errors without a response status, such as network, timeout, or
// proxy CONNECT failures, return false because PD may not have received the
// request. Transient 5xx errors also return false.
func isUnsupportedError(err error) bool {
	if isPDGroupNotFound(err) {
		return false
	}
	code, ok := extractPDHTTPStatusCode(err)
	return ok && (code == http.StatusNotFound ||
		code == http.StatusMethodNotAllowed ||
		code == http.StatusNotImplemented)
}

// GetGroupStates gets the requested affinity group states from PD for SHOW AFFINITY.
func GetGroupStates(ctx context.Context, ids []string) (map[string]*pdhttp.AffinityGroupState, error) {
	if pdClient == nil || len(ids) == 0 {
		return make(map[string]*pdhttp.AffinityGroupState), nil
	}
	return NewPDManager(pdClient).GetAffinityGroups(ctx, ids)
}

// SetPDClientForTest sets the PD client for testing.
// Please do not use it in the production environment.
func SetPDClientForTest(cli pdhttp.Client) func() {
	originalCli := pdClient
	pdClient = cli
	return func() {
		pdClient = originalCli
	}
}

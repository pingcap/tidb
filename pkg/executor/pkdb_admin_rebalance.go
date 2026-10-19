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

package executor

import (
	"context"
	"strconv"
	"strings"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/domain/affinity"
	"github.com/pingcap/tidb/pkg/parser/ast"
	pdhttp "github.com/tikv/pd/client/http"
)

const adminRebalanceAliasNamespace = "__admin_rebalance_v1__"

func adminRebalanceJobAlias(targetHash, phase string) string {
	return adminRebalanceAliasNamespace + "." + targetHash + "-" + phase + "."
}

func (e *SimpleExec) executeAdminRebalanceTarget(
	ctx context.Context, stmt *ast.AdminStmt,
) error {
	request, err := rebalanceRequestFromAST(stmt)
	if err != nil {
		return err
	}
	target, err := resolveRebalanceTarget(
		ctx, e.Ctx().GetStore().GetCodec(), e.is,
		e.Ctx().GetSessionVars().CurrentDBCI, request,
	)
	if err != nil {
		return errors.Annotate(err, "resolve admin rebalance target")
	}
	opts, explicit := affinityOptions(stmt.AffinityRebalance)
	if len(target.affinityGroupIDs) == 0 && explicit {
		return errors.New(
			"ISOLATION_LEVEL and WEIGHT require an affinity target",
		)
	}
	if len(target.affinityGroupIDs) > 0 {
		results, err := affinity.RebalanceSelected(
			ctx, target.affinityGroupIDs, opts,
		)
		e.appendAffinityResultNotes(results)
		if err != nil {
			return errors.Annotate(err, "admin rebalance affinity phase")
		}
	}
	if len(target.nonAffinityRanges) == 0 {
		return nil
	}
	peerID, err := createDistributionJob(
		ctx, adminRebalanceJobAlias(target.hash, "peer"), "peer-scatter", "tikv", "",
		target.nonAffinityRanges,
	)
	if err != nil {
		return errors.Annotate(err, "admin rebalance peer phase")
	}
	e.appendDistributionJobNote("peer-scatter", peerID)
	leaderID, err := createDistributionJob(
		ctx, adminRebalanceJobAlias(target.hash, "leader"), "leader-scatter", "tikv", "",
		target.nonAffinityRanges,
	)
	if err != nil {
		return errors.Annotate(err, "admin rebalance leader phase")
	}
	e.appendDistributionJobNote("leader-scatter", leaderID)
	return nil
}

func rebalanceRequestFromAST(
	stmt *ast.AdminStmt,
) (rebalanceTargetRequest, error) {
	request := rebalanceTargetRequest{}
	switch stmt.Tp {
	case ast.AdminRebalanceDatabase:
		request.database = stmt.RebalanceDatabase
	case ast.AdminRebalanceTables:
		request.tables = make([]rebalanceTableName, 0, len(stmt.Tables))
		for _, table := range stmt.Tables {
			request.tables = append(request.tables, rebalanceTableName{
				schema: table.Schema, name: table.Name,
			})
		}
	default:
		return request, errors.New("not an ADMIN REBALANCE target statement")
	}
	return request, nil
}

func affinityOptions(
	spec *ast.AffinityRebalanceSpec,
) (pdhttp.RebalanceOptions, bool) {
	if spec == nil {
		return pdhttp.RebalanceOptions{}, false
	}
	opts := pdhttp.RebalanceOptions{
		IsolationLevel: spec.IsolationLevel,
		Weight:         pdhttp.AffinityRebalanceWeight(spec.Weight),
	}
	return opts, spec.IsolationLevel != "" || spec.Weight != ""
}

func (e *SimpleExec) appendAffinityResultNotes(
	results []pdhttp.AffinityRebalanceResult,
) {
	sc := e.Ctx().GetSessionVars().StmtCtx
	for _, result := range results {
		voters := make([]string, len(result.VoterStoreIDs))
		for i, id := range result.VoterStoreIDs {
			voters[i] = strconv.FormatUint(id, 10)
		}
		sc.AppendNote(errors.NewNoStackErrorf(
			"rebalanced affinity group=%s leader=%d voters=[%s]",
			result.GroupID, result.LeaderStoreID, strings.Join(voters, ","),
		))
	}
}

func (e *SimpleExec) appendDistributionJobNote(rule string, jobID uint64) {
	e.Ctx().GetSessionVars().StmtCtx.AppendNote(errors.NewNoStackErrorf(
		"created distribution job rule=%s job_id=%d", rule, jobID,
	))
}

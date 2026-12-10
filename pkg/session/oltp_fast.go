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

package session

import (
	"context"
	"strings"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/config/diagnosticmode"
	"github.com/pingcap/tidb/pkg/executor"
	"github.com/pingcap/tidb/pkg/param"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	plannercore "github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/sessionctx/stmtctx"
	"github.com/pingcap/tidb/pkg/sessiontxn"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	"github.com/pingcap/tidb/pkg/util/traceevent"
)

// FastOLTPSession exposes zero-AST compiled execution and transaction-control entrypoints.
type FastOLTPSession interface {
	TryExecutePreparedBinaryFast(
		ctx context.Context,
		stmtID uint32,
		args []param.BinaryParam,
	) (rs sqlexec.RecordSet, ps *plannercore.PlanCacheStmt, handled bool, err error)

	TryExecuteSimpleTxnControlFast(ctx context.Context, sql string) (handled bool, err error)
}

// TryExecutePreparedBinaryFast executes a compiled OLTP prepared statement directly from binary wire params.
// If handled is false, no statement state has been committed and the caller falls back to ExecuteStmt.
func (s *session) TryExecutePreparedBinaryFast(
	ctx context.Context,
	stmtID uint32,
	args []param.BinaryParam,
) (sqlexec.RecordSet, *plannercore.PlanCacheStmt, bool, error) {
	if diagnosticmode.Enabled() || s.hasFileTransInConn() {
		return nil, nil, false, nil
	}
	prepStmt, err := s.sessionVars.GetPreparedStmtByID(stmtID)
	if err != nil {
		return nil, nil, false, nil
	}
	ps, ok := prepStmt.(*plannercore.PlanCacheStmt)
	if !ok || ps == nil {
		return nil, nil, false, nil
	}
	if _, ok := ps.CompiledOLTP.(*executor.CompiledOLTPStmt); !ok {
		return nil, ps, false, nil
	}
	if s.txn.Valid() && s.txn.IsPipelined() {
		return nil, ps, false, nil
	}
	if err := s.loadCommonGlobalVariablesIfNeeded(); err != nil {
		return nil, ps, false, nil
	}
	s.currentCtx = ctx
	s.currentPlan = nil

	var digestStr string
	if c, isC := ps.CompiledOLTP.(*executor.CompiledOLTPStmt); isC && c != nil {
		digestStr = c.SQLDigestStr()
	} else if ps.SQLDigest != nil {
		digestStr = ps.SQLDigest.String()
	}
	s.txn.onStmtStart(digestStr)
	rs, handled, execErr := executor.ExecuteCompiledOLTP(ctx, s, ps, args)
	s.txn.onStmtEnd()
	if !handled {
		return nil, ps, false, nil
	}
	return rs, ps, true, execErr
}

// TryExecuteSimpleTxnControlFast executes exact "BEGIN", "START TRANSACTION", and "COMMIT" text commands
// without invoking the Yacc parser, planner, or volcano executor builder, while preserving full observability.
func (s *session) TryExecuteSimpleTxnControlFast(ctx context.Context, sql string) (bool, error) {
	if diagnosticmode.Enabled() ||
		s.sessionVars.InRestrictedSQL ||
		s.hasFileTransInConn() ||
		s.sessionVars.TxnCtx.CouldRetry ||
		s.sessionVars.BatchCommit ||
		s.sessionVars.DMLMaxExecutionTime > 0 ||
		s.sessionVars.TxnReadTS.PeakTxnReadTS() > 0 ||
		len(s.sessionVars.StmtCtx.SetVarHintRestore) > 0 ||
		traceevent.IsEnabled(traceevent.StmtLifecycle) ||
		traceevent.GetFlightRecorder() != nil {
		return false, nil
	}

	meta := matchExactTxnControlSQL(sql)
	if meta == nil {
		return false, nil
	}
	if err := s.loadCommonGlobalVariablesIfNeeded(); err != nil {
		return false, nil
	}
	if err := s.PrepareTxnCtx(ctx, meta.StmtNode); err != nil {
		return true, err
	}

	sessVars := s.sessionVars
	now := time.Now()
	sessVars.StartTime = now
	sessVars.DurationParse = 0
	sessVars.DurationCompile = 0
	sc := sessVars.InitStatementContext()
	sc.SetTimeZone(sessVars.Location())
	sc.TaskID = stmtctx.AllocateTaskID()
	sc.IsReadOnly = false
	sc.StmtType = meta.StmtType
	sc.OriginalSQL = sql
	sc.ResourceGroupName = sessVars.ResourceGroupName
	var simplePlanVal plannercore.Simple
	simplePlan := simplePlanVal.InitSimple(s.GetPlanCtx(), meta.StmtNode)
	sc.InitSQLDigestWithStr(meta.NormalizedSQL, meta.Digest, meta.DigestStr)
	sc.SetPlan(simplePlan)
	sessVars.SQLKiller.Reset()
	sessVars.SQLKiller.ConnID.Store(sessVars.ConnectionID)

	s.currentCtx = ctx
	s.currentPlan = simplePlan
	s.SetProcessInfo(sql, now, mysql.ComQuery, 0)
	s.txn.onStmtStart(meta.DigestStr)
	defer s.txn.onStmtEnd()

	ctx = executor.ObserveFastTxnControlBegin(ctx, s, meta)
	txnMgr := sessiontxn.GetTxnManager(s)
	if err := txnMgr.OnStmtStart(ctx, meta.StmtNode); err != nil {
		executor.FinishFastTxnControlObservability(ctx, s, meta, simplePlan, sessVars.TxnCtx.StartTS, err)
		return true, err
	}

	origStartTS := sessVars.TxnCtx.StartTS
	var runErr error
	if !meta.IsCommit {
		runErr = txnMgr.EnterNewTxn(ctx, &sessiontxn.EnterNewTxnRequest{
			Type:    sessiontxn.EnterNewTxnWithBeginStmt,
			TxnMode: "",
		})
		txnMgr.OnStmtEnd()
		if runErr == nil {
			s.StmtCommit(ctx)
			origStartTS = sessVars.TxnCtx.StartTS
		} else {
			s.StmtRollback(ctx, false)
		}
		sessVars.TxnCtx.StatementCount++
	} else {
		sessVars.SetInTxn(false)
		txnMgr.OnStmtEnd()
		s.StmtCommit(ctx)
		sessVars.TxnCtx.StatementCount++
		if err := s.CommitTxn(ctx); err != nil {
			runErr = errors.Annotatef(err, "previous statement: %s", sessVars.PrevStmt)
		} else if s.txn.pending() {
			s.txn.changeToInvalid()
		}
	}

	runErr = executor.NormalizeStmtCancellationError(sessVars, runErr)
	executor.FinishFastTxnControlObservability(ctx, s, meta, simplePlan, origStartTS, runErr)
	return true, runErr
}

func matchExactTxnControlSQL(sql string) *executor.FastTxnControlMeta {
	trimmed := strings.TrimSpace(sql)
	switch len(trimmed) {
	case 5:
		if strings.EqualFold(trimmed, "BEGIN") {
			return executor.FastMetaBegin
		}
	case 6:
		if strings.EqualFold(trimmed, "COMMIT") {
			return executor.FastMetaCommit
		}
	case 17:
		if strings.EqualFold(trimmed, "START TRANSACTION") {
			return executor.FastMetaStartTransaction
		}
	}
	return nil
}

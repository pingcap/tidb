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

package storage

import (
	"context"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/dxf/framework/proto"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
)

// ErrIngestUnconfirmed means that a submitted SST may still be applied by CSE.
var ErrIngestUnconfirmed = errors.New("storage has not confirmed the ingest outcome")

// IsImportWriter uses the row's own step. A balancer's task snapshot can
// predate publication of the write subtasks.
func IsImportWriter(st *proto.SubtaskBase) bool {
	return kerneltype.IsNextGen() && st.Type == proto.ImportInto && st.Step == proto.ImportStepWriteAndIngest
}

type writerSessions interface {
	WithNewSession(func(sessionctx.Context) error) error
}

// Only retry operations qualified by the original attempt. Cancellation of the
// step must still allow a committed claim to be reconciled or released.
func retryWriterSession(ctx context.Context, mgr writerSessions, fn func(context.Context, sessionctx.Context) error) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	return util.RunWithRetryContext(ctx, 25, 100, func() (bool, error) {
		err := mgr.WithNewSession(func(se sessionctx.Context) error { return fn(ctx, se) })
		return true, err
	})
}

// ClaimImportWriter reserves the otherwise unused WriteAndIngest checkpoint
// for one attempt, independently of the mutable assignment (exec_id). Only
// the winner may enter RunSubtask, including after an executor restart.
func ClaimImportWriter(ctx context.Context, mgr writerSessions, st *proto.SubtaskBase) (string, error) {
	token := st.ExecID + "/" + uuid.NewString()
	err := mgr.WithNewSession(func(se sessionctx.Context) error {
		_, err := sqlexec.ExecSQL(ctx, se.GetSQLExecutor(), `update mysql.tidb_background_subtask
			set state = %?, checkpoint = %?, start_time = unix_timestamp(), state_update_time = unix_timestamp()
			where id = %? and exec_id = %? and state = %? and checkpoint = '{}'
			and exists (select 1 from mysql.tidb_global_task where id = %? and state = %? and step = %?)`,
			proto.SubtaskStateRunning, token, st.ID, st.ExecID, proto.SubtaskStatePending,
			st.TaskID, proto.TaskStateRunning, proto.ImportStepWriteAndIngest)
		if err == nil && se.GetSessionVars().StmtCtx.AffectedRows() == 0 {
			return ErrSubtaskNotFound
		}
		return err
	})
	if err == nil || err == ErrSubtaskNotFound {
		return token, err
	}

	// The claim may have committed before we lost its response. Only resume
	// our own running attempt, and only while it is still assigned to us.
	var claimed bool
	lookupErr := retryWriterSession(ctx, mgr, func(ctx context.Context, se sessionctx.Context) error {
		rows, err := sqlexec.ExecSQL(ctx, se.GetSQLExecutor(), `select 1 from mysql.tidb_background_subtask
			where id = %? and exec_id = %? and state = %? and checkpoint = %?
			and exists (select 1 from mysql.tidb_global_task where id = %? and state = %? and step = %?)`,
			st.ID, st.ExecID, proto.SubtaskStateRunning, token, st.TaskID, proto.TaskStateRunning, proto.ImportStepWriteAndIngest)
		claimed = len(rows) != 0
		return err
	})
	if lookupErr == nil && claimed && ctx.Err() == nil {
		return token, nil
	}
	// RunSubtask has never started. Undo just this reservation even if
	// reversion or reassignment won the race with the lookup.
	if releaseErr := ReleaseImportWriter(ctx, mgr, st.ID, token, false); releaseErr != nil {
		return token, releaseErr
	}
	return token, err
}

// TouchImportWriter keeps a slow but live writer distinguishable from a lost
// attempt. Expiry can only request intervention, never authorize restoration.
func TouchImportWriter(ctx context.Context, mgr writerSessions, id int64, token string) error {
	return mgr.WithNewSession(func(se sessionctx.Context) error {
		_, err := sqlexec.ExecSQL(ctx, se.GetSQLExecutor(), `update mysql.tidb_background_subtask
			set state_update_time = unix_timestamp() where id = %? and checkpoint = %?`, id, token)
		return err
	})
}

// ReleaseImportWriter runs after RunSubtask returns. A retryable or interrupted
// attempt leaves a pending row. Terminal results keep their state. If the
// storage response was lost, retain the identity for explicit reconciliation.
func ReleaseImportWriter(ctx context.Context, mgr writerSessions, id int64, token string, unconfirmed bool) error {
	return retryWriterSession(ctx, mgr, func(ctx context.Context, se sessionctx.Context) error {
		if unconfirmed {
			_, err := sqlexec.ExecSQL(ctx, se.GetSQLExecutor(), `update mysql.tidb_background_subtask
			    set checkpoint = %?, state_update_time = 0 where id = %? and checkpoint = %?`,
				"unconfirmed:"+token, id, token)
			return err
		}
		_, err := sqlexec.ExecSQL(ctx, se.GetSQLExecutor(), `update mysql.tidb_background_subtask
			set checkpoint = '{}', state = if(state = %?, %?, state), state_update_time = unix_timestamp()
			where id = %? and checkpoint = %?`, proto.SubtaskStateRunning, proto.SubtaskStatePending, id, token)
		return err
	})
}

// Allow the in-flight request's one-minute drain and a final metadata write.
// Expiration requires reconciliation even if the node address is back online.
const writerHeartbeatTimeout = 90 * time.Second

// CheckImportWriters cancels unstarted work on SYSTEM during reversion, even
// for a departed executor. A concurrent claim competes on the same pending
// row. Always read the surviving attempts after the conditional update.
func CheckImportWriters(ctx context.Context, mgr writerSessions, task *proto.Task) (busy bool, unresolved error, err error) {
	ctx = kv.WithInternalSourceType(ctx, kv.InternalDistTask)
	err = mgr.WithNewSession(func(se sessionctx.Context) error {
		exec := se.GetSQLExecutor()
		key := TaskIDToKey(task.ID)
		if task.State == proto.TaskStateReverting {
			_, err := sqlexec.ExecSQL(ctx, exec, `update mysql.tidb_background_subtask
			    set state = %?, state_update_time = unix_timestamp(), end_time = current_timestamp()
			    where task_key = %? and state in (%?, %?)`,
				proto.SubtaskStateCanceled, key, proto.SubtaskStatePending, proto.SubtaskStatePaused)
			if err != nil {
				return err
			}
		}
		rows, err := sqlexec.ExecSQL(ctx, exec, `select id, exec_id, checkpoint,
			ifnull(state_update_time, 0) < unix_timestamp() - %?
			from mysql.tidb_background_subtask where task_key = %? and type = %? and step = %?
			and (state = %? or checkpoint != '{}')`, int64(writerHeartbeatTimeout/time.Second), key,
			proto.Type2Int(proto.ImportInto), proto.ImportStepWriteAndIngest, proto.SubtaskStateRunning)
		if err != nil {
			return err
		}
		busy = len(rows) > 0
		for _, row := range rows {
			token := row.GetString(2)
			if token == "{}" || strings.HasPrefix(token, "unconfirmed:") || row.GetInt64(3) != 0 {
				unresolved = errors.Errorf("unconfirmed import writer for subtask %d, executor %s, attempt %s", row.GetInt64(0), row.GetString(1), token)
				break
			}
		}
		return nil
	})
	return
}

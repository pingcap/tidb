// Copyright 2022 PingCAP, Inc.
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

package server

import (
	"fmt"

	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/extension"
	"github.com/pingcap/tidb/pkg/param"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/planner/core/resolve"
	"github.com/pingcap/tidb/pkg/sessionctx/stmtctx"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/types"
	contextutil "github.com/pingcap/tidb/pkg/util/context"
)

func (cc *clientConn) initConnectionExtensions() error {
	extensions, err := extension.GetExtensions()
	if err != nil {
		return err
	}
	if sessExtensions := extensions.NewSessionExtensions(); sessExtensions != nil {
		cc.extensions = sessExtensions
		cc.onExtensionConnEvent(extension.ConnConnected, nil)
		if !cc.AllowIPConnection() {
			return fmt.Errorf("host %s is not allowed to connect by whitelist plugin", cc.peerHost)
		}
	}
	return nil
}

func (cc *clientConn) onExtensionConnEvent(tp extension.ConnEventTp, err error) {
	if cc.extensions == nil {
		return
	}

	var connInfo *variable.ConnectionInfo
	var activeRoles []*auth.RoleIdentity
	var sessionAlias string
	if ctx := cc.getCtx(); ctx != nil {
		sessVars := ctx.GetSessionVars()
		connInfo = sessVars.ConnectionInfo
		sessionAlias = sessVars.SessionAlias
		activeRoles = sessVars.ActiveRoles
	}

	if connInfo == nil {
		connInfo = cc.connectInfo()
	}

	info := &extension.ConnEventInfo{
		ConnectionInfo: connInfo,
		SessionAlias:   sessionAlias,
		ActiveRoles:    activeRoles,
		Error:          err,
	}

	cc.extensions.OnConnectionEvent(tp, info)
	cc.SetAllowIPConnection(info.ConnectionInfo.IPInWhiteList)
}

func (cc *clientConn) onExtensionSecurity(info string) {
	if !cc.extensions.HasSecurityEventListeners() {
		return
	}

	tp := extension.SecurityEvent
	user, host := "", ""
	if ctx := cc.getCtx(); ctx != nil {
		if sessVars := ctx.GetSessionVars(); sessVars != nil {
			if u := sessVars.User; u != nil {
				user, host = u.Username, u.Hostname
			}
		}
	}
	eventInfo := &securityEventInfo{
		info: info,
		user: user,
		host: host,
	}
	cc.extensions.OnSecurityEvent(tp, eventInfo)
}

func (cc *clientConn) onExtensionStmtEnd(node any, stmtCtxValid bool, err error, args ...param.BinaryParam) {
	if !cc.extensions.HasStmtEventListeners() {
		return
	}

	ctx := cc.getCtx()
	if ctx == nil {
		return
	}

	tp := extension.StmtSuccess
	if err != nil {
		tp = extension.StmtError
	}

	sessVars := ctx.GetSessionVars()
	info := &stmtEventInfo{
		sessVars: sessVars,
		err:      err,
	}

	switch stmt := node.(type) {
	case *ast.ExecuteStmt:
		info.executeStmt = stmt
		info.stmtNode = stmt
	case PreparedStatement:
		info.executeStmtID = uint32(stmt.ID())
		prepared, _ := sessVars.GetPreparedStmtByID(info.executeStmtID)

		// TODO: the `BinaryParam` is parsed two times: one in the `Execute` method and one here. It would be better to
		// eliminate one of them by storing the parsed result.
		typectx := ctx.GetSessionVars().StmtCtx.TypeCtx()
		typectx = types.NewContext(typectx.Flags(), typectx.Location(), contextutil.IgnoreWarn)
		params, _ := expression.ExecBinaryParam(typectx, args)
		info.executeStmt = &ast.ExecuteStmt{
			PrepStmt:   prepared,
			BinaryArgs: params,
		}
		info.stmtNode = info.executeStmt
	case ast.StmtNode:
		info.stmtNode = stmt
	}

	if stmtCtxValid {
		info.sc = sessVars.StmtCtx
	} else {
		info.sc = stmtctx.NewStmtCtx()
	}
	cc.extensions.OnStmtEvent(tp, info)
}

// onSQLParseFailed will be called when sql parse failed
func (cc *clientConn) onExtensionSQLParseFailed(sql string, err error) {
	if !cc.extensions.HasStmtEventListeners() {
		return
	}

	cc.extensions.OnStmtEvent(extension.StmtError, &stmtEventInfo{
		sessVars:        cc.getCtx().GetSessionVars(),
		err:             err,
		failedParseText: sql,
	})
}

func (cc *clientConn) onExtensionBinaryExecuteEnd(prep PreparedStatement, args []param.BinaryParam, stmtCtxValid bool, err error) {
	cc.onExtensionStmtEnd(prep, stmtCtxValid, err, args...)
}

type stmtEventInfo struct {
	sessVars *variable.SessionVars
	sc       *stmtctx.StatementContext
	stmtNode ast.StmtNode
	// execute info
	executeStmtID         uint32
	executeStmt           *ast.ExecuteStmt
	executePreparedCached bool
	executePreparedCache  *core.PlanCacheStmt
	// error will only be valid when the stmt is failed
	err error
	// failedParseText will only present on parse failed
	failedParseText string
}

func (e *stmtEventInfo) ConnectionInfo() *variable.ConnectionInfo {
	return e.sessVars.ConnectionInfo
}

func (e *stmtEventInfo) SessionAlias() string {
	return e.sessVars.SessionAlias
}

func (e *stmtEventInfo) StmtNode() ast.StmtNode {
	return e.stmtNode
}

func (e *stmtEventInfo) ExecuteStmtNode() *ast.ExecuteStmt {
	return e.executeStmt
}

func (e *stmtEventInfo) ExecutePreparedStmt() ast.StmtNode {
	if cache := e.ensureExecutePreparedCache(); cache != nil {
		return cache.PreparedAst.Stmt
	}
	return nil
}

func (e *stmtEventInfo) PreparedParams() []types.Datum {
	return e.sessVars.PlanCacheParams.AllParamValues()
}

func (e *stmtEventInfo) OriginalText() string {
	if sql := e.ensureStmtContextOriginalSQL(); sql != "" {
		return sql
	}

	if e.executeStmtID != 0 {
		return binaryExecuteStmtText(e.executeStmtID)
	}

	return e.failedParseText
}

func (e *stmtEventInfo) RedactedText() (normalized string) {
	if sql := e.ensureStmtContextOriginalSQL(); sql != "" {
		normalized, _ = e.sc.SQLDigest()
		return
	}

	if e.executeStmtID != 0 {
		return binaryExecuteStmtText(e.executeStmtID)
	}

	return e.failedParseText
}

func (e *stmtEventInfo) User() *auth.UserIdentity {
	return e.sessVars.User
}

func (e *stmtEventInfo) ActiveRoles() []*auth.RoleIdentity {
	return e.sessVars.ActiveRoles
}

func (e *stmtEventInfo) CurrentDB() string {
	return e.sessVars.CurrentDB
}

func (e *stmtEventInfo) AffectedRows() uint64 {
	if e.sc == nil || e.err != nil {
		return 0
	}
	return e.sc.AffectedRows()
}

func (e *stmtEventInfo) RelatedTables() []stmtctx.TableEntry {
	if useDB, ok := e.stmtNode.(*ast.UseStmt); ok {
		return []stmtctx.TableEntry{{DB: useDB.DBName}}
	}
	if e.sc != nil && e.err == nil {
		return e.sc.Tables
	}
	// nodeW := resolve.NewNodeWWithCtx(e.stmtNode, b.resolveCtx)
	nodeW := resolve.NewNodeW(e.stmtNode)
	tableNames := core.ExtractTableList(nodeW, false)
	tableEntries := make([]stmtctx.TableEntry, 0, len(tableNames))
	for i, tableName := range tableNames {
		if tableName != nil {
			tableEntries = append(tableEntries, stmtctx.TableEntry{
				Table: tableName.Name.L,
				DB:    tableName.Schema.L,
			})
			if tableEntries[i].DB == "" {
				tableEntries[i].DB = e.sessVars.CurrentDB
			}
		}
	}
	return tableEntries
}

func (e *stmtEventInfo) GetError() error {
	return e.err
}

func (e *stmtEventInfo) ensureExecutePreparedCache() *core.PlanCacheStmt {
	if e.executeStmt == nil {
		return nil
	}

	if !e.executePreparedCached {
		e.executePreparedCache, _ = core.GetPreparedStmt(e.executeStmt, e.sessVars)
		e.executePreparedCached = true
	}

	return e.executePreparedCache
}

func (e *stmtEventInfo) ensureStmtContextOriginalSQL() string {
	if e.sc == nil {
		return ""
	}

	if sql := e.sc.OriginalSQL; sql != "" {
		return sql
	}

	if planCache := e.ensureExecutePreparedCache(); planCache != nil {
		e.sc.OriginalSQL = planCache.PreparedAst.Stmt.Text()
		e.sc.InitSQLDigest(planCache.NormalizedSQL, planCache.SQLDigest)
	}

	if e.sc.OriginalSQL == "" && e.executeStmtID == 0 && e.stmtNode != nil {
		e.sc.OriginalSQL = e.stmtNode.Text()
	}

	return e.sc.OriginalSQL
}

func binaryExecuteStmtText(id uint32) string {
	return fmt.Sprintf("BINARY EXECUTE (ID %d)", id)
}

func onExtensionSecurity(info string, extensions *extension.SessionExtensions) {
	if !extensions.HasSecurityEventListeners() {
		return
	}

	tp := extension.SecurityEvent
	eventInfo := &securityEventInfo{
		info: info,
	}
	extensions.OnSecurityEvent(tp, eventInfo)
}

type securityEventInfo struct {
	info string
	user string
	host string
}

func (e *securityEventInfo) SecurityInfo() string {
	return e.info
}

func (e *securityEventInfo) User() string {
	return e.user
}

func (e *securityEventInfo) Host() string {
	return e.host
}

func (e *securityEventInfo) OriginalText() string {
	return ""
}

func (e *securityEventInfo) RedactedText() string {
	return ""
}

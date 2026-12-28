// Copyright 2018 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

package ast

import "math"

// UnspecifiedSize is unspecified size.
const (
	UnspecifiedSize = math.MaxUint64
)

// IsReadOnly checks that the ast is readonly.  If checkGlobalVars is set to
// true, then updates to global variables are counted as writes. Otherwise, if
// this flag is false, they are ignored.
func IsReadOnly(node Node, checkGlobalVars bool) bool {
	switch st := node.(type) {
	case *SelectStmt:
		if st.LockInfo != nil {
			switch st.LockInfo.LockType {
			case SelectLockForUpdate, SelectLockForUpdateNoWait, SelectLockForUpdateWaitN,
				SelectLockForShare, SelectLockForShareNoWait:
				return false
			}
		}

		if !checkGlobalVars {
			return true
		}

		checker := readOnlyChecker{
			readOnly: true,
		}

		Walk(node, &checker)
		return checker.readOnly
	case *ExplainStmt:
		return !st.Analyze || IsReadOnly(st.Stmt, checkGlobalVars)
	case *DoStmt, *ShowStmt:
		return true
	case *RecommendIndexStmt:
		return st.Action == RecommendIndexActionRun || st.Action == RecommendIndexActionReturn
	case *SetOprStmt:
		if st.LockInfo != nil && st.LockInfo.LockType != SelectLockNone {
			return false
		}
		if st.SelectList != nil {
			if st.SelectList.LockInfo != nil && st.SelectList.LockInfo.LockType != SelectLockNone {
				return false
			}
			for _, sel := range st.SelectList.Selects {
				if !IsReadOnly(sel, checkGlobalVars) {
					return false
				}
			}
		}
		return true
	case *SetOprSelectList:
		if st.LockInfo != nil && st.LockInfo.LockType != SelectLockNone {
			return false
		}
		for _, sel := range st.Selects {
			if !IsReadOnly(sel, checkGlobalVars) {
				return false
			}
		}
		return true
	case *AdminStmt:
		switch node.(*AdminStmt).Tp {
		case AdminShowDDL, AdminShowDDLJobs, AdminShowSlow,
			AdminCaptureBindings, AdminShowNextRowID, AdminShowDDLJobQueries,
			AdminShowDDLJobQueriesWithRange:
			return true
		default:
			return false
		}
	case *TraceStmt:
		return IsReadOnly(st.Stmt, checkGlobalVars)
	default:
		return false
	}
}

// readOnlyChecker checks whether a query's ast is readonly, if it satisfied
// 1. selectstmt;
// 2. need not to set var;
// it is readonly statement.
type readOnlyChecker struct {
	readOnly bool
}

// Enter implements InPlaceVisitor interface.
func (checker *readOnlyChecker) Enter(in Node) (skipChildren bool) {
	if node, ok := in.(*VariableExpr); ok {
		// like func rewriteVariable(), this stands for SetVar.
		if node.IsSystem && node.Value != nil {
			checker.readOnly = false
			return true
		}
	}
	return false
}

// Leave implements InPlaceVisitor interface.
func (checker *readOnlyChecker) Leave(Node) (proceed bool) {
	return checker.readOnly
}

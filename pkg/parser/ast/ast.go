// Copyright 2015 PingCAP, Inc.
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

// Package ast is the abstract syntax tree parsed from a SQL statement by parser.
// It can be analysed and transformed by optimizer.
package ast

import (
	"io"

	"github.com/pingcap/tidb/pkg/parser/charset"
	"github.com/pingcap/tidb/pkg/parser/format"
	"github.com/pingcap/tidb/pkg/parser/types"
)

// Node is the basic element of the AST.
// Interfaces embed Node should have 'Node' name suffix.
type Node interface {
	// Restore writes the SQL text for this AST node into ctx.
	//
	// Use node.Restore(ctx) whenever starting from an AST node, such as
	// persisting generated column, CHECK, partition, view, materialized view,
	// or TTL expressions, normalizing SQL for binding or comparison, or
	// rewriting DDL in Dumpling, Lightning, or TiCDC.
	//
	// Restored string literals always use canonical backslash escaping when
	// quoted, so callers that re-parse or execute the output must not enable
	// NO_BACKSLASH_ESCAPES. To format raw strings or byte slices as a single
	// SQL token, use pkg/parser/format; to build internal SQL from a template
	// and typed arguments, use pkg/util/sqlescape.
	Restore(ctx *format.RestoreCtx) error
	// Accept accepts Visitor to visit itself.
	// The returned node should replace original node.
	// proceed returns false to stop visiting.
	//
	// Implementation of this method should first call visitor.Enter,
	// assign the returned node to its method receiver, if skipChildren returns true,
	// children should be skipped. Otherwise, call its children in particular order that
	// later elements depends on former elements. Finally, return visitor.Leave.
	Accept(v Visitor) (node Node, proceed bool)
	// AcceptInPlace accepts InPlaceVisitor to visit itself without replacing nodes.
	// proceed returns false to stop visiting.
	// It is separate from Accept to avoid the runtime replacement checks and child
	// writebacks that would otherwise make in-place traversal significantly slower.
	// Implementations must use the same traversal order and control flow as Accept,
	// but must not assign visitor callback results back to the AST. The generator
	// derives AcceptInPlace implementations from Accept to keep them in sync. Every
	// implementation must honor Enter's skipChildren result by skipping children
	// while still calling Leave for the current node.
	AcceptInPlace(v InPlaceVisitor) (proceed bool)
	// Text returns the utf8 encoding text of the element.
	Text() string
	// OriginalText returns the original text of the element.
	OriginalText() string
	// SetText sets original text to the Node.
	SetText(enc charset.Encoding, text string)
	// SetOriginTextPosition set the start offset of this node in the origin text.
	// Only be called when `parser.lexer.skipPositionRecording` equals to false.
	SetOriginTextPosition(offset int)
	// OriginTextPosition get the start offset of this node in the origin text.
	OriginTextPosition() int
}

// Flags indicates whether an expression contains certain types of expression.
const (
	FlagConstant       uint64 = 0
	FlagHasParamMarker uint64 = 1 << iota
	FlagHasFunc
	FlagHasReference
	FlagHasAggregateFunc
	FlagHasSubquery
	FlagHasVariable
	FlagHasDefault
	FlagPreEvaluated
	FlagHasWindowFunc
)

// ExprNode is a node that can be evaluated.
// Name of implementations should have 'Expr' suffix.
type ExprNode interface {
	// Node is embedded in ExprNode.
	Node
	// SetType sets evaluation type to the expression.
	SetType(tp *types.FieldType)
	// GetType gets the evaluation type of the expression.
	GetType() *types.FieldType
	// SetFlag sets flag to the expression.
	// Flag indicates whether the expression contains
	// parameter marker, reference, aggregate function...
	SetFlag(flag uint64)
	// GetFlag returns the flag of the expression.
	GetFlag() uint64

	// Format formats the AST into a writer.
	Format(w io.Writer)
}

// OptBinary is used for parser.
type OptBinary struct {
	IsBinary bool
	Charset  string
}

// OptVectorType represents the element type of the vector.
type VectorElementType struct {
	Tp byte // Only FLOAT and DOUBLE is accepted.
}

// FuncNode represents function call expression node.
type FuncNode interface {
	ExprNode
	functionExpression()
}

// StmtNode represents statement node.
// Name of implementations should have 'Stmt' suffix.
type StmtNode interface {
	Node
	statement()
	// SEMCommand generates a string that represents the command type of the statement.
	// It's only used for Security Enforcement Mode (SEM) for now. If it's going to be
	// re-used for other purposes, we may need to rename and give it a clearer definition.
	//
	// The function of this method is similar to `GetStmtLabel`, but it returns more detail.
	SEMCommand() string
}

// DDLNode represents DDL statement node.
type DDLNode interface {
	StmtNode
	ddlStatement()
}

// DMLNode represents DML statement node.
type DMLNode interface {
	StmtNode
	dmlStatement()
}

// ResultSetNode interface has a ResultFields property, represents a Node that returns result set.
// Implementations include SelectStmt, SubqueryExpr, TableSource, TableName, Join and SetOprStmt.
type ResultSetNode interface {
	Node

	resultSet()
}

// SensitiveStmtNode overloads StmtNode and provides a SecureText method.
type SensitiveStmtNode interface {
	StmtNode
	// SecureText is different from Text that it hide password information.
	SecureText() string
}

// Visitor visits a Node.
type Visitor interface {
	// Enter is called before children nodes are visited.
	// The returned node must be the same type as the input node n.
	// skipChildren returns true means children nodes should be skipped,
	// this is useful when work is done in Enter and there is no need to visit children.
	Enter(n Node) (node Node, skipChildren bool)
	// Leave is called after children nodes have been visited.
	// The returned node's type can be different from the input node if it is a ExprNode,
	// Non-expression node must be the same type as the input node n.
	// proceed returns false to stop visiting.
	Leave(n Node) (node Node, proceed bool)
}

// InPlaceVisitor visits a Node without replacing nodes.
// Enter and Leave have the same traversal control flow as Visitor. Callbacks
// may intentionally mutate fields on the visited nodes; those mutations and
// synchronization with concurrent access are the caller's responsibility.
type InPlaceVisitor interface {
	// Enter is called before children nodes are visited.
	// When skipChildren is true, AcceptInPlace must skip all children and call Leave
	// for the current node.
	Enter(n Node) (skipChildren bool)
	// Leave is called after children nodes have been visited.
	// proceed returns false to stop visiting.
	Leave(n Node) (proceed bool)
}

// Walk visits node using Node.AcceptInPlace's traversal order and control flow.
// Callback mutations and synchronization with concurrent access are the
// caller's responsibility.
func Walk(node Node, visitor InPlaceVisitor) bool {
	return node.AcceptInPlace(visitor)
}

// GetStmtLabel generates a label for a statement.
func GetStmtLabel(stmtNode StmtNode) string {
	switch x := stmtNode.(type) {
	case *AlterTableStmt:
		return "AlterTable"
	case *AnalyzeTableStmt:
		return "AnalyzeTable"
	case *BeginStmt:
		return "Begin"
	case *CommitStmt:
		return "Commit"
	case *CompactTableStmt:
		return "CompactTable"
	case *CreateDatabaseStmt:
		return "CreateDatabase"
	case *CreateIndexStmt:
		return "CreateIndex"
	case *CreateTableStmt:
		return "CreateTable"
	case *CreateViewStmt:
		return "CreateView"
	case *CreateMaterializedViewStmt:
		return "CreateMaterializedView"
	case *CreateMaterializedViewLogStmt:
		return "CreateMaterializedViewLog"
	case *AlterMaterializedViewStmt:
		return "AlterMaterializedView"
	case *AlterMaterializedViewLogStmt:
		return "AlterMaterializedViewLog"
	case *CreateUserStmt:
		return "CreateUser"
	case *DeleteStmt:
		return "Delete"
	case *DropDatabaseStmt:
		return "DropDatabase"
	case *DropIndexStmt:
		return "DropIndex"
	case *DropTableStmt:
		if x.IsView {
			return "DropView"
		}
		return "DropTable"
	case *DropMaterializedViewStmt:
		return "DropMaterializedView"
	case *DropMaterializedViewLogStmt:
		return "DropMaterializedViewLog"
	case *PurgeMaterializedViewLogStmt:
		return "PurgeMaterializedViewLog"
	case *CompareMaterializedViewStmt:
		return "CompareMaterializedView"
	case *RefreshMaterializedViewStmt:
		return "RefreshMaterializedView"
	case *CancelMaterializedViewJobStmt:
		return "CancelMaterializedViewJob"
	case *ExplainStmt:
		if _, ok := x.Stmt.(*ShowStmt); ok {
			return "DescTable"
		}
		if x.Analyze {
			return "ExplainAnalyzeSQL"
		}
		return "ExplainSQL"
	case *InsertStmt:
		if x.IsReplace {
			return "Replace"
		}
		return "Insert"
	case *ImportIntoStmt:
		return "ImportInto"
	case *LoadDataStmt:
		return "LoadData"
	case *RollbackStmt:
		return "Rollback"
	case *SelectStmt:
		return "Select"
	case *SetStmt, *SetPwdStmt:
		return "Set"
	case *ShowStmt:
		return "Show"
	case *TruncateTableStmt:
		return "TruncateTable"
	case *UpdateStmt:
		return "Update"
	case *GrantStmt:
		return "Grant"
	case *RevokeStmt:
		return "Revoke"
	case *DeallocateStmt:
		return "Deallocate"
	case *ExecuteStmt:
		return "Execute"
	case *PrepareStmt:
		return "Prepare"
	case *UseStmt:
		return "Use"
	case *CreateBindingStmt:
		return "CreateBinding"
	case *DropBindingStmt:
		return "DropBinding"
	case *TraceStmt:
		return "Trace"
	case *ShutdownStmt:
		return "Shutdown"
	case *SavepointStmt:
		return "Savepoint"
	case *OptimizeTableStmt:
		return "Optimize"
	case *RecommendIndexStmt:
		return RecommendIndexStmtLabel
	}
	return "other"
}

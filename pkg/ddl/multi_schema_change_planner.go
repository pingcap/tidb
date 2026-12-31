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

package ddl

import (
	"container/heap"
	"context"
	"slices"

	"github.com/pingcap/tidb/pkg/ddl/serverstate"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/util/dbterror"
)

type mscObjKind uint8

const (
	mscObjColumn mscObjKind = iota + 1
	mscObjIndex
)

// Renames change name slots, never identity. Negative IDs are local to the
// projection and must not be assigned to owner job arguments.
type mscObjKey struct {
	kind mscObjKind
	id   int64
}

type mscNameSlot struct {
	kind mscObjKind
	name string
}

type mscObjEntry struct {
	origName, finalName      ast.CIStr
	dropped, renamed         bool
	visibilitySet, invisible bool
}

type mscNode struct {
	id                       int
	spec                     *ast.AlterTableSpec
	reads, writes            []mscObjKey
	nameClaims, nameReleases []mscNameSlot
	staleColumnRefs          []ast.CIStr
}

type mscEdgeKind uint8

const (
	// ADD COLUMN c INT precedes ADD INDEX ic(c) so the index can backfill from c.
	mscEdgeCreateBeforeUse mscEdgeKind = iota + 1
	// For RENAME COLUMN b TO x, ADD INDEX ix(x), the owner backfills ix using b before publishing x.
	mscEdgeUseBeforeRename
	// DROP INDEX ix must release the name before ADD INDEX ix(a) claims it.
	mscEdgeReleaseBeforeClaim
	// mscEdgeOrder orders execution and collection without additional capability checks.
	mscEdgeOrder
)

// An mscEdge orders sub-jobs from -> to. The owner advances them to their last
// revertible states in order, then publishes changes in the same order in one
// transaction. ADD COLUMN c need only reach WriteReorganization before ADD INDEX
// ic(c) backfills. For RENAME COLUMN b TO x, ADD INDEX ix(x), the index runs
// first so it can use b until the rename takes effect.
type mscEdge struct {
	from, to int
	kind     mscEdgeKind
}

type multiSchemaPlanner struct {
	origTable, projectedTable *model.TableInfo
	objects                   map[mscObjKey]*mscObjEntry
	origNames, finalNames     map[mscNameSlot]mscObjKey
	nodes                     []*mscNode
	edges                     []mscEdge
	nextNewID                 int64
}

func newMultiSchemaPlanner(t *model.TableInfo) *multiSchemaPlanner {
	p := &multiSchemaPlanner{
		origTable:      t,
		projectedTable: t.Clone(),
		objects:        make(map[mscObjKey]*mscObjEntry),
		origNames:      make(map[mscNameSlot]mscObjKey),
		finalNames:     make(map[mscNameSlot]mscObjKey),
	}
	seed := func(kind mscObjKind, id int64, name ast.CIStr) {
		key := mscObjKey{kind, id}
		slot := mscNameSlot{kind, name.L}
		p.origNames[slot] = key
		p.finalNames[slot] = key
		p.objects[key] = &mscObjEntry{origName: name, finalName: name}
	}
	for _, col := range t.Columns {
		seed(mscObjColumn, col.ID, col.Name)
	}
	for _, idx := range t.Indices {
		seed(mscObjIndex, idx.ID, idx.Name)
	}
	return p
}

func (p *multiSchemaPlanner) add(n *mscNode, kind mscObjKind, name ast.CIStr) mscObjKey {
	p.nextNewID--
	key := mscObjKey{kind, p.nextNewID}
	p.objects[key] = &mscObjEntry{finalName: name}
	n.writes = append(n.writes, key)
	if name.L != "" {
		slot := mscNameSlot{kind, name.L}
		n.nameClaims = append(n.nameClaims, slot)
		p.finalNames[slot] = key
	}
	return key
}

func (p *multiSchemaPlanner) mutate(n *mscNode, kind mscObjKind, from, to ast.CIStr) {
	slot := mscNameSlot{kind, from.L}
	key, ok := p.origNames[slot]
	if !ok {
		return
	} // The builder handles IF EXISTS and missing targets.
	n.writes = append(n.writes, key)
	entry := p.objects[key]
	if from.L == to.L {
		return
	}
	n.nameReleases = append(n.nameReleases, slot)
	delete(p.finalNames, slot)
	entry.finalName = to
	if to.L == "" {
		entry.dropped = true
		return
	}
	entry.renamed = true
	target := mscNameSlot{kind, to.L}
	n.nameClaims = append(n.nameClaims, target)
	p.finalNames[target] = key
}

func (p *multiSchemaPlanner) prepare(specs []*ast.AlterTableSpec) error {
	if err := p.bindSpecs(specs); err != nil {
		return err
	}
	if err := p.buildGraph(); err != nil {
		return err
	}
	return p.checkCapabilities()
}

func (p *multiSchemaPlanner) bindSpecs(specs []*ast.AlterTableSpec) error {
	if err := p.bindMutations(specs); err != nil {
		return err
	}
	if err := p.bindAddColumns(); err != nil {
		return err
	}
	p.bindReferences()
	return nil
}

func (p *multiSchemaPlanner) bindMutations(specs []*ast.AlterTableSpec) error {
	for i, s := range specs {
		n := &mscNode{id: i, spec: s}
		p.nodes = append(p.nodes, n)
		switch s.Tp {
		case ast.AlterTableDropColumn:
			if col := model.FindColumnInfo(p.origTable.Columns, s.OldColumnName.Name.L); col != nil && !col.Hidden {
				p.mutate(n, mscObjColumn, s.OldColumnName.Name, ast.CIStr{})
			}
		case ast.AlterTableRenameColumn:
			// renameColumn skips same-name and case-only renames.
			if s.OldColumnName.Name.L != s.NewColumnName.Name.L {
				p.mutate(n, mscObjColumn, s.OldColumnName.Name, s.NewColumnName.Name)
			}
		case ast.AlterTableChangeColumn:
			p.mutate(n, mscObjColumn, s.OldColumnName.Name, s.NewColumns[0].Name.Name)
		case ast.AlterTableModifyColumn, ast.AlterTableAlterColumn:
			name := s.NewColumns[0].Name.Name
			p.mutate(n, mscObjColumn, name, name)
		case ast.AlterTableDropIndex:
			p.mutate(n, mscObjIndex, ast.NewCIStr(s.Name), ast.CIStr{})
		case ast.AlterTableDropPrimaryKey:
			p.mutate(n, mscObjIndex, ast.NewCIStr(mysql.PrimaryKeyName), ast.CIStr{})
		case ast.AlterTableRenameIndex:
			// ValidateRenameIndex skips exact matches but keeps case-only renames.
			if s.FromKey.O != s.ToKey.O {
				p.mutate(n, mscObjIndex, s.FromKey, s.ToKey)
			}
		case ast.AlterTableIndexInvisible:
			if key, ok := p.origNames[mscNameSlot{mscObjIndex, s.IndexName.L}]; ok {
				n.writes = append(n.writes, key)
				entry := p.objects[key]
				entry.visibilitySet = true
				entry.invisible = s.Visibility == ast.IndexVisibilityInvisible
			}
		}
	}
	t := p.projectedTable
	// DropIndexColumnFlag uses the original offsets and nonempty index columns.
	for _, idx := range t.Indices {
		if idx.Primary && !t.HasClusteredIndex() && p.objects[mscObjKey{mscObjIndex, idx.ID}].dropped {
			DropIndexColumnFlag(t, idx)
		}
	}
	t.Columns = slices.DeleteFunc(t.Columns, func(c *model.ColumnInfo) bool {
		entry := p.objects[mscObjKey{mscObjColumn, c.ID}]
		c.Name = entry.finalName
		return entry.dropped
	})
	var err error
	t.Indices = slices.DeleteFunc(t.Indices, func(idx *model.IndexInfo) bool {
		entry := p.objects[mscObjKey{mscObjIndex, idx.ID}]
		if entry.dropped {
			return true
		}
		if entry.visibilitySet {
			idx.Invisible = entry.invisible
		}
		idx.Columns = slices.DeleteFunc(idx.Columns, func(col *model.IndexColumn) bool {
			return model.FindColumnInfo(t.Columns, p.projectedColumnName(col.Name).L) == nil
		})
		if len(idx.Columns) == 0 {
			if err == nil && slices.ContainsFunc(p.nodes, func(n *mscNode) bool {
				return (n.spec.Tp == ast.AlterTableRenameIndex && n.spec.FromKey.L == idx.Name.L) ||
					(n.spec.Tp == ast.AlterTableIndexInvisible && n.spec.IndexName.L == idx.Name.L)
			}) {
				err = infoschema.ErrKeyNotExists.GenWithStackByArgs(idx.Name.O, t.Name.O)
			}
			return true
		}
		idx.Name = entry.finalName
		return false
	})
	if err != nil {
		return err
	}
	for _, fk := range t.ForeignKeys {
		p.projectForeignKeyColumns(fk.Cols)
	}
	return nil
}

func (p *multiSchemaPlanner) projectIndexColumns(idx *model.IndexInfo) {
	for _, part := range idx.Columns {
		part.Name = p.projectedColumnName(part.Name)
		if c := model.FindColumnInfo(p.projectedTable.Columns, part.Name.L); c != nil {
			part.Offset = c.Offset
		}
	}
}

func (p *multiSchemaPlanner) projectForeignKeyColumns(cols []ast.CIStr) {
	for i, name := range cols {
		cols[i] = p.projectedColumnName(name)
	}
}

func (p *multiSchemaPlanner) projectedColumnName(name ast.CIStr) ast.CIStr {
	if key, ok := p.origNames[mscNameSlot{mscObjColumn, name.L}]; ok && p.objects[key].renamed {
		return p.objects[key].finalName
	}
	return name
}

// AFTER sees earlier additions only. Index keys see every addition.
func (p *multiSchemaPlanner) bindAddColumns() error {
	t := p.projectedTable
	for _, n := range p.nodes {
		s := n.spec
		if s.Tp != ast.AlterTableAddColumns {
			continue
		}
		name := s.NewColumns[0].Name.Name
		if _, exists := p.origNames[mscNameSlot{mscObjColumn, name.L}]; exists {
			continue
		}
		at := len(t.Columns)
		if pos := s.Position; pos != nil {
			switch pos.Tp {
			case ast.ColumnPositionFirst:
				at = 0
			case ast.ColumnPositionAfter:
				after := pos.RelativeColumn.Name
				slot := mscNameSlot{mscObjColumn, after.L}
				if key, ok := p.finalNames[slot]; ok {
					// AFTER can use an existing column even if its type changes.
					if key.id < 0 || p.objects[key].renamed {
						n.reads = append(n.reads, key)
					}
					at = slices.IndexFunc(t.Columns, func(c *model.ColumnInfo) bool { return c.ID == key.id }) + 1
				} else if _, ok := p.origNames[slot]; !ok {
					return infoschema.ErrColumnNotExists.GenWithStackByArgs(after, t.Name)
				} else {
					n.staleColumnRefs = append(n.staleColumnRefs, after)
				}
			}
		}
		key := p.add(n, mscObjColumn, name)
		t.Columns = slices.Insert(t.Columns, at, &model.ColumnInfo{ID: key.id, Name: name, State: model.StatePublic})
	}
	for i, c := range t.Columns {
		c.Offset = i
	}
	for _, idx := range t.Indices {
		p.projectIndexColumns(idx)
	}
	return nil
}

func (p *multiSchemaPlanner) bindReferences() {
	for _, n := range p.nodes {
		s := n.spec
		switch s.Tp {
		case ast.AlterTableAddConstraint:
			c := s.Constraint
			switch c.Tp {
			case ast.ConstraintKey, ast.ConstraintIndex, ast.ConstraintUniq, ast.ConstraintUniqKey, ast.ConstraintUniqIndex:
				name := ast.NewCIStr(c.Name)
				key, exists := p.origNames[mscNameSlot{mscObjIndex, name.L}]
				if c.IfNotExists && exists && !p.objects[key].dropped {
					continue
				}
				p.add(n, mscObjIndex, name)
			case ast.ConstraintPrimaryKey:
				p.add(n, mscObjIndex, ast.NewCIStr(mysql.PrimaryKeyName))
			}
			for _, part := range c.Keys {
				if part.Expr != nil {
					p.readExpr(n, part.Expr)
				} else if part.Column != nil {
					p.readColumn(n, part.Column.Name)
				}
			}
			if c.Option != nil && c.Option.Condition != nil {
				p.readExpr(n, c.Option.Condition)
			}
		case ast.AlterTableAddColumns, ast.AlterTableChangeColumn, ast.AlterTableModifyColumn:
			if len(n.writes) == 0 {
				continue
			}
			for _, opt := range s.NewColumns[0].Options {
				if opt.Tp == ast.ColumnOptionGenerated {
					p.readExpr(n, opt.Expr)
				}
			}
			if s.Tp != ast.AlterTableAddColumns && s.Position != nil && s.Position.Tp == ast.ColumnPositionAfter {
				name := s.Position.RelativeColumn.Name
				if key := p.finalNames[mscNameSlot{mscObjColumn, name.L}]; key.id <= 0 || p.objects[key].renamed {
					p.readColumn(n, name)
				}
			}
		}
	}
}

func (p *multiSchemaPlanner) readColumn(n *mscNode, name ast.CIStr) {
	slot := mscNameSlot{mscObjColumn, name.L}
	if key, ok := p.finalNames[slot]; ok {
		n.reads = append(n.reads, key)
	} else if _, ok := p.origNames[slot]; ok {
		n.staleColumnRefs = append(n.staleColumnRefs, name)
	}
}

func (p *multiSchemaPlanner) readExpr(n *mscNode, expr ast.ExprNode) {
	for _, col := range FindColumnNamesInExpr(expr) {
		p.readColumn(n, col.Name)
	}
}

func mscConflict(slot mscNameSlot) error {
	if slot.kind == mscObjIndex {
		return dbterror.ErrOperateSameIndex.GenWithStackByArgs(slot.name)
	}
	return dbterror.ErrOperateSameColumn.GenWithStackByArgs(slot.name)
}

func (p *multiSchemaPlanner) buildGraph() error {
	writers := make(map[mscObjKey]*mscNode)
	claims := make(map[mscNameSlot]*mscNode)
	releases := make(map[mscNameSlot]*mscNode)
	var dropForeignKeys, columnDefinitions, addIndexes []int
	for _, n := range p.nodes {
		switch n.spec.Tp {
		case ast.AlterTableAddConstraint:
			switch n.spec.Constraint.Tp {
			case ast.ConstraintKey, ast.ConstraintIndex, ast.ConstraintUniq, ast.ConstraintUniqKey, ast.ConstraintUniqIndex, ast.ConstraintPrimaryKey:
				addIndexes = append(addIndexes, n.id)
			}
		case ast.AlterTableDropForeignKey:
			dropForeignKeys = append(dropForeignKeys, n.id)
		case ast.AlterTableAddColumns, ast.AlterTableModifyColumn, ast.AlterTableChangeColumn:
			columnDefinitions = append(columnDefinitions, n.id)
		}
		for _, key := range n.writes {
			if writers[key] != nil {
				return mscConflict(mscNameSlot{key.kind, p.objects[key].origName.L})
			}
			writers[key] = n
		}
		for _, slot := range n.nameClaims {
			if claims[slot] != nil {
				return mscConflict(slot)
			}
			claims[slot] = n
		}
		for _, slot := range n.nameReleases {
			releases[slot] = n
		}
	}
	var prevCharset *mscNode
	dropPK := releases[mscNameSlot{mscObjIndex, "primary"}]
	for _, n := range p.nodes {
		switch n.spec.Tp {
		case ast.AlterTableAddConstraint:
			if n.spec.Constraint.Tp == ast.ConstraintForeignKey {
				// Collect and publish supporting indexes before deciding whether the FK needs its own.
				for _, id := range addIndexes {
					p.edges = append(p.edges, mscEdge{id, n.id, mscEdgeOrder})
				}
			}
		case ast.AlterTableModifyColumn, ast.AlterTableChangeColumn:
			if dropPK != nil && (dropPK.spec.Tp == ast.AlterTableDropPrimaryKey || dropPK.spec.Tp == ast.AlterTableDropIndex) {
				p.edges = append(p.edges, mscEdge{dropPK.id, n.id, mscEdgeOrder})
			}
			for _, id := range dropForeignKeys {
				p.edges = append(p.edges, mscEdge{id, n.id, mscEdgeOrder})
			}
		case ast.AlterTableDropColumn:
			for _, id := range dropForeignKeys {
				p.edges = append(p.edges, mscEdge{id, n.id, mscEdgeOrder})
			}
		case ast.AlterTableOption:
			prevCharset = p.orderCharsetOption(n, prevCharset, columnDefinitions)
		case ast.AlterTableDropIndex, ast.AlterTableDropPrimaryKey:
			p.orderDropIndex(n, dropForeignKeys, releases)
		}
		for _, key := range n.reads {
			w := writers[key]
			if w == nil {
				continue
			}
			// A primary key can make a nullable column NOT NULL, invalidating DEFAULT NULL.
			if w.spec.Tp == ast.AlterTableAlterColumn && n.spec.Tp == ast.AlterTableAddConstraint &&
				n.spec.Constraint.Tp != ast.ConstraintPrimaryKey {
				continue
			}
			entry := p.objects[key]
			switch {
			case key.id < 0:
				p.edges = append(p.edges, mscEdge{w.id, n.id, mscEdgeCreateBeforeUse})
			case entry.renamed:
				p.edges = append(p.edges, mscEdge{n.id, w.id, mscEdgeUseBeforeRename})
			default:
				return mscConflict(mscNameSlot{key.kind, entry.origName.L})
			}
		}
		for _, slot := range n.nameClaims {
			if r := releases[slot]; r != nil {
				p.edges = append(p.edges, mscEdge{r.id, n.id, mscEdgeReleaseBeforeClaim})
			}
		}
	}
	// Preserve legacy conflict errors unless a dependency requires final-name binding.
	for _, n := range p.nodes {
		if len(n.staleColumnRefs) == 0 {
			continue
		}
		name := n.staleColumnRefs[0]
		mutation := releases[mscNameSlot{mscObjColumn, name.L}]
		if !slices.ContainsFunc(p.edges, func(edge mscEdge) bool {
			return edge.from == n.id || edge.to == n.id || edge.to == mutation.id
		}) {
			return dbterror.ErrOperateSameColumn.GenWithStackByArgs(name.L)
		}
		switch n.spec.Tp {
		case ast.AlterTableAddColumns, ast.AlterTableModifyColumn, ast.AlterTableChangeColumn:
			return infoschema.ErrColumnNotExists.GenWithStackByArgs(name, p.origTable.Name)
		}
		return dbterror.ErrKeyColumnDoesNotExits.GenWithStackByArgs(name)
	}
	return nil
}

func (p *multiSchemaPlanner) orderCharsetOption(n, prevCharset *mscNode, columnDefinitions []int) *mscNode {
	if len(columnDefinitions) == 0 || !slices.ContainsFunc(n.spec.Options, func(opt *ast.TableOption) bool {
		return opt.Tp == ast.TableOptionCharset || opt.Tp == ast.TableOptionCollate
	}) {
		return prevCharset
	}
	// Delaying CONVERT TO must preserve the order of charset and collation options.
	if prevCharset != nil {
		p.edges = append(p.edges, mscEdge{prevCharset.id, n.id, mscEdgeOrder})
	}
	// Collect complete column definitions before checking whether CONVERT TO is a no-op.
	if NeedToOverwriteColCharset(n.spec.Options) {
		for _, id := range columnDefinitions {
			p.edges = append(p.edges, mscEdge{id, n.id, mscEdgeOrder})
		}
	}
	return n
}

func (p *multiSchemaPlanner) orderDropIndex(n *mscNode, dropForeignKeys []int, releases map[mscNameSlot]*mscNode) {
	// The owner checks remaining foreign keys when the index drop starts.
	for _, id := range dropForeignKeys {
		p.edges = append(p.edges, mscEdge{id, n.id, mscEdgeOrder})
	}
	// DROP COLUMN also transitions single-column indexes. Let the
	// explicit DROP own the first transition and finish cleanup first.
	for _, key := range n.writes {
		idx := p.origTable.FindIndexByID(key.id)
		for _, col := range idx.Columns {
			drop := releases[mscNameSlot{mscObjColumn, col.Name.L}]
			if drop != nil && drop.spec.Tp == ast.AlterTableDropColumn {
				p.edges = append(p.edges, mscEdge{n.id, drop.id, mscEdgeOrder})
			}
		}
	}
}

var unsupportedMultiSchemaSpecActions = map[ast.AlterTableType]model.ActionType{
	ast.AlterTableRemovePartitioning:  model.ActionRemovePartitioning,
	ast.AlterTableDropPartition:       model.ActionDropTablePartition,
	ast.AlterTableDropFirstPartition:  model.ActionDropTablePartition,
	ast.AlterTableTruncatePartition:   model.ActionTruncateTablePartition,
	ast.AlterTableExchangePartition:   model.ActionExchangeTablePartition,
	ast.AlterTableCoalescePartitions:  model.ActionReorganizePartition,
	ast.AlterTableReorganizePartition: model.ActionReorganizePartition,
	ast.AlterTablePartition:           model.ActionAlterTablePartitioning,
	ast.AlterTableRenameTable:         model.ActionRenameTable,
	ast.AlterTableSetTiFlashReplica:   model.ActionSetTiFlashReplica,
	ast.AlterTableDropCheck:           model.ActionDropCheckConstraint,
	ast.AlterTableAttributes:          model.ActionAlterTableAttributes,
	ast.AlterTablePartitionAttributes: model.ActionAlterTablePartitionAttributes,
	ast.AlterTableCache:               model.ActionAlterCacheTable,
	ast.AlterTableNoCache:             model.ActionAlterNoCacheTable,
	ast.AlterTableRemoveTTL:           model.ActionAlterTTLRemove,
	ast.AlterTableSplitIndex:          model.ActionAlterTableSetRegionSplitPolicy,
}

var unsupportedMultiSchemaOptionActions = map[ast.TableOptionType]model.ActionType{
	ast.TableOptionAutoIdCache:    model.ActionModifyTableAutoIDCache,
	ast.TableOptionAutoRandomBase: model.ActionRebaseAutoRandomBase,
	ast.TableOptionShardRowID:     model.ActionShardRowID,
	ast.TableOptionTTL:            model.ActionAlterTTLInfo,
	ast.TableOptionTTLEnable:      model.ActionAlterTTLInfo,
	ast.TableOptionTTLJobInterval: model.ActionAlterTTLInfo,
	ast.TableOptionAffinity:       model.ActionAlterTableAffinity,
}

// Only dispatch clauses whose builders collect every job through multiSchemaBuildCtx.
// An unsupported clause must never submit a standalone job during compilation.
func (p *multiSchemaPlanner) checkSpecCapability(s *ast.AlterTableSpec) error {
	unsupported := func(action model.ActionType) error {
		return dbterror.ErrRunMultiSchemaChanges.FastGenByArgs(action.String())
	}
	if action, ok := unsupportedMultiSchemaSpecActions[s.Tp]; ok {
		return unsupported(action)
	}
	switch s.Tp {
	case ast.AlterTableAddColumns, ast.AlterTableDropColumn, ast.AlterTableModifyColumn, ast.AlterTableChangeColumn, ast.AlterTableAlterColumn, ast.AlterTableRenameColumn,
		ast.AlterTableRenameIndex, ast.AlterTableDropIndex, ast.AlterTableDropPrimaryKey, ast.AlterTableIndexInvisible, ast.AlterTableDropForeignKey,
		ast.AlterTableEnableKeys, ast.AlterTableDisableKeys, ast.AlterTableWithValidation, ast.AlterTableWithoutValidation, ast.AlterTableOrderByColumns:
	case ast.AlterTableReorganizeFirstPartition, ast.AlterTableReorganizeLastPartition, ast.AlterTableCheckPartitions,
		ast.AlterTableRebuildPartition, ast.AlterTableOptimizePartition, ast.AlterTableRepairPartition,
		ast.AlterTableAddStatistics, ast.AlterTableDropStatistics:
		// These clauses return their own errors without building a job.
	case ast.AlterTableAddConstraint:
		c := s.Constraint
		// Hypothetical indexes mutate session state immediately and cannot be rolled back with the job.
		if c.Option != nil && c.Option.Tp == ast.IndexTypeHypo {
			return dbterror.ErrRunMultiSchemaChanges.FastGenByArgs("hypothetical index")
		}
		switch c.Tp {
		case ast.ConstraintIndex, ast.ConstraintKey, ast.ConstraintUniq, ast.ConstraintUniqKey, ast.ConstraintUniqIndex, ast.ConstraintPrimaryKey, ast.ConstraintForeignKey:
		case ast.ConstraintColumnar:
			return unsupported(model.ActionAddColumnarIndex)
		case ast.ConstraintCheck:
			if vardef.EnableCheckConstraint.Load() {
				return unsupported(model.ActionAddCheckConstraint)
			}
		default:
			return dbterror.ErrUnsupportedAlterTableSpec
		}
	case ast.AlterTableOption:
		// The executor applies placement after all other table options.
		var placement bool
		for _, opt := range s.Options {
			if action, ok := unsupportedMultiSchemaOptionActions[opt.Tp]; ok {
				return unsupported(action)
			}
			switch opt.Tp {
			case ast.TableOptionPlacementPolicy:
				placement = true
			case ast.TableOptionAutoIncrement, ast.TableOptionComment, ast.TableOptionCharset, ast.TableOptionCollate, ast.TableOptionEngineAttribute, ast.TableOptionStorageClass, ast.TableOptionEngine, ast.TableOptionRowFormat, ast.TableOptionCompression:
			default:
				return dbterror.ErrUnsupportedAlterTableOption
			}
		}
		if placement {
			return unsupported(model.ActionAlterTablePlacement)
		}
	case ast.AlterTableAddMaskingPolicy, ast.AlterTableEnableMaskingPolicy, ast.AlterTableDisableMaskingPolicy,
		ast.AlterTableDropMaskingPolicy, ast.AlterTableModifyMaskingPolicyExpression, ast.AlterTableModifyMaskingPolicyRestrictOn:
		return dbterror.ErrRunMultiSchemaChanges.FastGenByArgs("masking policy")
	case ast.AlterTableAffinityPolicy, ast.AlterTablePartitionAffinityPolicy:
		return dbterror.ErrRunMultiSchemaChanges.FastGenByArgs("AFFINITY_POLICY")
	case ast.AlterTableAddPartitions, ast.AlterTableAddLastPartition:
		if pi := p.origTable.GetPartitionInfo(); pi != nil && (pi.Type == ast.PartitionTypeHash || pi.Type == ast.PartitionTypeKey) {
			if s.Tp == ast.AlterTableAddLastPartition {
				return dbterror.ErrGeneralUnsupportedDDL.GenWithStackByArgs("LAST PARTITION of HASH/KEY partitioned table")
			}
			return unsupported(model.ActionReorganizePartition)
		}
		return unsupported(model.ActionAddTablePartition)
	case ast.AlterTablePartitionOptions:
		for _, opt := range s.Options {
			if opt.Tp == ast.TableOptionPlacementPolicy {
				return unsupported(model.ActionAlterTablePartitionPlacement)
			}
		}
	case ast.AlterTableAlterCheck:
		if vardef.EnableCheckConstraint.Load() {
			return unsupported(model.ActionAlterCheckConstraint)
		}
	case ast.AlterTableWriteable:
		if s.Writeable {
			return unsupported(model.ActionUnlockTable)
		}
		return unsupported(model.ActionLockTable)
	default:
		return dbterror.ErrUnsupportedAlterTableSpec
	}
	return nil
}

// Unsupported multi-schema changes include:
//   - New or renamed VIRTUAL/STORED generated columns as dependency producers or
//     consumers. Online DML evaluates only StatePublic generated columns.
//   - MODIFY/CHANGE COLUMN with dependent indexes or constraints, same-name column
//     DROP + ADD, and CONVERT TO that changes a newly indexed column.
//   - Clustered primary key replacements or dependencies, same-name replacement
//     of one expression index with another, and index expressions or partial
//     index predicates that reference new or renamed columns.
//   - Dependent FOREIGN KEY or CHECK constraints and inline constraints on a
//     dependent new column.
//   - Statement-level exclusions in checkSpecCapability, including partition
//     operations, TTL, placement, masking and affinity policies, and hypothetical indexes.
func (p *multiSchemaPlanner) checkCapabilities() error {
	for _, n := range p.nodes {
		if err := p.checkSpecCapability(n.spec); err != nil {
			return err
		}
	}
	for _, edge := range p.edges {
		from, to := p.nodes[edge.from].spec, p.nodes[edge.to].spec
		switch edge.kind {
		case mscEdgeOrder:
			continue
		case mscEdgeReleaseBeforeClaim:
			slot := p.nodes[edge.to].nameClaims[0]
			if slot.kind != mscObjIndex {
				// CHANGE and RENAME validate the target against the original table.
				return infoschema.ErrColumnExists.GenWithStackByArgs(slot.name)
			}
			if err := p.checkIndexReplacement(slot.name, from, to); err != nil {
				return err
			}
		case mscEdgeCreateBeforeUse:
			if err := checkDependentColumn(from); err != nil {
				return err
			}
			if err := p.checkColumnConsumer(to); err != nil {
				return err
			}
		case mscEdgeUseBeforeRename:
			// Only a pure rename preserves the column used for backfill.
			if to.Tp != ast.AlterTableRenameColumn {
				return dbterror.ErrRunMultiSchemaChanges.FastGenByArgs("column dependency")
			}
			if col := model.FindColumnInfo(p.origTable.Columns, to.OldColumnName.Name.L); col != nil && col.IsGenerated() {
				return dbterror.ErrRunMultiSchemaChanges.FastGenByArgs("rename generated column")
			}
			if err := p.checkColumnConsumer(from); err != nil {
				return err
			}
		}
	}
	return nil
}

func (p *multiSchemaPlanner) checkIndexReplacement(name string, from, to *ast.AlterTableSpec) error {
	if (from.Tp != ast.AlterTableDropIndex && from.Tp != ast.AlterTableDropPrimaryKey) || to.Tp != ast.AlterTableAddConstraint {
		return dbterror.ErrDupKeyName.GenWithStackByArgs(name)
	}
	old := p.origTable.FindIndexByName(name)
	// RENAME INDEX identifies hidden columns by their embedded index name.
	oldIsExpr := slices.ContainsFunc(old.Columns, func(col *model.IndexColumn) bool {
		return p.origTable.Columns[col.Offset].Hidden
	})
	newIsExpr := slices.ContainsFunc(to.Constraint.Keys, func(part *ast.IndexPartSpecification) bool {
		return part.Expr != nil
	})
	if oldIsExpr && newIsExpr {
		return dbterror.ErrRunMultiSchemaChanges.FastGenByArgs("same-name expression index replacement")
	}
	if old.IsColumnarIndex() || old.Primary != (to.Constraint.Tp == ast.ConstraintPrimaryKey) {
		return dbterror.ErrDupKeyName.GenWithStackByArgs(name)
	}
	return nil
}

func checkDependentColumn(s *ast.AlterTableSpec) error {
	for _, opt := range s.NewColumns[0].Options {
		switch opt.Tp {
		case ast.ColumnOptionGenerated:
			// TODO(joechenrh): Before allowing indexes on new virtual columns, resolveGeneratedColumns
			// (pkg/planner/core/planbuilder.go) and TableCommon.AddRecord/UpdateRecord (pkg/table/tables/tables.go)
			// must consistently evaluate non-public generated expressions during online DML so writable
			// indexes get the computed key instead of OriginDefaultValue (NULL).
			return dbterror.ErrRunMultiSchemaChanges.FastGenByArgs("dependent generated column")
		case ast.ColumnOptionCheck, ast.ColumnOptionPrimaryKey, ast.ColumnOptionUniqKey, ast.ColumnOptionReference:
			return dbterror.ErrRunMultiSchemaChanges.FastGenByArgs("dependent column option")
		}
	}
	return nil
}

func (p *multiSchemaPlanner) checkColumnConsumer(s *ast.AlterTableSpec) error {
	switch s.Tp {
	case ast.AlterTableAddColumns:
		return checkDependentColumn(s)
	case ast.AlterTableAddConstraint:
		c := s.Constraint
		switch c.Tp {
		case ast.ConstraintKey, ast.ConstraintIndex, ast.ConstraintUniqKey, ast.ConstraintUniq, ast.ConstraintUniqIndex:
		case ast.ConstraintPrimaryKey:
			if p.origTable.HasClusteredIndex() ||
				(c.Option != nil && c.Option.PrimaryKeyTp == ast.PrimaryKeyTypeClustered) {
				return dbterror.ErrRunMultiSchemaChanges.FastGenByArgs("dependent primary key")
			}
		default:
			return dbterror.ErrRunMultiSchemaChanges.FastGenByArgs("dependent constraint")
		}
		if o := c.Option; o != nil && o.Condition != nil {
			return dbterror.ErrRunMultiSchemaChanges.FastGenByArgs("dependent index option")
		}
		for _, part := range c.Keys {
			if part.Expr == nil {
				continue
			}
			// Hidden columns are built against the original schema.
			if c.Tp == ast.ConstraintPrimaryKey {
				return dbterror.ErrRunMultiSchemaChanges.FastGenByArgs("dependent expression index")
			}
			for _, col := range FindColumnNamesInExpr(part.Expr) {
				key, ok := p.finalNames[mscNameSlot{mscObjColumn, col.Name.L}]
				if !ok || key.id < 0 || p.objects[key].renamed {
					return dbterror.ErrRunMultiSchemaChanges.FastGenByArgs("dependent expression index")
				}
			}
		}
	default:
		return dbterror.ErrRunMultiSchemaChanges.FastGenByArgs("column dependency")
	}
	return nil
}

type mscReady []*mscNode

func (r mscReady) Len() int { return len(r) }

func (n *mscNode) sortPriority() int {
	if n.spec.Tp == ast.AlterTableRenameColumn {
		// Consumers may merge with indexes still waiting for new columns.
		return 1
	}
	return 0
}

func (r mscReady) Less(i, j int) bool {
	if a, b := r[i].sortPriority(), r[j].sortPriority(); a != b {
		return a < b
	}
	return r[i].id < r[j].id
}

func (r mscReady) Swap(i, j int) { r[i], r[j] = r[j], r[i] }

func (r *mscReady) Push(x any) { *r = append(*r, x.(*mscNode)) }

func (r *mscReady) Pop() any {
	last := len(*r) - 1
	n := (*r)[last]
	*r = (*r)[:last]
	return n
}

func (p *multiSchemaPlanner) topoSort() ([]*mscNode, error) {
	if len(p.edges) == 0 {
		return p.nodes, nil
	}
	inDegree := make([]int, len(p.nodes))
	successors := make([][]int, len(p.nodes))
	for _, e := range p.edges {
		inDegree[e.to]++
		successors[e.from] = append(successors[e.from], e.to)
	}
	var ready mscReady
	for i, n := range p.nodes {
		if inDegree[i] == 0 {
			heap.Push(&ready, n)
		}
	}
	order := make([]*mscNode, 0, len(p.nodes))
	for ready.Len() > 0 {
		n := heap.Pop(&ready).(*mscNode)
		order = append(order, n)
		for _, i := range successors[n.id] {
			inDegree[i]--
			if inDegree[i] == 0 {
				heap.Push(&ready, p.nodes[i])
			}
		}
	}
	if len(order) != len(p.nodes) {
		return nil, dbterror.ErrRunMultiSchemaChanges.FastGenByArgs("cyclic dependency")
	}
	return order, nil
}

type multiSchemaBuildCtx struct {
	planner        *multiSchemaPlanner
	info           *model.MultiSchemaInfo
	columnDefaults ast.CharsetOpt
}

func newMultiSchemaBuildCtx(p *multiSchemaPlanner) *multiSchemaBuildCtx {
	info := model.NewMultiSchemaInfo()
	info.ReplacedIndexes = make(map[string]int64)
	return &multiSchemaBuildCtx{
		planner: p,
		info:    info,
	}
}

func (p *multiSchemaPlanner) execute(ctx context.Context, e *executor, sctx sessionctx.Context, ident ast.Ident) error {
	order, err := p.topoSort()
	if err != nil {
		return err
	}
	b := newMultiSchemaBuildCtx(p)
	for _, edge := range p.edges {
		if edge.kind == mscEdgeReleaseBeforeClaim {
			slot := p.nodes[edge.to].nameClaims[0]
			b.info.ReplacedIndexes[slot.name] = p.origNames[slot].id
		}
	}
	if len(b.info.ReplacedIndexes) > 0 && e.serverStateSyncer != nil {
		// Older DDL owners do not resolve ReplacedIndexes by ID during DROP cleanup.
		// Read live state because the submitting node's upgrade cache can be stale.
		stateInfo, err := e.serverStateSyncer.GetGlobalState(e.ctx)
		if err != nil {
			return err
		}
		if stateInfo.State == serverstate.StateUpgrading {
			return dbterror.ErrRunMultiSchemaChanges.FastGenByArgs("same-name index replacement during upgrade")
		}
	}
	specs := make([]*ast.AlterTableSpec, len(order))
	for i, n := range order {
		specs[i] = n.spec
		if n.spec.Tp == ast.AlterTableOption {
			chs, coll, err := GetCharsetAndCollateInTableOption(0, n.spec.Options, sctx.GetSessionVars().DefaultCollationForUTF8MB4)
			if err != nil {
				return err
			}
			if chs != "" {
				b.columnDefaults = ast.CharsetOpt{Chs: chs, Col: coll}
			}
		}
	}
	if err := e.alterTableSpecs(ctx, sctx, ident, specs, b); err != nil {
		return err
	}
	return e.submitMultiSchemaChange(sctx, ident, b.info, p)
}

func (b *multiSchemaBuildCtx) isReplacingIndex(idx *model.IndexInfo) bool {
	if b == nil || idx == nil {
		return false
	}
	id := b.info.ReplacedIndexes[idx.Name.L]
	return id != 0 && id == idx.ID
}

type multiSchemaColumnTable struct {
	table.Table
	meta *model.TableInfo
	cols []*table.Column
}

func (t *multiSchemaColumnTable) Meta() *model.TableInfo { return t.meta }
func (t *multiSchemaColumnTable) Cols() []*table.Column  { return t.cols }

type multiSchemaPartitionedColumnTable struct {
	table.PartitionedTable
	meta *model.TableInfo
	cols []*table.Column
}

func (t *multiSchemaPartitionedColumnTable) Meta() *model.TableInfo { return t.meta }
func (t *multiSchemaPartitionedColumnTable) Cols() []*table.Column  { return t.cols }

// Column jobs inherit the final charset defaults and see earlier primary key
// and foreign key drops, but still need the original names for lookup and duplicate checks.
func (b *multiSchemaBuildCtx) columnTable(t table.Table) table.Table {
	if b == nil {
		return t
	}
	meta := t.Meta().Clone()
	if b.columnDefaults.Chs != "" {
		meta.Charset = b.columnDefaults.Chs
		meta.Collate = b.columnDefaults.Col
	}
	// Projected FK columns already reflect renames, but type checks use the original column name.
	meta.ForeignKeys = slices.DeleteFunc(meta.ForeignKeys, func(fk *model.FKInfo) bool {
		return model.FindFKInfoByName(b.planner.projectedTable.ForeignKeys, fk.Name.L) == nil
	})
	if pk := meta.FindIndexByName("primary"); pk != nil && !meta.HasClusteredIndex() {
		if entry := b.planner.objects[mscObjKey{mscObjIndex, pk.ID}]; entry != nil && entry.dropped {
			DropIndexColumnFlag(meta, pk)
		}
	}
	origCols := t.Cols()
	cols := make([]*table.Column, len(origCols))
	for i, orig := range origCols {
		col := *orig
		col.ColumnInfo = meta.Columns[orig.Offset]
		cols[i] = &col
	}
	if pt, ok := t.(table.PartitionedTable); ok {
		return &multiSchemaPartitionedColumnTable{
			PartitionedTable: pt,
			meta:             meta,
			cols:             cols,
		}
	}
	return &multiSchemaColumnTable{
		Table: t,
		meta:  meta,
		cols:  cols,
	}
}

func (b *multiSchemaBuildCtx) validationTable(orig *model.TableInfo) *model.TableInfo {
	if b == nil {
		return orig
	}
	return b.planner.projectedTable
}

// Backfill runs before the rename becomes public. Copy AST nodes so the
// original statement and the projected schema keep their SQL names.
func (b *multiSchemaBuildCtx) resolvePreRenameColumn(c *ast.ColumnName) *ast.ColumnName {
	key := b.planner.finalNames[mscNameSlot{mscObjColumn, c.Name.L}]
	if entry := b.planner.objects[key]; entry != nil && entry.renamed {
		copyCol := *c
		copyCol.Name = entry.origName
		return &copyCol
	}
	return c
}

func (b *multiSchemaBuildCtx) resolvePreRenamePosition(pos *ast.ColumnPosition) *ast.ColumnPosition {
	if b == nil || len(b.planner.edges) == 0 || pos == nil || pos.Tp != ast.ColumnPositionAfter {
		return pos
	}
	col := b.resolvePreRenameColumn(pos.RelativeColumn)
	if col == pos.RelativeColumn {
		return pos
	}
	cp := *pos
	cp.RelativeColumn = col
	return &cp
}

func (b *multiSchemaBuildCtx) resolvePreRenameIndexParts(parts []*ast.IndexPartSpecification) []*ast.IndexPartSpecification {
	if b == nil || len(b.planner.edges) == 0 {
		return parts
	}
	out := make([]*ast.IndexPartSpecification, len(parts))
	for i, part := range parts {
		if part.Column == nil {
			out[i] = part
			continue
		}
		cp := *part
		cp.Column = b.resolvePreRenameColumn(part.Column)
		out[i] = &cp
	}
	return out
}

func (e *executor) submitOrCollect(bctx *multiSchemaBuildCtx, ctx sessionctx.Context, w *JobWrapper) error {
	if bctx == nil {
		return e.DoDDLJobWrapper(ctx, w)
	}
	return bctx.collect(w)
}

func (b *multiSchemaBuildCtx) collect(w *JobWrapper) error {
	p := b.planner
	t := p.projectedTable
	switch w.Type {
	case model.ActionAddColumn:
		col := w.JobArgs.(*model.TableColumnArgs).Col
		dst := model.FindColumnInfo(t.Columns, col.Name.L)
		if dst == nil || dst.ID >= 0 {
			return infoschema.ErrColumnExists.GenWithStackByArgs(col.Name)
		}
		cp := col.Clone()
		cp.ID = dst.ID
		cp.Offset = dst.Offset
		cp.State = model.StatePublic
		t.Columns[dst.Offset] = cp
	case model.ActionModifyColumn:
		arg := w.JobArgs.(*model.ModifyColumnArgs)
		if dst := model.FindColumnInfo(t.Columns, p.projectedColumnName(arg.OldColumnName).L); dst != nil {
			cp := arg.Column.Clone()
			cp.ID = dst.ID
			cp.Offset = dst.Offset
			cp.State = dst.State
			cp.Name = dst.Name
			t.Columns[dst.Offset] = cp
		}
	case model.ActionModifyTableCharsetAndCollate:
		args := w.JobArgs.(*model.ModifyTableCharsetAndCollateArgs)
		t.Charset = args.ToCharset
		t.Collate = args.ToCollate
		if args.NeedsOverwriteCols {
			for _, col := range t.Columns {
				if isColumnAffectedByCharsetConversion(col, args.ToCharset, args.ToCollate) {
					col.SetCharset(args.ToCharset)
					col.SetCollate(args.ToCollate)
				}
			}
		}
	case model.ActionAddForeignKey:
		t.ForeignKeys = append(t.ForeignKeys, w.JobArgs.(*model.AddForeignKeyArgs).FkInfo)
	case model.ActionDropForeignKey:
		name := w.JobArgs.(*model.DropForeignKeyArgs).FkName
		t.ForeignKeys = slices.DeleteFunc(t.ForeignKeys, func(f *model.FKInfo) bool { return f.Name.L == name.L })
	case model.ActionAddIndex, model.ActionAddPrimaryKey:
		arg := w.JobArgs.(*model.ModifyIndexArgs).IndexArgs[0]
		if t.FindIndexByName(arg.IndexName.L) != nil {
			return dbterror.ErrOperateSameIndex.GenWithStackByArgs(arg.IndexName.L)
		}
		p.projectIndex(arg, w.Type == model.ActionAddPrimaryKey)
	}
	collectSubJob(b.info, w)
	return nil
}

func (p *multiSchemaPlanner) projectIndex(arg *model.IndexArg, primary bool) {
	t := p.projectedTable
	// Expression parts already reference their generated column names.
	// Keep owner arguments independent of the projected IDs and offsets.
	for _, hidden := range arg.HiddenCols {
		col := hidden.Clone()
		p.nextNewID--
		col.ID = p.nextNewID
		col.Offset = len(t.Columns)
		col.Hidden = true
		col.State = model.StatePublic
		t.Columns = append(t.Columns, col)
	}
	idx := &model.IndexInfo{
		Name:                arg.IndexName,
		State:               model.StatePublic,
		Unique:              arg.Unique,
		Primary:             primary,
		ConditionExprString: arg.ConditionString,
	}
	idx.Global = arg.Global || (arg.IndexOption != nil && arg.IndexOption.Global)
	idx.Invisible = arg.IndexOption != nil && arg.IndexOption.Visibility == ast.IndexVisibilityInvisible
	for _, part := range arg.IndexPartSpecifications {
		name := p.projectedColumnName(part.Column.Name)
		c := model.FindColumnInfo(t.Columns, name.L)
		idx.Columns = append(idx.Columns, &model.IndexColumn{
			Name:   name,
			Length: normalizeIndexColumnLength(c, part.Length),
			Offset: c.Offset,
		})
	}
	t.Indices = append(t.Indices, idx)
}

// checkIndexCharsetConversion rejects CONVERT TO when it would alter a newly
// added column indexed in the same statement, because index backfill runs before
// conversion and the index may not yet be collected into projectedTable.
func (p *multiSchemaPlanner) checkIndexCharsetConversion(toCharset, toCollate string) error {
	for _, edge := range p.edges {
		if edge.kind != mscEdgeCreateBeforeUse || p.nodes[edge.to].spec.Tp != ast.AlterTableAddConstraint {
			continue
		}
		name := p.nodes[edge.from].spec.NewColumns[0].Name.Name
		col := model.FindColumnInfo(p.projectedTable.Columns, name.L)
		if isColumnAffectedByCharsetConversion(col, toCharset, toCollate) {
			return dbterror.ErrRunMultiSchemaChanges.FastGenByArgs("charset conversion of newly indexed column " + name.O)
		}
	}
	return nil
}

func (p *multiSchemaPlanner) validate(info *model.MultiSchemaInfo, is infoschema.InfoSchema, sctx sessionctx.Context, schema ast.CIStr, baseTable *model.TableInfo) error {
	t := p.projectedTable
	if err := checkVisibleColumnCnt(t, 0, 0); err != nil {
		return err
	}
	if err := checkAddColumnTooManyColumns(len(t.Columns)); err != nil {
		return err
	}
	// Refresh coverage at submission while preserving this statement's
	// visibility changes and new indexes, which have no ID yet.
	t.Indices = slices.DeleteFunc(t.Indices, func(idx *model.IndexInfo) bool {
		if idx.ID <= 0 {
			return false
		}
		baseIdx := baseTable.FindIndexByID(idx.ID)
		if baseIdx == nil {
			return true
		}
		if !p.objects[mscObjKey{mscObjIndex, idx.ID}].visibilitySet {
			idx.Invisible = baseIdx.Invisible
		}
		idx.State = baseIdx.State
		return false
	})
	if err := checkInvisibleIndexOnPK(t); err != nil {
		return err
	}
	for _, idx := range p.origTable.Indices {
		if p.objects[mscObjKey{mscObjIndex, idx.ID}].dropped {
			drop := idx.Clone()
			p.projectIndexColumns(drop)
			if err := checkIndexNeededInForeignKey(is, schema.L, t, drop, p); err != nil {
				return err
			}
		}
	}
	return checkMViewMinMaxIndexes(is, sctx, schema, baseTable, t, info)
}

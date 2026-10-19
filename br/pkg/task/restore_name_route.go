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

package task

import (
	"encoding/hex"
	"slices"
	"sort"
	"strings"

	"github.com/pingcap/errors"
	"github.com/pingcap/log"
	"github.com/pingcap/tidb/br/pkg/checkpoint"
	berrors "github.com/pingcap/tidb/br/pkg/errors"
	"github.com/pingcap/tidb/br/pkg/metautil"
	"github.com/pingcap/tidb/br/pkg/restore/nameroute"
	restoreutils "github.com/pingcap/tidb/br/pkg/restore/utils"
	"github.com/pingcap/tidb/br/pkg/stream"
	brutils "github.com/pingcap/tidb/br/pkg/utils"
	"github.com/pingcap/tidb/pkg/meta/model"
<<<<<<< HEAD
	pmodel "github.com/pingcap/tidb/pkg/parser/model"
=======
	"github.com/pingcap/tidb/pkg/parser/ast"
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
	"github.com/pingcap/tidb/pkg/util/filter"
	"go.uber.org/zap"
)

type restoreNamePlan struct {
	databases    []*restoreutils.DatabaseRestorePlan
	tables       []*restoreutils.TableRestorePlan
	targetTables []*metautil.Table
}

// restoreNameSources contains the source names visible at the PiTR restore
// point. Snapshot metadata remains immutable; these names are used only to
// resolve a stable target for each upstream object ID.
type restoreNameSources struct {
	databaseInfos    map[int64]*metautil.Database
	deletedDatabases map[int64]bool
	tableDatabaseIDs map[int64]int64
<<<<<<< HEAD
	databases        map[int64]pmodel.CIStr
=======
	databases        map[int64]ast.CIStr
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
	tables           map[int64]nameroute.ObjectName
	objects          []nameroute.ObjectName
}

func (cfg *RestoreConfig) getNameRouter() (*nameroute.Router, error) {
	// The router is derived from cfg.Rename. Only reuse the cached value when it
	// was built from the current rules: a programmatic caller may assign Rename
	// after ParseFromFlags has already validated and cached an empty router.
	if cfg.nameRouter != nil && slices.Equal(cfg.nameRouterRules, cfg.Rename) {
		return cfg.nameRouter, nil
	}
	router, err := nameroute.Parse(cfg.Rename)
	if err != nil {
		return nil, errors.Annotate(err, "invalid restore rename configuration")
	}
	if err := validateRenameRuleSchemas(router); err != nil {
		return nil, err
	}
	cfg.nameRouter = router
	cfg.nameRouterRules = slices.Clone(cfg.Rename)
	return router, nil
}

func (cfg *RestoreConfig) hasNameRouting() bool {
	return len(cfg.Rename) > 0
}

// isPartialRestore reports whether the restore only covers part of the target
// cluster and therefore needs the same protections as an explicit filter:
// table restore mode during restore and fine-grained scheduler pausing. A
// name-routed restore is partial even when the user did not pass --filter,
// because routing is allowed to target a non-empty cluster.
func (cfg *RestoreConfig) isPartialRestore() bool {
	return cfg.ExplicitFilter || cfg.hasNameRouting()
}

func (cfg *RestoreConfig) nameRouteFingerprint() (string, error) {
	if !cfg.hasNameRouting() {
		return "", nil
	}
	router, err := cfg.getNameRouter()
	if err != nil {
		return "", err
	}
	fingerprint := router.Fingerprint()
	return hex.EncodeToString(fingerprint[:]), nil
}

func (cfg *RestoreConfig) validateNameRouting(cmdName string) error {
	if _, err := cfg.getNameRouter(); err != nil {
		return err
	}
	if !cfg.hasNameRouting() {
		return nil
	}
	if cfg.NoSchema {
		return errors.Annotatef(berrors.ErrInvalidArgument, "--%s cannot be used with --%s", FlagRename, flagNoSchema)
	}
	if cfg.WithSysTable {
		return errors.Annotatef(berrors.ErrInvalidArgument, "--%s requires --%s=false", FlagRename, flagWithSysTable)
	}
	if cmdName == RawRestoreCmd || cmdName == TxnRestoreCmd {
		return errors.Annotatef(berrors.ErrInvalidArgument, "--%s is not supported by %s", FlagRename, cmdName)
	}
	if cfg.FullBackupType == FullBackupTypeEBS {
		return errors.Annotatef(berrors.ErrInvalidArgument, "--%s is not supported by EBS restore", FlagRename)
	}
	return nil
}

func validateRenameRuleSchemas(router *nameroute.Router) error {
<<<<<<< HEAD
	// Upgrade note: release-8.5 treats workload_schema as a user schema, while
	// master treats it as a system schema. This branch allows rename rules
	// involving that name, but master BR rejects them during argument validation,
	// including resume and abort. Finish or abort such tasks with this BR version
	// before switching to master BR.
=======
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
	for _, rule := range router.Rules() {
		for _, object := range []nameroute.ObjectName{rule.Source, rule.Target} {
			name := object.Schema.L
			if filter.IsSystemSchema(name) || isBRTemporarySchema(name) || isCheckpointSchema(name) {
				return errors.Annotatef(berrors.ErrInvalidArgument,
					"restore rename does not support system, temporary system, or checkpoint schema %s", object.Schema.O)
			}
		}
	}
	return nil
}

func isBRTemporarySchema(name string) bool {
	return strings.HasPrefix(strings.ToLower(name), brutils.TemporaryDBName("").L)
}

func isCheckpointSchema(name string) bool {
	lowerName := strings.ToLower(name)
	return strings.HasPrefix(lowerName, strings.ToLower(checkpoint.LogRestoreCheckpointDatabaseName)) ||
		strings.HasPrefix(lowerName, strings.ToLower(checkpoint.SnapshotRestoreCheckpointDatabaseName)) ||
		strings.HasPrefix(lowerName, strings.ToLower(checkpoint.CustomSSTRestoreCheckpointDatabaseName))
}

func buildRestoreNamePlan(
	router *nameroute.Router,
	dbs []*metautil.Database,
	tables []*metautil.Table,
	sources *restoreNameSources,
) (*restoreNamePlan, error) {
	objects := make([]nameroute.ObjectName, 0, len(dbs)+len(tables))
	if sources != nil {
		objects = sources.objects
	} else {
		for _, db := range dbs {
			objects = append(objects, nameroute.ObjectName{Schema: db.Info.Name})
		}
		for _, table := range tables {
			objects = append(objects, nameroute.ObjectName{Schema: table.DB.Name, Table: table.Info.Name})
		}
	}
	if err := router.ValidateTargets(objects); err != nil {
		return nil, errors.Annotate(err, "invalid restore rename targets")
	}

	matchedRules := make([]bool, len(router.Rules()))
<<<<<<< HEAD
	markMatched := func(schema, table pmodel.CIStr) {
=======
	markMatched := func(schema, table ast.CIStr) {
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
		for i, rule := range router.Rules() {
			if rule.Source.Schema.L != schema.L {
				continue
			}
			if !rule.Source.IsTable() || rule.Source.Table.L == table.L {
				matchedRules[i] = true
			}
		}
	}
	for _, object := range objects {
		markMatched(object.Schema, object.Table)
	}
	rules := router.Rules()
	for i, matched := range matchedRules {
		if !matched {
			return nil, errors.Annotatef(berrors.ErrInvalidArgument,
				"restore rename rule for source %s does not match any selected object", formatRouteObject(rules[i].Source))
		}
	}

	plan := &restoreNamePlan{
		databases:    make([]*restoreutils.DatabaseRestorePlan, 0, len(dbs)),
		tables:       make([]*restoreutils.TableRestorePlan, 0, len(tables)),
		targetTables: make([]*metautil.Table, 0, len(tables)),
	}
	targetDBs := make(map[string]*restoreutils.DatabaseRestorePlan)
<<<<<<< HEAD
	addTargetDB := func(source *metautil.Database, sourceInfo *model.DBInfo, targetName pmodel.CIStr) (*model.DBInfo, error) {
=======
	addTargetDB := func(source *metautil.Database, sourceInfo *model.DBInfo, targetName ast.CIStr) (*model.DBInfo, error) {
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
		if existing, ok := targetDBs[targetName.L]; ok {
			if !restoreutils.DatabaseSettingsCompatible(sourceInfo, existing.Source.Info) {
				return nil, errors.Annotatef(berrors.ErrInvalidArgument,
					"source schemas %s and %s routed to target schema %s have incompatible charset, collation, or placement policy",
					existing.Source.Info.Name.O, sourceInfo.Name.O, targetName.O)
			}
			if restoreutils.SourceDBPrecedes(sourceInfo, existing.Source.Info) {
				target := sourceInfo.Clone()
				target.Name = targetName
				*existing.Target = *target
				existing.Source = source
			}
			return existing.Target, nil
		}
		target := sourceInfo.Clone()
		target.Name = targetName
		databasePlan := &restoreutils.DatabaseRestorePlan{Source: source, Target: target}
		targetDBs[targetName.L] = databasePlan
		plan.databases = append(plan.databases, databasePlan)
		return target, nil
	}

	databaseByID := make(map[int64]*metautil.Database, len(dbs))
	databaseByName := make(map[string]*metautil.Database, len(dbs))
	for _, db := range dbs {
		databaseByID[db.Info.ID] = db
		databaseByName[db.Info.Name.L] = db
	}
	if sources != nil {
		for dbID, db := range sources.databaseInfos {
			databaseByID[dbID] = db
		}
	}

	tableDBIDs := make(map[int64]struct{}, len(tables))
	upstreamMovedFrom := make(map[int64]bool)
	for _, table := range tables {
		tableDBIDs[table.DB.ID] = struct{}{}
		sourceObject := nameroute.ObjectName{Schema: table.DB.Name, Table: table.Info.Name}
		if sources != nil {
			if routedSource, ok := sources.tables[table.Info.ID]; ok {
				sourceObject = routedSource
			}
		}
		targetSchema, targetTable, _ := router.Route(sourceObject.Schema, sourceObject.Table)
		if len(router.Rules()) > 0 && table.Info.View != nil {
			return nil, errors.Annotatef(berrors.ErrInvalidArgument,
				"restore rename does not support selected view %s.%s", sourceObject.Schema.O, sourceObject.Table.O)
		}
		if hasRoutedForeignKey(router, sourceObject, table.Info) {
			return nil, errors.Annotatef(berrors.ErrInvalidArgument,
				"restore rename does not support selected table %s.%s with foreign keys", sourceObject.Schema.O, sourceObject.Table.O)
		}
		sourceDB := databaseByID[table.DB.ID]
		if sources != nil {
			if sourceObject.Schema.L != table.DB.Name.L {
				upstreamMovedFrom[table.DB.ID] = true
			}
			if dbID, ok := sources.tableDatabaseIDs[table.Info.ID]; ok {
				sourceDB = databaseByID[dbID]
			} else {
				// The table history has no location for this ID, so fall back to the
				// latest source schema name. A recreated schema can reuse an older
				// schema's name, so make the resolution visible.
				sourceDB = databaseByName[sourceObject.Schema.L]
				log.Warn("resolving table database settings by source schema name",
					zap.Int64("table-id", table.Info.ID),
					zap.String("source-schema", sourceObject.Schema.O),
					zap.String("source-table", sourceObject.Table.O),
					zap.Bool("resolved", sourceDB != nil))
			}
		}
		if sourceDB == nil {
			return nil, errors.Annotatef(berrors.ErrInvalidArgument,
				"cannot resolve database settings for latest source schema %s of table %s", sourceObject.Schema.O, sourceObject.Table.O)
		}
		targetDB, err := addTargetDB(sourceDB, sourceDB.Info, targetSchema)
		if err != nil {
			return nil, err
		}
		targetInfo := table.Info.Clone()
		targetInfo.Name = targetTable
		tablePlan := &restoreutils.TableRestorePlan{Source: table, TargetDB: targetDB, TargetInfo: targetInfo}
		plan.tables = append(plan.tables, tablePlan)
		plan.targetTables = append(plan.targetTables, tablePlan.TargetTable())
	}
	// A table route creates only the schemas actually used by its targets. Keep
	// an independent database plan for a selected empty schema, and always keep
	// one for a schema-level route so the schema itself is restored even when all
	// of its tables are overridden to other target schemas.
	for _, db := range dbs {
		if sources != nil && sources.deletedDatabases[db.Info.ID] {
			// Table plans above already create containers needed for snapshot
			// data. An expired independent schema must not compete with a
			// later schema ID reusing its name and different settings.
			continue
		}
		sourceSchema := db.Info.Name
		if sources != nil {
			if routedSource, ok := sources.databases[db.Info.ID]; ok {
				sourceSchema = routedSource
			}
		}
<<<<<<< HEAD
		targetSchema, _, schemaRouted := router.Route(sourceSchema, pmodel.CIStr{})
=======
		targetSchema, _, schemaRouted := router.Route(sourceSchema, ast.CIStr{})
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
		if _, hasSelectedTable := tableDBIDs[db.Info.ID]; hasSelectedTable && !schemaRouted && !upstreamMovedFrom[db.Info.ID] {
			continue
		}
		sourceDB := db
		if sources != nil {
			if latest := sources.databaseInfos[db.Info.ID]; latest != nil {
				sourceDB = latest
			}
		}
		if _, err := addTargetDB(sourceDB, sourceDB.Info, targetSchema); err != nil {
			return nil, err
		}
	}

	return plan, nil
}

// hasRoutedForeignKey reports whether applying the configured routes would
// change any object named by one of the table's foreign keys. The first-stage
// rename support keeps FK metadata unchanged, so only a routed reference can
// make the existing constraint point at a different object. Renaming the child
// itself does not alter its RefSchema/RefTable fields and is therefore allowed
// in this stage.
func hasRoutedForeignKey(router *nameroute.Router, sourceObject nameroute.ObjectName, tableInfo *model.TableInfo) bool {
	if len(tableInfo.ForeignKeys) == 0 {
		return false
	}
	for _, fk := range tableInfo.ForeignKeys {
		if fk == nil {
			continue
		}
		refSchema, refTable := fk.RefSchema, fk.RefTable
		if refSchema.O == "" {
			refSchema = sourceObject.Schema
		}
		targetRefSchema, targetRefTable, _ := router.Route(refSchema, refTable)
		if targetRefSchema.L != refSchema.L || targetRefTable.L != refTable.L {
			return true
		}
	}
	return false
}

func buildPiTRRestoreNameSources(
	history *stream.LogBackupTableHistoryManager,
	tracker *brutils.PiTRIdTracker,
	dbs []*metautil.Database,
	tables []*metautil.Table,
	// mapping carries the scanned source schema metadata. A routed restore must
	// pass it: without it a schema created in the log interval keeps the snapshot
	// settings instead of its latest ones.
	mapping *stream.TableMappingManager,
) *restoreNameSources {
	sources := &restoreNameSources{
		databaseInfos:    make(map[int64]*metautil.Database),
		deletedDatabases: make(map[int64]bool),
		tableDatabaseIDs: make(map[int64]int64),
<<<<<<< HEAD
		databases:        make(map[int64]pmodel.CIStr),
=======
		databases:        make(map[int64]ast.CIStr),
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
		tables:           make(map[int64]nameroute.ObjectName),
	}
	snapshotDBs := make(map[int64]*metautil.Database, len(dbs))
	// Seed from the selected snapshot objects first, so a selected empty schema
	// (no tables and no log events) still participates in routing. Log history
	// and the tracker only refine names or add log-created objects on top.
	for _, db := range dbs {
		snapshotDBs[db.Info.ID] = db
		sources.databaseInfos[db.Info.ID] = db
		sources.databases[db.Info.ID] = db.Info.Name
	}
	for _, table := range tables {
		sources.tables[table.Info.ID] = nameroute.ObjectName{Schema: table.DB.Name, Table: table.Info.Name}
		sources.tableDatabaseIDs[table.Info.ID] = table.DB.ID
	}

	// Production supplies scanned metadata, including schemas created after
	// the snapshot. The table's immutable SST source cannot provide these
	// latest source-schema settings after a cross-schema upstream rename.
	if mapping != nil {
		for dbID, db := range mapping.DBReplaceMap {
			if mapping.IsSourceDatabaseDeleted(dbID) {
				sources.deletedDatabases[dbID] = true
			}
			if db.SourceDBInfo != nil {
				sources.databaseInfos[dbID] = &metautil.Database{Info: db.SourceDBInfo}
			}
		}
	}
	// Add log-created databases, then override every name with the latest one
	// observed in the log history.
	for dbID := range tracker.DBIds {
		if _, ok := sources.databases[dbID]; ok {
			continue
		}
		if dbName, ok := history.GetDBNameByID(dbID); ok {
<<<<<<< HEAD
			sources.databases[dbID] = pmodel.NewCIStr(dbName)
=======
			sources.databases[dbID] = ast.NewCIStr(dbName)
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
		}
	}
	for dbID := range sources.databases {
		if dbName, ok := history.GetDBNameByID(dbID); ok {
<<<<<<< HEAD
			sources.databases[dbID] = pmodel.NewCIStr(dbName)
=======
			sources.databases[dbID] = ast.NewCIStr(dbName)
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
		}
	}

	tableHistory := history.GetTableHistory()
	for tableID := range tracker.TableIdToDBIds {
		locations, ok := tableHistory[tableID]
		if !ok || locations[1].IsPartition {
			continue
		}
		latest := locations[1]
		sources.tableDatabaseIDs[tableID] = latest.DbID
		if dbName, exists := history.GetDBNameByID(latest.DbID); exists {
			sources.tables[tableID] = nameroute.ObjectName{
<<<<<<< HEAD
				Schema: pmodel.NewCIStr(dbName),
				Table:  pmodel.NewCIStr(latest.TableName),
=======
				Schema: ast.NewCIStr(dbName),
				Table:  ast.NewCIStr(latest.TableName),
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
			}
			continue
		}
		if db, exists := snapshotDBs[latest.DbID]; exists && db.Info != nil {
			sources.tables[tableID] = nameroute.ObjectName{
				Schema: db.Info.Name,
<<<<<<< HEAD
				Table:  pmodel.NewCIStr(latest.TableName),
=======
				Table:  ast.NewCIStr(latest.TableName),
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
			}
		}
	}

	dbIDs := make([]int64, 0, len(sources.databases))
	for dbID := range sources.databases {
		dbIDs = append(dbIDs, dbID)
	}
	sort.Slice(dbIDs, func(i, j int) bool { return dbIDs[i] < dbIDs[j] })
	for _, dbID := range dbIDs {
		sources.objects = append(sources.objects, nameroute.ObjectName{Schema: sources.databases[dbID]})
	}
	tableIDs := make([]int64, 0, len(sources.tables))
	for tableID := range sources.tables {
		tableIDs = append(tableIDs, tableID)
	}
	sort.Slice(tableIDs, func(i, j int) bool { return tableIDs[i] < tableIDs[j] })
	for _, tableID := range tableIDs {
		sources.objects = append(sources.objects, sources.tables[tableID])
	}
	return sources
}

func formatRouteObject(object nameroute.ObjectName) string {
	if object.IsTable() {
		return brutils.EncloseDBAndTable(object.Schema.O, object.Table.O)
	}
	return brutils.EncloseName(object.Schema.O)
}

// pitrTargetTablesForExistenceCheck collects log tables for the snapshot
// preflight, before restoring tables or persisting snapshot checkpoints.
func pitrTargetTablesForExistenceCheck(cfg *RestoreConfig, sources *restoreNameSources) ([]*metautil.Table, error) {
	if !cfg.hasNameRouting() {
		// Non-routed restores do not build restoreNameSources. Preserve the
		// source-name tracker check so tables created only in the log interval
		// fail before snapshot checkpoints or log metadata are written.
		if cfg.PiTRTableTracker == nil {
			return nil, errors.Annotate(berrors.ErrInvalidArgument,
				"PiTR table tracker is missing for target existence precheck")
		}
		var targets []*metautil.Table
		for dbName, tables := range cfg.PiTRTableTracker.GetDBNameToTableName() {
			for tableName := range tables {
				targets = append(targets, &metautil.Table{
<<<<<<< HEAD
					DB:   &model.DBInfo{Name: pmodel.NewCIStr(dbName)},
					Info: &model.TableInfo{Name: pmodel.NewCIStr(tableName)},
=======
					DB:   &model.DBInfo{Name: ast.NewCIStr(dbName)},
					Info: &model.TableInfo{Name: ast.NewCIStr(tableName)},
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
				})
			}
		}
		return targets, nil
	}
	// Only routed restores need the latest name per table ID: the tracker's
	// historical aliases must not be checked as unchanged identity targets.
	router, err := cfg.getNameRouter()
	if err != nil {
		return nil, errors.Trace(err)
	}
	return routeLatestSourceTables(router, sources), nil
}

// routeLatestSourceTables routes the latest source name of every selected
// table into its effective target. It is used by the PiTR target existence
// precheck: using the name-only tracker (which also contains pre-rename
// snapshot names) would falsely reject an otherwise legal restore.
func routeLatestSourceTables(router *nameroute.Router, sources *restoreNameSources) []*metautil.Table {
	if sources == nil {
		return nil
	}
	tableIDs := make([]int64, 0, len(sources.tables))
	for tableID := range sources.tables {
		tableIDs = append(tableIDs, tableID)
	}
	sort.Slice(tableIDs, func(i, j int) bool { return tableIDs[i] < tableIDs[j] })

	targets := make([]*metautil.Table, 0, len(tableIDs))
	for _, tableID := range tableIDs {
		source := sources.tables[tableID]
		targetSchema, targetTable, _ := router.Route(source.Schema, source.Table)
		targets = append(targets, &metautil.Table{
			DB:   &model.DBInfo{Name: targetSchema},
			Info: &model.TableInfo{Name: targetTable},
		})
	}
	return targets
}

// applyNameRoutesToTableMapping binds routes to upstream table IDs before the
// snapshot and log phases diverge. The table history's latest location is used
// so an upstream rename or move cannot cause the same table ID to pick multiple
// targets while replaying older metadata.
//
// sources, when non-nil, carries the authoritative source names resolved from
// the selected snapshot objects plus the log history. It is required for a
// schema whose only log entry is a table DDL: the log scan then has no database
// name, but the snapshot metadata still names the schema. When nil, only the log
// history and the scanned mapping are available, which is the log-only case.
func applyNameRoutesToTableMapping(
	router *nameroute.Router,
	history *stream.LogBackupTableHistoryManager,
	mapping *stream.TableMappingManager,
	sources *restoreNameSources,
) error {
	if sources != nil {
		for dbID, name := range sources.databases {
			if err := mapping.SetSourceDatabaseName(dbID, name.O); err != nil {
				return err
			}
		}
	}
	type sourceDB struct {
		name string
	}
	sourceDBs := make(map[int64]sourceDB, len(mapping.DBReplaceMap))
	for dbID, dbReplace := range mapping.DBReplaceMap {
		name := dbReplace.SourceName
		if name == "" {
			name = dbReplace.Name // Only scanned, pre-merge names are available here.
		}
		sourceDBs[dbID] = sourceDB{name: name}
	}
	sourceSchemaName := func(dbID int64) string {
		if sources != nil {
			if name, ok := sources.databases[dbID]; ok {
				return name.O
			}
		}
		return sourceDBs[dbID].name
	}

	for dbID, dbReplace := range mapping.DBReplaceMap {
		sourceName := sourceSchemaName(dbID)
		if sourceName != "" {
			dbReplace.SourceName = sourceName
			if dbReplace.Name == "" {
				dbReplace.Name = sourceName
			}
		}
<<<<<<< HEAD
		targetSchema, _, schemaRouted := router.Route(pmodel.NewCIStr(sourceName), pmodel.CIStr{})
=======
		targetSchema, _, schemaRouted := router.Route(ast.NewCIStr(sourceName), ast.CIStr{})
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
		// DBReplace.Name is persisted in PitrDBMap and marks that a schema-level
		// route owns the parent DB mapping. Exact table routes deliberately leave
		// the source parent name unchanged.
		if schemaRouted {
			dbReplace.Name = targetSchema.O
			dbReplace.SchemaRouted = true
		}
	}

	tableHistory := history.GetTableHistory()
	for parentDBID, dbReplace := range mapping.DBReplaceMap {
		for tableID, tableReplace := range dbReplace.TableMap {
			sourceDBName := sourceDBs[parentDBID].name
			sourceTableName := tableReplace.Name
			if locations, ok := tableHistory[tableID]; ok {
				latest := locations[1]
				// An unknown latest schema must remain unresolved until the base
				// map supplies its source name; never borrow an old location.
				sourceDBName = sourceDBs[latest.DbID].name
				if dbName, exists := history.GetDBNameByID(latest.DbID); exists {
					sourceDBName = dbName
				}
				sourceTableName = latest.TableName
			}
			if sources != nil {
				if object, ok := sources.tables[tableID]; ok {
					sourceDBName = object.Schema.O
					sourceTableName = object.Table.O
				} else if name, ok := sources.databases[parentDBID]; ok {
					sourceDBName = name.O
				}
			}
<<<<<<< HEAD
			targetDB, targetTable, matched := router.Route(pmodel.NewCIStr(sourceDBName), pmodel.NewCIStr(sourceTableName))
=======
			targetDB, targetTable, matched := router.Route(ast.NewCIStr(sourceDBName), ast.NewCIStr(sourceTableName))
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
			if tableReplace.SourceName == "" {
				tableReplace.SourceName = sourceTableName
			}
			if !matched {
				continue
			}
			tableReplace.Name = targetTable.O
			tableReplace.TargetDBName = targetDB.O
<<<<<<< HEAD
			if targetDB.L == pmodel.NewCIStr(dbReplace.Name).L {
=======
			if targetDB.L == ast.NewCIStr(dbReplace.Name).L {
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
				tableReplace.TargetDBID = dbReplace.DbID
				continue
			}
			// A cross-schema route can share its target with more than one
			// historical DBReplace. Leave the ID unresolved here so the mapping
			// manager can bind every same-name alias deterministically.
			tableReplace.TargetDBID = 0
		}
	}
	return nil
}

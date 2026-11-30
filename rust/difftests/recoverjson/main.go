package main

import (
	"fmt"

	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
)

func dump(version model.JobVersion, tp model.ActionType, args *model.RecoverArgs) {
	job := &model.Job{Version: version, Type: tp}
	job.FillArgs(args)
	bytes, err := job.Encode(true)
	if err != nil {
		panic(err)
	}
	decoded := &model.Job{}
	if err := decoded.Decode(bytes); err != nil {
		panic(err)
	}
	fmt.Printf("%d %s %s\n", version, tp, decoded.RawArgs)
}

func main() {
	table := &model.RecoverTableInfo{
		SchemaID:      2,
		TableInfo:     &model.TableInfo{ID: 7, Name: ast.NewCIStr("t")},
		DropJobID:     9,
		SnapshotTS:    11,
		AutoIDs:       model.AutoIDGroup{RowID: 3, IncrementID: 4, RandomID: 5},
		OldSchemaName: "test",
		OldTableName:  "t",
	}
	tableArgs := &model.RecoverArgs{RecoverInfo: &model.RecoverSchemaInfo{RecoverTableInfos: []*model.RecoverTableInfo{table}}, CheckFlag: 1}
	schemaArgs := &model.RecoverArgs{RecoverInfo: &model.RecoverSchemaInfo{
		DBInfo:              &model.DBInfo{ID: 2, Name: ast.NewCIStr("test")},
		RecoverTableInfos:   []*model.RecoverTableInfo{table},
		LoadTablesOnExecute: true,
		DropJobID:           12,
		SnapshotTS:          13,
		OldSchemaName:       ast.NewCIStr("Test"),
	}, CheckFlag: 2}
	for _, version := range []model.JobVersion{model.JobVersion1, model.JobVersion2} {
		dump(version, model.ActionRecoverTable, tableArgs)
		dump(version, model.ActionRecoverSchema, schemaArgs)
	}
}

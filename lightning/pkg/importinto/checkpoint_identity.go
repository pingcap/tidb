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

package importinto

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/importsdk"
	"github.com/pingcap/tidb/pkg/lightning/common"
	"golang.org/x/sync/errgroup"
)

type preparedTable struct {
	table      *importsdk.TableMeta
	checkpoint *TableCheckpoint
	identity   string
}

func (o *DefaultJobOrchestrator) prepareTables(ctx context.Context, tables []*importsdk.TableMeta) ([]preparedTable, error) {
	prepared := make([]preparedTable, 0, len(tables))
	for _, table := range tables {
		if err := ctx.Err(); err != nil {
			return nil, errors.Trace(err)
		}
		if len(table.DataFiles) == 0 || table.TotalSize == 0 {
			continue
		}
		prepared = append(prepared, preparedTable{table: table})
	}

	// Bound checkpoint round trips and manifest hashing while retaining input
	// order. No caller may use the results until every worker has validated them.
	eg, egCtx := errgroup.WithContext(ctx)
	workers := min(o.submitConcurrency, len(prepared))
	for worker := range workers {
		eg.Go(func() error {
			for i := worker; i < len(prepared); i += workers {
				if err := egCtx.Err(); err != nil {
					return errors.Trace(err)
				}
				table := prepared[i].table
				tableName := common.UniqueTable(table.Database, table.Table)
				cp, err := o.cpMgr.Get(egCtx, tableName)
				if err != nil {
					return errors.Annotatef(err, "get checkpoint for %s", tableName)
				}
				if err := egCtx.Err(); err != nil {
					return errors.Trace(err)
				}
				identity, err := o.importIdentity(table)
				if err != nil {
					return err
				}
				if cp != nil && cp.ImportIdentity == "" {
					return errors.Errorf("checkpoint import identity is missing for %s; this legacy checkpoint cannot be safely resumed; use a new checkpoint location after verifying existing jobs and target data", tableName)
				}
				if cp != nil && cp.ImportIdentity != identity {
					return errors.Errorf("checkpoint import identity does not match the current source, import options, or target for %s; use the original input and configuration to resume, or use a new checkpoint location after verifying existing jobs and target data", tableName)
				}
				prepared[i].checkpoint = cp
				prepared[i].identity = identity
			}
			return nil
		})
	}
	if err := eg.Wait(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, errors.Trace(err)
	}
	return prepared, nil
}

// importIdentity assumes source objects are immutable and the target is not
// recreated behind the same address/name. Only the digest is persisted: source
// URLs and resource parameters can contain credentials.
func (o *DefaultJobOrchestrator) importIdentity(table *importsdk.TableMeta) (string, error) {
	cfg := o.config
	submitter, ok := o.submitter.(*DefaultJobSubmitter)
	if !ok {
		submitter = &DefaultJobSubmitter{
			config:                        cfg,
			stripS3ExternalIDForImportSQL: cfg.TikvImporter.StripS3ExternalIDForImportSQL,
		}
	}
	options := submitter.buildImportOptions(table)
	options.GroupKey = ""
	options.Detached = false
	options.Thread = 0
	options.DiskQuota = ""
	options.MaxWriteSpeed = ""
	files := slices.Clone(table.DataFiles)
	slices.SortFunc(files, func(a, b importsdk.DataFileMeta) int {
		if c := cmp.Compare(a.Path, b.Path); c != 0 {
			return c
		}
		if c := cmp.Compare(a.Size, b.Size); c != 0 {
			return c
		}
		if c := cmp.Compare(a.Format, b.Format); c != 0 {
			return c
		}
		return cmp.Compare(a.Compression, b.Compression)
	})
	manifest := struct {
		Files                                   []importsdk.DataFileMeta
		Source, Wildcard, Schema, SchemaCharset string
		Host, User, Keyspace, Database, Table   string
		Port                                    int
		SQLMode                                 uint64
		SessionVars                             map[string]string
		Options                                 *importsdk.ImportOptions
	}{
		Files: files, Source: cfg.Mydumper.SourceDir, Wildcard: table.WildcardPath,
		Schema: table.SchemaFile, SchemaCharset: cfg.Mydumper.CharacterSet,
		// Shared SQL endpoints can route keyspace-qualified users to different targets.
		Host: cfg.TiDB.Host, Port: cfg.TiDB.Port, User: cfg.TiDB.User, Keyspace: cfg.TikvImporter.KeyspaceName,
		Database: table.Database, Table: table.Table, SQLMode: uint64(cfg.TiDB.SQLMode),
		SessionVars: cfg.TiDB.Vars, Options: options,
	}
	data, err := json.Marshal(manifest)
	if err != nil {
		return "", errors.Annotate(err, "encode checkpoint import identity")
	}
	return fmt.Sprintf("v1:%x", sha256.Sum256(data)), nil
}

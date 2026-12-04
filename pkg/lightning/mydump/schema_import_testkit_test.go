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

package mydump_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/pingcap/tidb/pkg/lightning/log"
	"github.com/pingcap/tidb/pkg/lightning/mydump"
	"github.com/pingcap/tidb/pkg/objstore"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

func TestSchemaImporterExistingObjectsSchemaCase(t *testing.T) {
	kvStore := testkit.CreateMockStore(t)
	ctx := context.Background()
	for _, dbName := range []string{"qalower", "QaMixed"} {
		for _, caseSensitive := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/case-sensitive=%t", dbName, caseSensitive), func(t *testing.T) {
				tk := testkit.NewTestKit(t, kvStore)
				tk.MustExec("CREATE DATABASE " + dbName)
				t.Cleanup(func() { tk.MustExec("DROP DATABASE " + dbName) })
				tk.MustExec("CREATE TABLE " + dbName + ".Base (id INT PRIMARY KEY)")
				tk.MustExec("INSERT INTO " + dbName + ".Base VALUES (7)")
				tk.MustExec("CREATE VIEW " + dbName + ".ExistingView AS SELECT 11 AS id")
				tk.MustExec("CREATE TABLE " + dbName + ".Conflict (id INT PRIMARY KEY)")
				tk.MustExec("INSERT INTO " + dbName + ".Conflict VALUES (13)")

				store, err := objstore.NewLocalStorage(t.TempDir())
				require.NoError(t, err)
				require.NoError(t, store.WriteFile(ctx, dbName+"-schema-create.sql", []byte("CREATE DATABASE "+dbName+";")))
				require.NoError(t, store.WriteFile(ctx, dbName+".v-schema-view.sql",
					[]byte("CREATE VIEW v AS SELECT id FROM "+dbName+".base;")))
				require.NoError(t, store.WriteFile(ctx, dbName+".existingview-schema-view.sql",
					[]byte("CREATE VIEW existingview AS SELECT 99 AS id;")))
				cfg := mydump.LoaderConfig{
					CharacterSet:     "auto",
					Filter:           []string{dbName + ".*"},
					DefaultFileRules: true,
					CaseSensitive:    caseSensitive,
				}
				loader, err := mydump.NewLoaderWithStore(ctx, cfg, store)
				require.NoError(t, err)
				require.Len(t, loader.GetDatabases(), 1)
				require.Len(t, loader.GetDatabases()[0].Views, 2)
				db := testkit.CreateMockDB(tk)
				t.Cleanup(func() { require.NoError(t, db.Close()) })
				importer := mydump.NewSchemaImporter(log.Logger{Logger: zap.NewNop()}, mysql.SQLMode(0), db, store, 1)
				require.NoError(t, importer.Run(ctx, loader.GetDatabases()))
				tk.MustQuery("SELECT id FROM " + dbName + ".v").Check(testkit.Rows("7"))
				tk.MustQuery("SELECT id FROM " + dbName + ".ExistingView").Check(testkit.Rows("11"))

				require.NoError(t, store.WriteFile(ctx, dbName+".conflict-schema-view.sql",
					[]byte("CREATE VIEW conflict AS SELECT 99 AS id;")))
				loader, err = mydump.NewLoaderWithStore(ctx, cfg, store)
				require.NoError(t, err)
				require.ErrorContains(t, importer.Run(ctx, loader.GetDatabases()),
					"downstream non-view object already exists for view")
				tk.MustQuery("SELECT id FROM " + dbName + ".Conflict").Check(testkit.Rows("13"))
			})
		}
	}
}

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

package importer

import (
	"encoding/json"
	"testing"
	"time"

	metamodel "github.com/pingcap/tidb/pkg/meta/model"
	parsermodel "github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/table/tables"
	"github.com/stretchr/testify/require"
)

func newParquetLocationTestPlan(locationID string) *Plan {
	return &Plan{
		LocationID:   locationID,
		Format:       DataFormatParquet,
		InImportInto: true,
	}
}

func TestParquetLocationSurvivesTaskMetaRoundTrip(t *testing.T) {
	// Scenario: distributed IMPORT INTO serializes Plan as JSON before parsing
	// Parquet on a worker. The test round-trips an IANA location ID, constructs
	// the worker controller, and expects the original location to be restored.
	plan := newParquetLocationTestPlan("Asia/Shanghai")
	data, err := json.Marshal(plan)
	require.NoError(t, err)
	var decoded Plan
	require.NoError(t, json.Unmarshal(data, &decoded))
	table := tables.MockTableFromMeta(&metamodel.TableInfo{Name: parsermodel.NewCIStr("t")})
	controller, err := NewLoadDataController(&decoded, table, &ASTArgs{})
	require.NoError(t, err)
	require.Equal(t, "Asia/Shanghai", controller.ParquetLocation().String())
}

func TestParquetLocationSupportsFixedOffsetsAndLegacyTasks(t *testing.T) {
	// Scenario: a fixed-offset zone must survive task metadata, while legacy
	// metadata without LocationID must keep the compatibility UTC fallback.
	table := tables.MockTableFromMeta(&metamodel.TableInfo{Name: parsermodel.NewCIStr("t")})
	controller, err := NewLoadDataController(newParquetLocationTestPlan("-06:00"), table, &ASTArgs{})
	require.NoError(t, err)
	_, offset := time.Now().In(controller.ParquetLocation()).Zone()
	require.Equal(t, -6*3600, offset)

	legacyController, err := NewLoadDataController(newParquetLocationTestPlan(""), table, &ASTArgs{})
	require.NoError(t, err)
	require.Same(t, time.UTC, legacyController.ParquetLocation())
}

func TestParquetLocationRejectsUnparsableNames(t *testing.T) {
	// Scenario: a named fixed zone such as UTC+8 cannot be reconstructed by
	// ParseTimeZone. The worker must reject it instead of silently importing
	// timestamp values in a different zone.
	table := tables.MockTableFromMeta(&metamodel.TableInfo{Name: parsermodel.NewCIStr("t")})
	controller, err := NewLoadDataController(newParquetLocationTestPlan("UTC+8"), table, &ASTArgs{})
	require.Nil(t, controller)
	require.ErrorContains(t, err, "invalid location UTC+8")
}

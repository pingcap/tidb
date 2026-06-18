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

package server

// HTTP API handlers for forwarder routing metadata.
//
// Endpoints for forwarder to build its location cache:
//   - GET /forwarder/routing-metadata       — merged atomic snapshot (Phase 1.5, preferred)
//   - GET /forwarder/tablegroup-locations   — physicalTableID → MySQL address mapping
//   - GET /forwarder/table-name-to-id      — (db, table) → table_id mapping
//   - GET /forwarder/partition-info        — partition metadata for partitioned tables
//
// All responses include a schema_version field for consistency verification.

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"strings"

	"github.com/pingcap/tidb/pkg/domain/infosync"
	"github.com/pingcap/tidb/pkg/meta/model"
	pmodel "github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"go.uber.org/zap"
)

// ─── Response types ──────────────────────────────────────────────────────────

type pkproxyCapabilities struct {
	Reroute       bool `json:"reroute"`
	PartitionInfo bool `json:"partition_info"`
}

type pkproxyLocationsResponse struct {
	SchemaVersion int64               `json:"schema_version"`
	Locations     []pkproxyLocation   `json:"locations"`
	Capabilities  pkproxyCapabilities `json:"capabilities"`
}

type pkproxyLocation struct {
	PhysicalTableID int64  `json:"physical_table_id"`
	StoreAddr       string `json:"store_addr"`
	TableGroup      string `json:"tablegroup"`
	AffinityGroup   string `json:"affinity_group"`
}

type pkproxyTableNamesResponse struct {
	SchemaVersion int64          `json:"schema_version"`
	Tables        []pkproxyTable `json:"tables"`
}

type pkproxyTable struct {
	DB            string `json:"db"`
	Table         string `json:"table"`
	TableID       int64  `json:"table_id"`
	IsPartitioned bool   `json:"is_partitioned"`
}

type pkproxyPartitionInfoResponse struct {
	SchemaVersion int64              `json:"schema_version"`
	Partitions    []pkproxyPartition `json:"partitions"`
}

type pkproxyPartition struct {
	TableID       int64    `json:"table_id"`
	PartitionType string   `json:"type"`
	Columns       []string `json:"columns"`
	Count         int      `json:"count"`
	IDs           []int64  `json:"ids"`
	// RANGE partitions only: upper bound per partition, e.g. "100", "200", "MAXVALUE".
	RangeUpperBounds []string `json:"range_upper_bounds,omitempty"`
	// LIST partitions only: each inner slice holds one partition's value set.
	ListValues [][]string `json:"list_values,omitempty"`
}

// ─── Merged response type (Phase 1.5) ───────────────────────────────────────

type pkproxyRoutingMetadataResponse struct {
	SchemaVersion int64               `json:"schema_version"`
	Locations     []pkproxyLocation   `json:"locations"`
	Tables        []pkproxyTable      `json:"tables"`
	Partitions    []pkproxyPartition  `json:"partitions"`
	Capabilities  pkproxyCapabilities `json:"capabilities"`
}

// ─── System schemas to skip ──────────────────────────────────────────────────

var systemSchemas = map[string]bool{
	"mysql":              true,
	"information_schema": true,
	"performance_schema": true,
	"sys":                true,
	"metrics_schema":     true,
}

// ─── IP whitelist middleware ─────────────────────────────────────────────────

// pkproxyIPMiddleware wraps a handler with optional IP whitelist checking.
// If ForwarderAPIAllowedIPs and legacy PkproxyAPIAllowedIPs are empty, all IPs are allowed.
func (s *Server) pkproxyIPMiddleware(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		// M13: All forwarder API endpoints are GET-only.
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		allowed := s.cfg.Status.ForwarderAPIAllowedIPs
		if len(allowed) == 0 {
			allowed = s.cfg.Status.PkproxyAPIAllowedIPs
		}
		if len(allowed) > 0 {
			host, _, err := net.SplitHostPort(r.RemoteAddr)
			if err != nil {
				http.Error(w, "invalid remote address", http.StatusForbidden)
				return
			}
			found := false
			for _, ip := range allowed {
				if ip == host {
					found = true
					break
				}
			}
			if !found {
				http.Error(w, "forbidden", http.StatusForbidden)
				return
			}
		}
		next(w, r)
	}
}

// ─── GET /forwarder/tablegroup-locations ─────────────────────────────────────

func (s *Server) handlePkproxyLocations(w http.ResponseWriter, r *http.Request) {
	if s.dom == nil {
		http.Error(w, "domain not ready", http.StatusServiceUnavailable)
		return
	}

	// NOTE: InfoSchema and the location resolver may be slightly out of sync
	// (TOCTOU). The schema_version field allows pkproxy to detect and retry
	// when versions don't match across nodes.
	is := s.dom.InfoSchema()
	if is == nil {
		http.Error(w, "infoschema not ready", http.StatusServiceUnavailable)
		return
	}

	resolver := s.dom.TableGroupLocationResolverInstance()
	if resolver == nil {
		http.Error(w, "location resolver not ready", http.StatusServiceUnavailable)
		return
	}

	// Build statusAddr → mysqlAddr mapping from all server info.
	statusToMySQL := buildStatusToMySQLMap(r.Context())

	schemaVersion := is.SchemaMetaVersion()
	tableGroups := is.AllTableGroups()

	locations := make([]pkproxyLocation, 0)
	for _, tg := range tableGroups {
		for _, ag := range tg.AffinityGroups {
			for _, pt := range ag.Tables {
				// ResolveTableLocation returns TiDB status addr (host:statusPort).
				statusAddr := resolver.ResolveTableLocation(pt.PhysicalTableID)
				// Convert to MySQL addr if possible.
				mysqlAddr := statusAddr
				if mapped, ok := statusToMySQL[statusAddr]; ok {
					mysqlAddr = mapped
				}
				locations = append(locations, pkproxyLocation{
					PhysicalTableID: pt.PhysicalTableID,
					StoreAddr:       mysqlAddr,
					TableGroup:      tg.Name.L,
					AffinityGroup:   ag.Name,
				})
			}
		}
	}

	resp := pkproxyLocationsResponse{
		SchemaVersion: schemaVersion,
		Locations:     locations,
		Capabilities:  pkproxyCapabilities{Reroute: true, PartitionInfo: true},
	}
	writeJSON(w, resp)
}

// ─── GET /forwarder/table-name-to-id ─────────────────────────────────────────

func (s *Server) handlePkproxyTableNameToID(w http.ResponseWriter, r *http.Request) {
	if s.dom == nil {
		http.Error(w, "domain not ready", http.StatusServiceUnavailable)
		return
	}

	is := s.dom.InfoSchema()
	if is == nil {
		http.Error(w, "infoschema not ready", http.StatusServiceUnavailable)
		return
	}

	schemaVersion := is.SchemaMetaVersion()
	schemas := is.AllSchemaNames()

	tables := make([]pkproxyTable, 0)
	for _, schema := range schemas {
		if systemSchemas[schema.L] {
			continue
		}
		tableInfos, err := is.SchemaTableInfos(r.Context(), schema)
		if err != nil {
			logutil.BgLogger().Warn("pkproxy: failed to get table infos",
				zap.String("schema", schema.L), zap.Error(err))
			continue
		}
		for _, ti := range tableInfos {
			isPartitioned := ti.GetPartitionInfo() != nil
			tables = append(tables, pkproxyTable{
				DB:            schema.L,
				Table:         ti.Name.L,
				TableID:       ti.ID,
				IsPartitioned: isPartitioned,
			})
		}
	}

	resp := pkproxyTableNamesResponse{
		SchemaVersion: schemaVersion,
		Tables:        tables,
	}
	writeJSON(w, resp)
}

// ─── GET /forwarder/partition-info ───────────────────────────────────────────

func (s *Server) handlePkproxyPartitionInfo(w http.ResponseWriter, r *http.Request) {
	if s.dom == nil {
		http.Error(w, "domain not ready", http.StatusServiceUnavailable)
		return
	}

	is := s.dom.InfoSchema()
	if is == nil {
		http.Error(w, "infoschema not ready", http.StatusServiceUnavailable)
		return
	}

	schemaVersion := is.SchemaMetaVersion()
	schemas := is.AllSchemaNames()

	partitions := make([]pkproxyPartition, 0)
	for _, schema := range schemas {
		if systemSchemas[schema.L] {
			continue
		}
		tableInfos, err := is.SchemaTableInfos(r.Context(), schema)
		if err != nil {
			continue
		}
		for _, ti := range tableInfos {
			if p := buildPartitionInfo(ti); p != nil {
				partitions = append(partitions, *p)
			}
		}
	}

	resp := pkproxyPartitionInfoResponse{
		SchemaVersion: schemaVersion,
		Partitions:    partitions,
	}
	writeJSON(w, resp)
}

// ─── GET /forwarder/routing-metadata (Phase 1.5 merged API) ──────────────────

func (s *Server) handlePkproxyRoutingMetadata(w http.ResponseWriter, r *http.Request) {
	if s.dom == nil {
		http.Error(w, "domain not ready", http.StatusServiceUnavailable)
		return
	}

	// Grab a single InfoSchema snapshot for atomic consistency.
	// NOTE: InfoSchema and the location resolver may be slightly out of sync
	// (TOCTOU). The schema_version field allows pkproxy to detect and retry
	// when versions don't match across nodes.
	is := s.dom.InfoSchema()
	if is == nil {
		http.Error(w, "infoschema not ready", http.StatusServiceUnavailable)
		return
	}

	resolver := s.dom.TableGroupLocationResolverInstance()
	if resolver == nil {
		http.Error(w, "location resolver not ready", http.StatusServiceUnavailable)
		return
	}

	statusToMySQL := buildStatusToMySQLMap(r.Context())
	schemaVersion := is.SchemaMetaVersion()

	// ── locations ──
	tableGroups := is.AllTableGroups()
	locations := make([]pkproxyLocation, 0)
	for _, tg := range tableGroups {
		for _, ag := range tg.AffinityGroups {
			for _, pt := range ag.Tables {
				statusAddr := resolver.ResolveTableLocation(pt.PhysicalTableID)
				mysqlAddr := statusAddr
				if mapped, ok := statusToMySQL[statusAddr]; ok {
					mysqlAddr = mapped
				}
				locations = append(locations, pkproxyLocation{
					PhysicalTableID: pt.PhysicalTableID,
					StoreAddr:       mysqlAddr,
					TableGroup:      tg.Name.L,
					AffinityGroup:   ag.Name,
				})
			}
		}
	}

	// ── tables + partitions ──
	schemas := is.AllSchemaNames()
	tables := make([]pkproxyTable, 0)
	partitions := make([]pkproxyPartition, 0)
	for _, schema := range schemas {
		if systemSchemas[schema.L] {
			continue
		}
		tableInfos, err := is.SchemaTableInfos(r.Context(), schema)
		if err != nil {
			logutil.BgLogger().Warn("pkproxy: failed to get table infos",
				zap.String("schema", schema.L), zap.Error(err))
			continue
		}
		for _, ti := range tableInfos {
			isPartitioned := ti.GetPartitionInfo() != nil
			tables = append(tables, pkproxyTable{
				DB:            schema.L,
				Table:         ti.Name.L,
				TableID:       ti.ID,
				IsPartitioned: isPartitioned,
			})
			if p := buildPartitionInfo(ti); p != nil {
				partitions = append(partitions, *p)
			}
		}
	}

	resp := pkproxyRoutingMetadataResponse{
		SchemaVersion: schemaVersion,
		Locations:     locations,
		Tables:        tables,
		Partitions:    partitions,
		Capabilities:  pkproxyCapabilities{Reroute: true, PartitionInfo: true},
	}
	writeJSON(w, resp)
}

// ─── Helpers ─────────────────────────────────────────────────────────────────

// buildPartitionInfo extracts partition metadata from a TableInfo.
// Returns nil if the table is not partitioned.
func buildPartitionInfo(ti *model.TableInfo) *pkproxyPartition {
	pi := ti.GetPartitionInfo()
	if pi == nil {
		return nil
	}
	// Extract partition column names.
	var columns []string
	if len(pi.Columns) > 0 {
		for _, col := range pi.Columns {
			columns = append(columns, col.L)
		}
	} else if pi.Expr != "" {
		// Expression-based partition (e.g. HASH(id)):
		// try to find the column name from the expression.
		columns = []string{pi.Expr}
	}
	// Collect partition definition IDs.
	ids := make([]int64, 0, len(pi.Definitions))
	for _, def := range pi.Definitions {
		ids = append(ids, def.ID)
	}
	// Phase 2: extract RANGE upper bounds and LIST value lists.
	var rangeUpperBounds []string
	var listValues [][]string
	switch pi.Type {
	case pmodel.PartitionTypeRange:
		rangeUpperBounds = make([]string, 0, len(pi.Definitions))
		for _, def := range pi.Definitions {
			if len(def.LessThan) > 0 {
				// H9: For RANGE COLUMNS with multiple columns, LessThan
				// is a slice with one element per column. Join them all.
				rangeUpperBounds = append(rangeUpperBounds, strings.Join(def.LessThan, ","))
			}
		}
	case pmodel.PartitionTypeList:
		listValues = make([][]string, 0, len(pi.Definitions))
		for _, def := range pi.Definitions {
			vals := make([]string, 0)
			for _, inVals := range def.InValues {
				for _, v := range inVals {
					vals = append(vals, v)
				}
			}
			listValues = append(listValues, vals)
		}
	}
	return &pkproxyPartition{
		TableID:          ti.ID,
		PartitionType:    pi.Type.String(),
		Columns:          columns,
		Count:            len(pi.Definitions),
		IDs:              ids,
		RangeUpperBounds: rangeUpperBounds,
		ListValues:       listValues,
	}
}

// buildStatusToMySQLMap builds a mapping from TiDB status addr ("ip:statusPort")
// to TiDB MySQL addr ("ip:mysqlPort") using infosync.GetAllServerInfo.
func buildStatusToMySQLMap(ctx context.Context) map[string]string {
	result := make(map[string]string)
	serverInfos, err := infosync.GetAllServerInfo(ctx)
	if err != nil {
		logutil.BgLogger().Warn("pkproxy: failed to get server info for addr mapping", zap.Error(err))
		return result
	}
	for _, info := range serverInfos {
		if info == nil || info.IP == "" {
			continue
		}
		statusAddr := fmt.Sprintf("%s:%d", info.IP, info.StatusPort)
		mysqlAddr := fmt.Sprintf("%s:%d", info.IP, info.Port)
		result[statusAddr] = mysqlAddr
	}
	return result
}

// writeJSON encodes the response as JSON and writes it to the ResponseWriter.
func writeJSON(w http.ResponseWriter, data any) {
	js, err := json.Marshal(data)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	// Log write errors instead of swallowing them. The headers are already sent
	// so the client cannot be told, but a log helps diagnose partial responses.
	if _, werr := w.Write(js); werr != nil {
		logutil.BgLogger().Warn("pkproxy: writeJSON: failed to write response body", zap.Error(werr))
	}
}

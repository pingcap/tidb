// Copyright 2023 PingCAP, Inc.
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

package metrics

import (
	"strconv"

	"github.com/pingcap/tidb/pkg/metrics"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/resourcegroup"
	"github.com/prometheus/client_golang/prometheus"
)

var querySQLTypes = map[string]struct{}{
	"Select":  {},
	"Insert":  {},
	"Update":  {},
	"Delete":  {},
	"Replace": {},
}

// server metrics vars
var (
	QueryTotalCountOk        []prometheus.Counter
	QueryTotalCountErr       []prometheus.Counter
	QueryTotalCountBySQLType map[byte]map[string]struct{ ok, err prometheus.Counter }

	DisconnectNormal            prometheus.Counter
	DisconnectByClientWithError prometheus.Counter
	DisconnectErrorUndetermined prometheus.Counter

	ConnIdleDurationHistogramNotInTxn prometheus.Observer
	ConnIdleDurationHistogramInTxn    prometheus.Observer

	InPacketBytes  prometheus.Counter
	OutPacketBytes prometheus.Counter
)

func init() {
	InitMetricsVars()
}

// CmdToString convert command type to string.
func CmdToString(cmd byte) string {
	switch cmd {
	case mysql.ComSleep:
		return "Sleep"
	case mysql.ComQuit:
		return "Quit"
	case mysql.ComInitDB:
		return "InitDB"
	case mysql.ComQuery:
		return "Query"
	case mysql.ComPing:
		return "Ping"
	case mysql.ComFieldList:
		return "FieldList"
	case mysql.ComStmtPrepare:
		return "StmtPrepare"
	case mysql.ComStmtExecute:
		return "StmtExecute"
	case mysql.ComStmtFetch:
		return "StmtFetch"
	case mysql.ComStmtClose:
		return "StmtClose"
	case mysql.ComStmtSendLongData:
		return "StmtSendLongData"
	case mysql.ComStmtReset:
		return "StmtReset"
	case mysql.ComSetOption:
		return "SetOption"
	}
	return strconv.Itoa(int(cmd))
}

// QuerySQLType returns the SQL type label used by the query counter.
func QuerySQLType(stmtLabel string) string {
	if _, ok := querySQLTypes[stmtLabel]; ok {
		return stmtLabel
	}
	return "Other"
}

// CachedQueryTotalCount returns the counter for the default resource group for the given SQL type, if cached.
func CachedQueryTotalCount(cmd byte, result, sqlType string) prometheus.Counter {
	if sqlType != "Other" {
		counters := QueryTotalCountBySQLType[cmd][sqlType]
		if result == "Error" {
			return counters.err
		}
		return counters.ok
	}

	counters := QueryTotalCountOk
	if result == "Error" {
		counters = QueryTotalCountErr
	}
	if int(cmd) < len(counters) {
		return counters[cmd]
	}
	return nil
}

// InitMetricsVars init server metrics vars.
func InitMetricsVars() {
	QueryTotalCountOk = []prometheus.Counter{
		mysql.ComSleep:            metrics.QueryTotalCounter.WithLabelValues("Sleep", "OK", resourcegroup.DefaultResourceGroupName, "Other"),
		mysql.ComQuit:             metrics.QueryTotalCounter.WithLabelValues("Quit", "OK", resourcegroup.DefaultResourceGroupName, "Other"),
		mysql.ComInitDB:           metrics.QueryTotalCounter.WithLabelValues("InitDB", "OK", resourcegroup.DefaultResourceGroupName, "Other"),
		mysql.ComQuery:            metrics.QueryTotalCounter.WithLabelValues("Query", "OK", resourcegroup.DefaultResourceGroupName, "Other"),
		mysql.ComPing:             metrics.QueryTotalCounter.WithLabelValues("Ping", "OK", resourcegroup.DefaultResourceGroupName, "Other"),
		mysql.ComFieldList:        metrics.QueryTotalCounter.WithLabelValues("FieldList", "OK", resourcegroup.DefaultResourceGroupName, "Other"),
		mysql.ComStmtPrepare:      metrics.QueryTotalCounter.WithLabelValues("StmtPrepare", "OK", resourcegroup.DefaultResourceGroupName, "Other"),
		mysql.ComStmtExecute:      metrics.QueryTotalCounter.WithLabelValues("StmtExecute", "OK", resourcegroup.DefaultResourceGroupName, "Other"),
		mysql.ComStmtFetch:        metrics.QueryTotalCounter.WithLabelValues("StmtFetch", "OK", resourcegroup.DefaultResourceGroupName, "Other"),
		mysql.ComStmtClose:        metrics.QueryTotalCounter.WithLabelValues("StmtClose", "OK", resourcegroup.DefaultResourceGroupName, "Other"),
		mysql.ComStmtSendLongData: metrics.QueryTotalCounter.WithLabelValues("StmtSendLongData", "OK", resourcegroup.DefaultResourceGroupName, "Other"),
		mysql.ComStmtReset:        metrics.QueryTotalCounter.WithLabelValues("StmtReset", "OK", resourcegroup.DefaultResourceGroupName, "Other"),
		mysql.ComSetOption:        metrics.QueryTotalCounter.WithLabelValues("SetOption", "OK", resourcegroup.DefaultResourceGroupName, "Other"),
	}
	QueryTotalCountErr = []prometheus.Counter{
		mysql.ComSleep:            metrics.QueryTotalCounter.WithLabelValues("Sleep", "Error", resourcegroup.DefaultResourceGroupName, "Other"),
		mysql.ComQuit:             metrics.QueryTotalCounter.WithLabelValues("Quit", "Error", resourcegroup.DefaultResourceGroupName, "Other"),
		mysql.ComInitDB:           metrics.QueryTotalCounter.WithLabelValues("InitDB", "Error", resourcegroup.DefaultResourceGroupName, "Other"),
		mysql.ComQuery:            metrics.QueryTotalCounter.WithLabelValues("Query", "Error", resourcegroup.DefaultResourceGroupName, "Other"),
		mysql.ComPing:             metrics.QueryTotalCounter.WithLabelValues("Ping", "Error", resourcegroup.DefaultResourceGroupName, "Other"),
		mysql.ComFieldList:        metrics.QueryTotalCounter.WithLabelValues("FieldList", "Error", resourcegroup.DefaultResourceGroupName, "Other"),
		mysql.ComStmtPrepare:      metrics.QueryTotalCounter.WithLabelValues("StmtPrepare", "Error", resourcegroup.DefaultResourceGroupName, "Other"),
		mysql.ComStmtExecute:      metrics.QueryTotalCounter.WithLabelValues("StmtExecute", "Error", resourcegroup.DefaultResourceGroupName, "Other"),
		mysql.ComStmtFetch:        metrics.QueryTotalCounter.WithLabelValues("StmtFetch", "Error", resourcegroup.DefaultResourceGroupName, "Other"),
		mysql.ComStmtClose:        metrics.QueryTotalCounter.WithLabelValues("StmtClose", "Error", resourcegroup.DefaultResourceGroupName, "Other"),
		mysql.ComStmtSendLongData: metrics.QueryTotalCounter.WithLabelValues("StmtSendLongData", "Error", resourcegroup.DefaultResourceGroupName, "Other"),
		mysql.ComStmtReset:        metrics.QueryTotalCounter.WithLabelValues("StmtReset", "Error", resourcegroup.DefaultResourceGroupName, "Other"),
		mysql.ComSetOption:        metrics.QueryTotalCounter.WithLabelValues("SetOption", "Error", resourcegroup.DefaultResourceGroupName, "Other"),
	}

	QueryTotalCountBySQLType = make(map[byte]map[string]struct{ ok, err prometheus.Counter })
	for _, cmd := range []byte{mysql.ComQuery, mysql.ComStmtExecute} {
		command := CmdToString(cmd)
		QueryTotalCountBySQLType[cmd] = make(map[string]struct{ ok, err prometheus.Counter }, len(querySQLTypes))
		for sqlType := range querySQLTypes {
			QueryTotalCountBySQLType[cmd][sqlType] = struct{ ok, err prometheus.Counter }{
				ok:  metrics.QueryTotalCounter.WithLabelValues(command, "OK", resourcegroup.DefaultResourceGroupName, sqlType),
				err: metrics.QueryTotalCounter.WithLabelValues(command, "Error", resourcegroup.DefaultResourceGroupName, sqlType),
			}
		}
	}

	DisconnectNormal = metrics.DisconnectionCounter.WithLabelValues(metrics.LblOK)
	DisconnectByClientWithError = metrics.DisconnectionCounter.WithLabelValues(metrics.LblError)
	DisconnectErrorUndetermined = metrics.DisconnectionCounter.WithLabelValues("undetermined")

	ConnIdleDurationHistogramNotInTxn = metrics.ConnIdleDurationHistogram.WithLabelValues("0")
	ConnIdleDurationHistogramInTxn = metrics.ConnIdleDurationHistogram.WithLabelValues("1")

	InPacketBytes = metrics.PacketIOCounter.WithLabelValues("In")
	OutPacketBytes = metrics.PacketIOCounter.WithLabelValues("Out")
}

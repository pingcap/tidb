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

package metricsutil

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/tidb/br/pkg/task"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/deploymode"
	"github.com/pingcap/tidb/pkg/config/diagnosticmode"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	domain_metrics "github.com/pingcap/tidb/pkg/domain/metrics"
	executor_metrics "github.com/pingcap/tidb/pkg/executor/metrics"
	infoschema_metrics "github.com/pingcap/tidb/pkg/infoschema/metrics"
	"github.com/pingcap/tidb/pkg/keyspace"
	"github.com/pingcap/tidb/pkg/metrics"
	metricscommon "github.com/pingcap/tidb/pkg/metrics/common"
	plannercore "github.com/pingcap/tidb/pkg/planner/core/metrics"
	server_metrics "github.com/pingcap/tidb/pkg/server/metrics"
	session_metrics "github.com/pingcap/tidb/pkg/session/metrics"
	txninfo "github.com/pingcap/tidb/pkg/session/txninfo"
	isolation_metrics "github.com/pingcap/tidb/pkg/sessiontxn/isolation/metrics"
	statscache_metrics "github.com/pingcap/tidb/pkg/statistics/handle/cache/metrics"
	statshandler_metrics "github.com/pingcap/tidb/pkg/statistics/handle/metrics"
	kvstore "github.com/pingcap/tidb/pkg/store"
	copr_metrics "github.com/pingcap/tidb/pkg/store/copr/metrics"
	unimetrics "github.com/pingcap/tidb/pkg/store/mockstore/unistore/metrics"
	ttlmetrics "github.com/pingcap/tidb/pkg/ttl/metrics"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/diagclient"
	topsqlreporter_metrics "github.com/pingcap/tidb/pkg/util/topsql/reporter/metrics"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	pd "github.com/tikv/pd/client"
	"github.com/tikv/pd/client/opt"
	"github.com/tikv/pd/client/pkg/caller"
)

var componentName = caller.Component("tidb-metrics-util")

<<<<<<< HEAD
const keyspaceIDLabel = "keyspace_id"

// RegisterMetrics registers metrics with keyspace metadata labels when available.
=======
// RegisterMetrics register metrics with const label 'keyspace_id' if keyspaceName set.
>>>>>>> 14a469ab9d4 (*: upgrade the PD client to adopt the latest refactor (#58440))
func RegisterMetrics() error {
	cfg := config.GetGlobalConfig()
	if kerneltype.IsNextGen() {
		metricscommon.SetConstLabels("keyspace_name", cfg.KeyspaceName)
	}
<<<<<<< HEAD
	return registerMetrics()
=======

	pdAddrs, _, _, err := tikvconfig.ParsePath("tikv://" + cfg.Path)
	if err != nil {
		return err
	}

	timeoutSec := time.Duration(cfg.PDClient.PDServerTimeout) * time.Second
	pdCli, err := pd.NewClient(componentName, pdAddrs, pd.SecurityOption{
		CAPath:   cfg.Security.ClusterSSLCA,
		CertPath: cfg.Security.ClusterSSLCert,
		KeyPath:  cfg.Security.ClusterSSLKey,
	}, opt.WithCustomTimeoutOption(timeoutSec))
	if err != nil {
		return err
	}
	defer pdCli.Close()

	keyspaceMeta, err := getKeyspaceMeta(pdCli, cfg.KeyspaceName)
	if err != nil {
		return err
	}

	return registerMetrics(keyspaceMeta)
>>>>>>> 14a469ab9d4 (*: upgrade the PD client to adopt the latest refactor (#58440))
}

// RegisterMetricsForBR registers metrics with keyspace metadata labels for BR.
func RegisterMetricsForBR(pdAddrs []string, tls task.TLSConfig, keyspaceName string) error {
	if keyspace.IsKeyspaceNameEmpty(keyspaceName) {
		return registerMetrics()
	}

<<<<<<< HEAD
	if kerneltype.IsNextGen() {
		metricscommon.SetConstLabels("keyspace_name", keyspaceName)
	}

	securityOpt := pd.SecurityOption{}
	if tls.IsEnabled() {
		securityOpt = tls.ToPDSecurityOption()
	}
	// Note: for NextGen, pdCli is created to init the metrics' const labels
	pdClientOptions := []opt.ClientOption{
		opt.WithCustomTimeoutOption(10 * time.Second),
		opt.WithMetricsLabels(metricscommon.GetConstLabels()),
	}
	if diagnosticmode.Enabled() {
		pdClientOptions = append(pdClientOptions, diagclient.PDClientOption())
	}
	pdCli, err := pd.NewClient(componentName, pdAddrs, securityOpt, pdClientOptions...)
=======
	timeoutSec := 10 * time.Second
	pdCli, err := pd.NewClient(componentName, pdAddrs, pd.SecurityOption{},
		opt.WithCustomTimeoutOption(timeoutSec))
>>>>>>> 14a469ab9d4 (*: upgrade the PD client to adopt the latest refactor (#58440))
	if err != nil {
		return err
	}
	defer pdCli.Close()
	keyspaceMeta, err := getKeyspaceMeta(pdCli, keyspaceName)
	if err != nil {
		return err
	}
	setKeyspaceIDConstLabel(keyspaceMeta.GetId())
	return registerMetrics()
}

func initMetrics() {
	metrics.InitMetrics()
	metrics.RegisterMetrics()

	copr_metrics.InitMetricsVars()
	domain_metrics.InitMetricsVars()
	executor_metrics.InitMetricsVars()
	infoschema_metrics.InitMetricsVars()
	isolation_metrics.InitMetricsVars()
	plannercore.InitMetricsVars()
	server_metrics.InitMetricsVars()
	session_metrics.InitMetricsVars()
	statshandler_metrics.InitMetricsVars()
	statscache_metrics.InitMetricsVars()
	topsqlreporter_metrics.InitMetricsVars()
	ttlmetrics.InitMetricsVars()
	txninfo.InitMetricsVars()

	if config.GetGlobalConfig().Store == config.StoreTypeUniStore {
		unimetrics.RegisterMetrics()
	}
}

func registerMetrics() error {
	labels := cloneConstLabels()
	maps.Copy(labels, config.GetGlobalConfig().GetKeyspaceObservabilityMetricLabels())
	if len(labels) > 0 {
		setConstLabels(labels)
	}
	initMetrics()
	initMetricsGatherer()
	return nil
}

// SetKeyspaceID labels Starter metrics after the server initializes its storage.
func SetKeyspaceID(keyspaceID uint32) {
	if gatherer := initMetricsGatherer(); gatherer != nil {
		id := fmt.Sprint(keyspaceID)
		gatherer.keyspaceID.Store(&id)
	}
}

type keyspaceGatherer struct {
	prometheus.Gatherer
	keyspaceID atomic.Pointer[string]
}

func initMetricsGatherer() *keyspaceGatherer {
	if !deploymode.IsStarter() {
		return nil
	}
	if gatherer, ok := prometheus.DefaultGatherer.(*keyspaceGatherer); ok {
		return gatherer
	}
	gatherer := &keyspaceGatherer{Gatherer: prometheus.DefaultGatherer}
	prometheus.DefaultGatherer = gatherer
	return gatherer
}

// Gather adds labels to early and third-party collectors for scraping and pushing.
// The numeric ID matches the identity used by storage codecs, so Starter metrics
// can be correlated with storage-side telemetry without resolving keyspace names.
// keyspace_name remains available as descriptive context.
func (g *keyspaceGatherer) Gather() ([]*dto.MetricFamily, error) {
	labelName, keyspaceID := keyspaceIDLabel, ""
	if id := g.keyspaceID.Load(); id != nil {
		keyspaceID = *id
	}
	families, err := g.Gatherer.Gather()
	for _, family := range families {
		for _, metric := range family.Metric {
			index, found := slices.BinarySearchFunc(metric.Label, labelName, func(pair *dto.LabelPair, name string) int {
				return strings.Compare(pair.GetName(), name)
			})
			if !found {
				// Limit capacity so insertion copies the collectors' shared label slice only once.
				metric.Label = slices.Insert(slices.Clip(metric.Label), index, &dto.LabelPair{Name: &labelName, Value: &keyspaceID})
			}
		}
	}
	return families, err
}

func cloneConstLabels() map[string]string {
	labels := maps.Clone(metricscommon.GetConstLabels())
	if labels == nil {
		labels = make(map[string]string)
	}
	return labels
}

func setKeyspaceIDConstLabel(keyspaceID uint32) {
	labels := cloneConstLabels()
	labels[keyspaceIDLabel] = fmt.Sprint(keyspaceID)
	setConstLabels(labels)
}

func setConstLabels(labels map[string]string) {
	kv := make([]string, 0, len(labels)*2)
	for k, v := range labels {
		kv = append(kv, k, v)
	}
	metricscommon.SetConstLabels(kv...)
}

func getKeyspaceMeta(pdCli pd.Client, keyspaceName string) (*keyspacepb.KeyspaceMeta, error) {
	// Load Keyspace meta with retry.
	var keyspaceMeta *keyspacepb.KeyspaceMeta
	err := util.RunWithRetry(util.DefaultMaxRetries, util.RetryInterval, func() (bool, error) {
		var errInner error
		keyspaceMeta, errInner = pdCli.LoadKeyspace(context.TODO(), keyspaceName)
		// Retry when pd not bootstrapped or if keyspace not exists.
		if kvstore.IsNotBootstrappedError(errInner) || kvstore.IsKeyspaceNotExistError(errInner) {
			return true, errInner
		}
		// Do not retry when success or encountered unexpected error.
		return false, errInner
	})
	if err != nil {
		return nil, err
	}

	return keyspaceMeta, nil
}

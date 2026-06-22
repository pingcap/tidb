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

package remote

import (
	"context"
	"encoding/json"
	"net/http"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/meta/model"
)

const spfreshBootstrapPath = "/spfresh/bootstrap"

// BootstrapReadySPFreshIndexes notifies a worker to bootstrap ready SPFresh indexes.
func BootstrapReadySPFreshIndexes(
	ctx context.Context,
	httpClient *http.Client,
	workerURL string,
	clusterID uint64,
	keyspaceID uint32,
	tbInfo *model.TableInfo,
	indexIDs []int64,
	baseSnapshotTS uint64,
) error {
	if httpClient == nil {
		return errors.New("spfresh bootstrap requires http client")
	}
	if tbInfo == nil {
		return errors.New("spfresh bootstrap requires table info")
	}
	if baseSnapshotTS == 0 {
		return errors.New("spfresh bootstrap base snapshot ts is not set")
	}

	for _, indexID := range indexIDs {
		req, err := newSPFreshBootstrapReadyIndexRequest(
			keyspaceID,
			tbInfo,
			indexID,
			baseSnapshotTS,
		)
		if err != nil {
			return err
		}
		if err := postSPFreshBootstrapReadyIndex(
			ctx,
			httpClient,
			workerURL,
			clusterID,
			&req,
		); err != nil {
			return err
		}
	}
	return nil
}

func newSPFreshBootstrapReadyIndexRequest(
	keyspaceID uint32,
	tbInfo *model.TableInfo,
	indexID int64,
	baseSnapshotTS uint64,
) (spfreshIndexRequest, error) {
	if tbInfo == nil {
		return spfreshIndexRequest{}, errors.New("table info is not set")
	}
	idxInfo := model.FindIndexInfoByID(tbInfo.Indices, indexID)
	if idxInfo == nil {
		return spfreshIndexRequest{}, errors.Errorf("index %d not found", indexID)
	}
	if !idxInfo.IsSPFreshIndex() {
		return spfreshIndexRequest{}, errors.Errorf("index %d is not a SPFresh vector index", indexID)
	}
	if len(idxInfo.Columns) != 1 {
		return spfreshIndexRequest{}, errors.Errorf("spfresh vector index should have exactly 1 column, got %d", len(idxInfo.Columns))
	}
	colOffset := idxInfo.Columns[0].Offset
	if colOffset < 0 || colOffset >= len(tbInfo.Columns) {
		return spfreshIndexRequest{}, errors.Errorf("spfresh vector index column offset out of range: %d", colOffset)
	}
	distMetric, err := spfreshDistanceMetricToAPI(idxInfo.VectorInfo.DistanceMetric)
	if err != nil {
		return spfreshIndexRequest{}, err
	}

	return spfreshIndexRequest{
		KeyspaceID:     keyspaceID,
		TableID:        tbInfo.ID,
		IndexID:        indexID,
		Dims:           idxInfo.VectorInfo.Dimension,
		DistanceMetric: distMetric,
		Seed:           0,
		VectorColumnID: tbInfo.Columns[colOffset].ID,
		BaseSnapshotTS: baseSnapshotTS,
	}, nil
}

func postSPFreshBootstrapReadyIndex(
	ctx context.Context,
	httpClient *http.Client,
	workerURL string,
	clusterID uint64,
	req *spfreshIndexRequest,
) error {
	body, err := json.Marshal(req)
	if err != nil {
		return err
	}
	headers := map[string]string{
		"Content-Type": "application/json",
	}
	return postSPFreshControlRequest(ctx, httpClient, workerURL, clusterID, spfreshBootstrapPath, body, headers, "bootstrap")
}

// Copyright 2024 PingCAP, Inc.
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

package model

import (
	"testing"

	"github.com/pingcap/tidb/pkg/parser/model"
	"github.com/stretchr/testify/require"
)

func TestSPFreshDistanceMetricAPIString(t *testing.T) {
	cases := []struct {
		metric DistanceMetric
		want   string
		ok     bool
	}{
		{metric: DistanceMetricL2, want: "l2", ok: true},
		{metric: DistanceMetricCosine, want: "cosine", ok: true},
		{metric: DistanceMetricInnerProduct, want: "inner_product", ok: true},
		{metric: DistanceMetric("unknown")},
	}
	for _, tc := range cases {
		got, ok := SPFreshDistanceMetricAPIString(tc.metric)
		require.Equal(t, tc.ok, ok)
		require.Equal(t, tc.want, got)
	}
}

func TestParseSPFreshVectorIndexParam(t *testing.T) {
	indexOptions, searchConfig, runtimeConfig, err := ParseSPFreshVectorIndexParam(
		" rot_algorithm = matrix , min_partition_size = 32 , max_partition_size = 256 , write_beam_size = 24 , search_beam_size = 64 , oversample_factor = 1.25 , read_only = true, max_fixup_workers=37,max_fixups=400,stalled_op_timeout_ms=2000,max_insert_attempts=64 ",
	)
	require.NoError(t, err)
	require.Equal(t, &SPFreshVectorIndexOptions{
		RotAlgorithm:     "matrix",
		MinPartitionSize: 32,
		MaxPartitionSize: 256,
		WriteBeamSize:    24,
	}, indexOptions)
	require.Equal(t, &SPFreshVectorSearchConfig{
		SearchBeamSize:   64,
		OversampleFactor: 1.25,
		ReadOnly:         ptr(true),
	}, searchConfig)
	require.Equal(t, SPFreshVectorRuntimeConfig{
		MaxFixupWorkers:    37,
		MaxFixups:          400,
		StalledOpTimeoutMS: 2000,
		MaxInsertAttempts:  64,
	}, runtimeConfig)

	indexOptions, searchConfig, runtimeConfig, err = ParseSPFreshVectorIndexParam("write_beam_size=24")
	require.NoError(t, err)
	require.Equal(t, &SPFreshVectorIndexOptions{WriteBeamSize: 24}, indexOptions)
	require.Nil(t, searchConfig)

	indexOptions, searchConfig, _, err = ParseSPFreshVectorIndexParam("min_partition_size=512")
	require.NoError(t, err)
	require.Equal(t, &SPFreshVectorIndexOptions{MinPartitionSize: 512}, indexOptions)
	require.Nil(t, searchConfig)

	indexOptions, searchConfig, _, err = ParseSPFreshVectorIndexParam("max_partition_size=64")
	require.NoError(t, err)
	require.Equal(t, &SPFreshVectorIndexOptions{MaxPartitionSize: 64}, indexOptions)
	require.Nil(t, searchConfig)

	indexOptions, searchConfig, _, err = ParseSPFreshVectorIndexParam("min_partition_size=16,max_partition_size=32")
	require.NoError(t, err)
	require.Equal(t, &SPFreshVectorIndexOptions{MinPartitionSize: 16, MaxPartitionSize: 32}, indexOptions)
	require.Nil(t, searchConfig)

	indexOptions, searchConfig, runtimeConfig, err = ParseSPFreshVectorIndexParam(" ")
	require.NoError(t, err)
	require.Nil(t, indexOptions)
	require.Nil(t, searchConfig)
	require.Equal(t, DefaultSPFreshVectorRuntimeConfig(), runtimeConfig)
}

func TestParseSPFreshVectorIndexParamRejectsInvalidCreateConfig(t *testing.T) {
	cases := []string{
		"rot_algorithm=bad",
		"rot_algorithm=Matrix",
		"min_partition_size=0",
		"max_partition_size=1",
		"min_partition_size=513",
		"max_partition_size=63",
		"write_beam_size=0",
		"write_beam_size=4097",
		"search_beam_size=4097",
		"min_partition_size=256,max_partition_size=32",
		"max_fixup_workers=-1",
		"max_fixups=0",
		"max_fixups=1025",
		"stalled_op_timeout_ms=3600001",
		"max_insert_attempts=0",
		"max_insert_attempts=1025",
	}
	for _, param := range cases {
		_, _, _, err := ParseSPFreshVectorIndexParam(param)
		require.Error(t, err, param)
	}
}

func TestSPFreshVectorSearchConfigClone(t *testing.T) {
	readOnly := false
	cfg := &SPFreshVectorSearchConfig{
		SearchBeamSize:   128,
		OversampleFactor: 2,
		ReadOnly:         &readOnly,
	}
	cloned := cfg.Clone()
	require.Equal(t, cfg, cloned)
	require.NotSame(t, cfg, cloned)
	require.NotSame(t, cfg.ReadOnly, cloned.ReadOnly)
}

func TestSPFreshTopKValid(t *testing.T) {
	require.False(t, SPFreshTopKValid(0))
	require.True(t, SPFreshTopKValid(1))
	require.True(t, SPFreshTopKValid(SPFreshMaxTopK))
	require.False(t, SPFreshTopKValid(SPFreshMaxTopK+1))
}

func TestSPFreshRerankCandidateBudget(t *testing.T) {
	cases := []struct {
		name               string
		topK               uint64
		cfg                *SPFreshVectorSearchConfig
		wantCountKnown     bool
		wantCandidateCount uint64
		wantValid          bool
	}{
		{
			name:      "unset_nil_uses_worker_default",
			topK:      SPFreshMaxTopK,
			wantValid: true,
		},
		{
			name:      "unset_zero_uses_worker_default",
			topK:      SPFreshMaxTopK,
			cfg:       &SPFreshVectorSearchConfig{},
			wantValid: true,
		},
		{
			name:               "configured_exact_boundary",
			topK:               SPFreshMaxTopK,
			cfg:                &SPFreshVectorSearchConfig{OversampleFactor: 1.25},
			wantCountKnown:     true,
			wantCandidateCount: SPFreshMaxRerankCandidates,
			wantValid:          true,
		},
		{
			name:               "configured_fraction_rounds_up",
			topK:               4096,
			cfg:                &SPFreshVectorSearchConfig{OversampleFactor: 2.0001},
			wantCountKnown:     true,
			wantCandidateCount: 8193,
			wantValid:          true,
		},
		{
			name:               "configured_over_boundary",
			topK:               6401,
			cfg:                &SPFreshVectorSearchConfig{OversampleFactor: 1.6},
			wantCountKnown:     true,
			wantCandidateCount: 10_242,
		},
		{
			name: "overflow",
			topK: ^uint64(0),
			cfg:  &SPFreshVectorSearchConfig{OversampleFactor: 16},
		},
		{
			name: "invalid_configured_oversample",
			topK: 1,
			cfg:  &SPFreshVectorSearchConfig{OversampleFactor: 0.5},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			candidates, ok := SPFreshRerankCandidateCount(tc.topK, tc.cfg)
			require.Equal(t, tc.wantCountKnown, ok)
			if tc.wantCountKnown {
				require.Equal(t, tc.wantCandidateCount, candidates)
			}
			require.Equal(t, tc.wantValid, SPFreshRerankCandidateBudgetValid(tc.topK, tc.cfg))
		})
	}
}

func TestSPFreshVectorIndexParamStringAndClone(t *testing.T) {
	indexOptions := &SPFreshVectorIndexOptions{
		RotAlgorithm:     "givens",
		MinPartitionSize: 32,
		MaxPartitionSize: 256,
		WriteBeamSize:    24,
	}
	searchConfig := &SPFreshVectorSearchConfig{
		SearchBeamSize:   64,
		OversampleFactor: 1.25,
		ReadOnly:         ptr(false),
	}
	runtimeConfig := SPFreshVectorRuntimeConfig{
		MaxFixupWorkers:    37,
		MaxFixups:          400,
		StalledOpTimeoutMS: 2000,
		MaxInsertAttempts:  64,
	}
	require.Equal(t,
		"rot_algorithm=givens,min_partition_size=32,max_partition_size=256,write_beam_size=24,search_beam_size=64,oversample_factor=1.25,read_only=false,max_fixup_workers=37,max_fixups=400,stalled_op_timeout_ms=2000,max_insert_attempts=64",
		FormatSPFreshVectorIndexParam(indexOptions, searchConfig, &runtimeConfig),
	)
	defaultRuntimeConfig := DefaultSPFreshVectorRuntimeConfig()
	require.Empty(t, FormatSPFreshVectorIndexParam(nil, nil, &defaultRuntimeConfig))
	cloned := indexOptions.Clone()
	require.Equal(t, indexOptions, cloned)
	require.NotSame(t, indexOptions, cloned)
}

func TestIndexInfoCloneClonesSPFreshStoredColumnIDs(t *testing.T) {
	idx := &IndexInfo{
		Name: model.NewCIStr("idx"),
		VectorInfo: &VectorIndexInfo{
			Kind:            VectorIndexKindSPFresh,
			Dimension:       3,
			DistanceMetric:  DistanceMetricCosine,
			StoredColumnIDs: []int64{123},
		},
	}

	cloned := idx.Clone()
	require.NotNil(t, cloned)
	require.NotNil(t, cloned.VectorInfo)
	require.Equal(t, idx.VectorInfo.StoredColumnIDs, cloned.VectorInfo.StoredColumnIDs)
	require.NotSame(t, &idx.VectorInfo.StoredColumnIDs[0], &cloned.VectorInfo.StoredColumnIDs[0])
}

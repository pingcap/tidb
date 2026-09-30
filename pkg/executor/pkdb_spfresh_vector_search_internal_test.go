package executor

import (
	"testing"

	"github.com/gogo/protobuf/proto"
	"github.com/pingcap/tipb/go-tipb"
	"github.com/stretchr/testify/require"
)

func TestDecodeSPFreshLegacySearchResponse(t *testing.T) {
	legacy := &spfreshLegacySearchResponse{
		Rows: []*tipb.SPFreshSearchRow{{HandleBytes: []byte("legacy")}},
		Stats: &tipb.SPFreshSearchStats{
			Ann: &tipb.SPFreshANNStats{RoughCandidates: 3},
		},
	}
	data, err := proto.Marshal(legacy)
	require.NoError(t, err)

	result, err := decodeSPFreshSearchResponse(data)
	require.NoError(t, err)
	require.Len(t, result.Rows, 1)
	require.Equal(t, []byte("legacy"), result.Rows[0].HandleBytes)
	require.Equal(t, uint64(3), result.Stats.Ann.RoughCandidates)
}

func TestDecodeSPFreshLegacySearchResponseWithoutStats(t *testing.T) {
	legacy := &spfreshLegacySearchResponse{
		Rows: []*tipb.SPFreshSearchRow{{
			HandleBytes: []byte("legacy"),
			Distance:    1.25,
		}},
	}
	data, err := proto.Marshal(legacy)
	require.NoError(t, err)

	result, err := decodeSPFreshSearchResponse(data)
	require.NoError(t, err)
	require.Len(t, result.Rows, 1)
	require.Equal(t, []byte("legacy"), result.Rows[0].HandleBytes)
	require.Equal(t, float32(1.25), result.Rows[0].Distance)
}

func TestDecodeSPFreshErrorResponse(t *testing.T) {
	data, err := proto.Marshal(&tipb.SPFreshSearchResponse{
		Result: &tipb.SPFreshSearchResponse_Error{
			Error: &tipb.Error{
				Code: int32(tipb.SPFreshErrorCode_SPFreshIndexCorruption),
				Msg:  "corrupt index",
			},
		},
	})
	require.NoError(t, err)

	result, err := decodeSPFreshSearchResponse(data)
	require.Nil(t, result)
	require.Error(t, err)
	require.Contains(t, err.Error(), "corrupt index")
}

func TestDecodeSPFreshErrorResponseWithoutMessage(t *testing.T) {
	data, err := proto.Marshal(&tipb.SPFreshSearchResponse{
		Result: &tipb.SPFreshSearchResponse_Error{
			Error: &tipb.Error{Code: int32(tipb.SPFreshErrorCode_SPFreshIndexCorruption)},
		},
	})
	require.NoError(t, err)

	result, err := decodeSPFreshSearchResponse(data)
	require.Nil(t, result)
	require.Error(t, err)
}

func TestDecodeSPFreshLegacyStatsWithoutRows(t *testing.T) {
	legacy := &spfreshLegacySearchResponse{
		Stats: &tipb.SPFreshSearchStats{SearchMicros: 12},
	}
	data, err := proto.Marshal(legacy)
	require.NoError(t, err)

	result, err := decodeSPFreshSearchResponse(data)
	require.NoError(t, err)
	require.Empty(t, result.Rows)
	require.Equal(t, uint64(12), result.Stats.SearchMicros)
}

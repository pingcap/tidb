package ddl

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/ddl/ingest"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/codec"
	"github.com/stretchr/testify/require"
)

type recordingIngestWriter struct {
	writeCount        int
	lastKey           []byte
	lastVal           []byte
	lastVectorPayload []byte
	lastStoredPayload []byte
}

var _ ingest.Writer = (*recordingIngestWriter)(nil)

func (w *recordingIngestWriter) WriteRow(_ context.Context, idxKey, idxVal []byte, handle kv.Handle) error {
	w.writeCount++
	w.lastKey = append(w.lastKey[:0], idxKey...)
	w.lastVal = append(w.lastVal[:0], idxVal...)
	return nil
}

func (w *recordingIngestWriter) WriteSPFreshBuildRecord(_ context.Context, encodedHandle, vectorPayload, storedPayload []byte) error {
	w.writeCount++
	w.lastKey = append(w.lastKey[:0], encodedHandle...)
	w.lastVectorPayload = append(w.lastVectorPayload[:0], vectorPayload...)
	w.lastStoredPayload = append(w.lastStoredPayload[:0], storedPayload...)
	return nil
}

func (*recordingIngestWriter) LockForWrite() (unlock func()) {
	return func() {}
}

func TestWriteVectorIndexRecord(t *testing.T) {
	t.Run("encode-handle-and-vector", func(t *testing.T) {
		vec, err := types.CreateVectorFloat32([]float32{1, 2, 3})
		require.NoError(t, err)
		serialized := vec.ZeroCopySerialize()
		require.Len(t, serialized, 4+3*4)

		var d types.Datum
		d.SetVectorFloat32(vec)

		w := &recordingIngestWriter{}
		vecInfo := &model.VectorIndexInfo{Dimension: 3}
		h := kv.IntHandle(42)

		err = writeVectorIndexRecord(
			context.Background(),
			w,
			vecInfo,
			[]types.Datum{d},
			h,
			time.UTC,
			&spfreshVectorRecordBuffers{},
		)
		require.NoError(t, err)
		require.Equal(t, 1, w.writeCount)
		require.Equal(t, h.Encoded(), w.lastKey)
		require.Equal(t, serialized[4:], w.lastVectorPayload)
		require.Empty(t, w.lastStoredPayload)
	})

	t.Run("null-vector-skipped", func(t *testing.T) {
		var d types.Datum
		d.SetNull()

		w := &recordingIngestWriter{}
		vecInfo := &model.VectorIndexInfo{Dimension: 3}
		h := kv.IntHandle(42)

		err := writeVectorIndexRecord(
			context.Background(),
			w,
			vecInfo,
			[]types.Datum{d},
			h,
			time.UTC,
			&spfreshVectorRecordBuffers{},
		)
		require.NoError(t, err)
		require.Equal(t, 0, w.writeCount)
	})

	t.Run("dimension-mismatch", func(t *testing.T) {
		vec, err := types.CreateVectorFloat32([]float32{1, 2, 3})
		require.NoError(t, err)

		var d types.Datum
		d.SetVectorFloat32(vec)

		w := &recordingIngestWriter{}
		vecInfo := &model.VectorIndexInfo{Dimension: 2}
		h := kv.IntHandle(42)

		err = writeVectorIndexRecord(
			context.Background(),
			w,
			vecInfo,
			[]types.Datum{d},
			h,
			time.UTC,
			&spfreshVectorRecordBuffers{},
		)
		require.ErrorContains(t, err, "vector dimension mismatch")
		require.Equal(t, 0, w.writeCount)
	})

	t.Run("invalid-index-column-count", func(t *testing.T) {
		vec, err := types.CreateVectorFloat32([]float32{1, 2, 3})
		require.NoError(t, err)
		var d types.Datum
		d.SetVectorFloat32(vec)

		w := &recordingIngestWriter{}
		vecInfo := &model.VectorIndexInfo{Dimension: 3}
		h := kv.IntHandle(42)

		err = writeVectorIndexRecord(
			context.Background(),
			w,
			vecInfo,
			[]types.Datum{d, d},
			h,
			time.UTC,
			&spfreshVectorRecordBuffers{},
		)
		require.ErrorContains(t, err, "invalid vector index columns length")
		require.Equal(t, 0, w.writeCount)
	})

	t.Run("encode-vector-and-stored-columns", func(t *testing.T) {
		vec, err := types.CreateVectorFloat32([]float32{1, 2, 3})
		require.NoError(t, err)
		var vecDatum types.Datum
		vecDatum.SetVectorFloat32(vec)

		var tenantDatum types.Datum
		tenantDatum.SetInt64(7)
		countryDatum := types.NewStringDatum("US")

		w := &recordingIngestWriter{}
		vecInfo := &model.VectorIndexInfo{
			Dimension:       3,
			StoredColumnIDs: []int64{10, 11},
		}

		storedDatums := make([]types.Datum, len(vecInfo.StoredColumnIDs)*2)
		err = writeVectorIndexRecord(
			context.Background(),
			w,
			vecInfo,
			[]types.Datum{vecDatum, tenantDatum, countryDatum},
			kv.IntHandle(42),
			time.UTC,
			&spfreshVectorRecordBuffers{storedValues: storedDatums},
		)
		require.NoError(t, err)
		require.Equal(t, vec.ZeroCopySerialize()[4:], w.lastVectorPayload)
		decoded, err := codec.Decode(w.lastStoredPayload, 4)
		require.NoError(t, err)
		require.Equal(t, int64(10), decoded[0].GetInt64())
		require.Equal(t, int64(7), decoded[1].GetInt64())
		require.Equal(t, int64(11), decoded[2].GetInt64())
		require.Equal(t, "US", decoded[3].GetString())
	})

	t.Run("timestamp-stored-column-uses-location", func(t *testing.T) {
		vec, err := types.CreateVectorFloat32([]float32{1, 2, 3})
		require.NoError(t, err)
		var vecDatum types.Datum
		vecDatum.SetVectorFloat32(vec)

		timestampDatum := types.NewTimeDatum(types.NewTime(types.FromDate(2024, 1, 2, 12, 0, 0, 0), mysql.TypeTimestamp, 0))
		loc := time.FixedZone("UTC+8", 8*60*60)

		w := &recordingIngestWriter{}
		vecInfo := &model.VectorIndexInfo{
			Dimension:       3,
			StoredColumnIDs: []int64{10},
		}

		storedDatums := make([]types.Datum, len(vecInfo.StoredColumnIDs)*2)
		err = writeVectorIndexRecord(
			context.Background(),
			w,
			vecInfo,
			[]types.Datum{vecDatum, timestampDatum},
			kv.IntHandle(42),
			loc,
			&spfreshVectorRecordBuffers{storedValues: storedDatums},
		)
		require.NoError(t, err)

		storedPayload, err := tablecodec.EncodeOldRow(loc, []types.Datum{timestampDatum}, []int64{10}, nil, nil)
		require.NoError(t, err)
		require.Equal(t, vec.ZeroCopySerialize()[4:], w.lastVectorPayload)
		require.Equal(t, storedPayload, w.lastStoredPayload)

		utcStoredPayload, err := tablecodec.EncodeOldRow(time.UTC, []types.Datum{timestampDatum}, []int64{10}, nil, nil)
		require.NoError(t, err)
		require.NotEqual(t, utcStoredPayload, w.lastStoredPayload)
	})

	t.Run("stored-payload-over-size-boundary-fails-before-write", func(t *testing.T) {
		vec, err := types.CreateVectorFloat32([]float32{1, 2, 3})
		require.NoError(t, err)
		var vecDatum types.Datum
		vecDatum.SetVectorFloat32(vec)

		rawValueBytes := spfreshMaxStoredValueBytes - 1 - 3
		valueDatum := types.NewStringDatum(strings.Repeat("x", rawValueBytes))
		encodedValue, err := codec.EncodeValue(time.UTC, nil, valueDatum)
		require.NoError(t, err)
		require.Len(t, encodedValue, spfreshMaxStoredValueBytes)

		w := &recordingIngestWriter{}
		vecInfo := &model.VectorIndexInfo{
			Dimension:       3,
			StoredColumnIDs: []int64{10, 11, 12, 13, 14},
		}

		storedDatums := make([]types.Datum, len(vecInfo.StoredColumnIDs)*2)
		err = writeVectorIndexRecord(context.Background(), w, vecInfo,
			[]types.Datum{vecDatum, valueDatum, valueDatum, valueDatum, valueDatum, valueDatum},
			kv.IntHandle(42),
			time.UTC,
			&spfreshVectorRecordBuffers{storedValues: storedDatums},
		)
		require.ErrorContains(t, err, "stored payload length")
		require.Equal(t, 0, w.writeCount)
	})
}

package ingest

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/pingcap/tidb/pkg/lightning/backend"
	"github.com/pingcap/tidb/pkg/lightning/backend/encode"
	"github.com/pingcap/tidb/pkg/meta/model"
	pmodel "github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/table/tables"
	"github.com/stretchr/testify/require"
)

type stubBackend struct {
	closeEngineErr error
	importCalls    int
	cleanupCalls   int
}

func (*stubBackend) Close() {}

func (*stubBackend) RetryImportDelay() time.Duration { return 0 }

func (*stubBackend) ShouldPostProcess() bool { return false }

func (*stubBackend) OpenEngine(context.Context, *backend.EngineConfig, uuid.UUID) error { return nil }

func (b *stubBackend) CloseEngine(context.Context, *backend.EngineConfig, uuid.UUID) error {
	return b.closeEngineErr
}

func (b *stubBackend) ImportEngine(context.Context, uuid.UUID, int64, int64) error {
	b.importCalls++
	return nil
}

func (b *stubBackend) CleanupEngine(context.Context, uuid.UUID) error {
	b.cleanupCalls++
	return nil
}

func (*stubBackend) FlushEngine(context.Context, uuid.UUID) error { return nil }

func (*stubBackend) FlushAllEngines(context.Context) error { return nil }

func (*stubBackend) ResetEngine(context.Context, uuid.UUID) error { return nil }

func (*stubBackend) LocalWriter(context.Context, *backend.LocalWriterConfig, uuid.UUID) (backend.EngineWriter, error) {
	return nil, nil
}

type stubEngineWriter struct {
	closeErr error
}

func (*stubEngineWriter) AppendRows(context.Context, []string, encode.Rows) error { return nil }

func (*stubEngineWriter) IsSynced() bool { return true }

func (w *stubEngineWriter) Close(context.Context) (backend.ChunkFlushStatus, error) {
	return nil, w.closeErr
}

func newTestEngineInfo(t *testing.T, b backend.Backend) *engineInfo {
	t.Helper()

	ctx := context.Background()
	mgr := backend.MakeEngineManager(b)
	opened, err := mgr.OpenEngine(ctx, &backend.EngineConfig{}, "test", 1)
	require.NoError(t, err)

	return newEngineInfo(ctx, 1, 2, false, &backend.EngineConfig{}, opened, opened.GetEngineUUID(), nil)
}

func TestEngineInfoImportBlockedByWriterCloseError(t *testing.T) {
	writerErr := errors.New("writer close failed")
	b := &stubBackend{}
	ei := newTestEngineInfo(t, b)
	ei.writerCache.Store(1, &stubEngineWriter{closeErr: writerErr})

	ei.Close(false)

	require.ErrorIs(t, ei.closeErr, writerErr)
	require.NotNil(t, ei.closedEngine)
	require.ErrorIs(t, ei.Import(), writerErr)
	require.Zero(t, b.importCalls)
}

func TestEngineInfoImportReturnsFirstCloseError(t *testing.T) {
	writerErr := errors.New("writer close failed")
	closeErr := errors.New("engine close failed")
	b := &stubBackend{closeEngineErr: closeErr}
	ei := newTestEngineInfo(t, b)
	ei.writerCache.Store(1, &stubEngineWriter{closeErr: writerErr})

	ei.Close(false)

	require.ErrorIs(t, ei.closeErr, writerErr)
	require.Nil(t, ei.closedEngine)
	require.ErrorIs(t, ei.Import(), writerErr)
	require.Zero(t, b.importCalls)
}

func TestRegisterCleansOpenedEnginesOnLaterValidationError(t *testing.T) {
	b := &stubBackend{}
	bc := &litBackendCtx{
		engines: make(map[int64]*engineInfo),
		memRoot: NewMemRootImpl(1 << 30),
		jobID:   1,
		backend: b,
		ctx:     context.Background(),
	}
	tbl := tables.MockTableFromMeta(&model.TableInfo{
		ID:                   10,
		Name:                 pmodel.NewCIStr("t"),
		State:                model.StatePublic,
		TableCacheStatusType: model.TableCacheStatusDisable,
		Columns: []*model.ColumnInfo{{
			ID:    100,
			Name:  pmodel.NewCIStr("v"),
			State: model.StatePublic,
		}},
		Indices: []*model.IndexInfo{
			{ID: 1, Name: pmodel.NewCIStr("idx_normal"), State: model.StatePublic},
			{
				ID:    2,
				Name:  pmodel.NewCIStr("idx_spfresh"),
				State: model.StatePublic,
				Tp:    pmodel.IndexTypeSPFresh,
				VectorInfo: &model.VectorIndexInfo{
					Kind: model.VectorIndexKindSPFresh,
				},
			},
		},
	})

	engines, err := bc.Register([]int64{1, 2}, []bool{false, false}, tbl)

	require.Nil(t, engines)
	require.ErrorContains(t, err, "SPFresh index ingest requires remote backend")
	require.Empty(t, bc.engines)
	require.Equal(t, 1, b.cleanupCalls)
}

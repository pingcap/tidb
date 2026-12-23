//go:build cgo
// +build cgo

// Copyright 2026 PingCAP, Inc.

package expression

import (
	"sync/atomic"
	"testing"
	"unsafe"

	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/stretchr/testify/require"
)

func TestLoadableFunctionSoHandleRefCount(t *testing.T) {
	ctx := createContext(t)

	soName := "test_loadable_function_ref_count.so"
	fakeHandle := unsafe.Pointer(new(byte))
	entry := &soHandleRef{handle: fakeHandle, refs: 1}

	udfSoHandleCache.mu.Lock()
	_, existed := udfSoHandleCache.handles[soName]
	inserted := false
	if !existed {
		udfSoHandleCache.handles[soName] = entry
		inserted = true
	}
	udfSoHandleCache.mu.Unlock()
	require.False(t, existed)

	origDlclose := udfDlclose
	var dlcloseCalls int64
	udfDlclose = func(handle unsafe.Pointer) {
		atomic.AddInt64(&dlcloseCalls, 1)
	}
	defer func() {
		udfDlclose = origDlclose
		if inserted {
			udfSoHandleCache.mu.Lock()
			delete(udfSoHandleCache.handles, soName)
			udfSoHandleCache.mu.Unlock()
		}
	}()

	def, err := MockLoadUDFForTest(soName, "test_udf_stateful_ref_count", types.ETInt)
	require.NoError(t, err)
	def.soHandle = entry
	def.AllowParallel = true
	require.NoError(t, ReplaceLoadableFunction(def))
	defer DropLoadableFunction(def.name)
	sig := &loadableFuncSig{
		baseBuiltinFunc: baseBuiltinFunc{
			tp: types.NewFieldType(mysql.TypeLonglong),
		},
		def: def,
	}
	defer ctx.GetSessionVars().StmtCtx.UDFCleanup()
	eval := func(fn *loadableFuncSig, want int64) {
		t.Helper()
		value, isNull, err := fn.evalInt(ctx, chunk.Row{})
		require.NoError(t, err)
		require.False(t, isNull)
		require.Equal(t, want, value)
	}
	eval(sig, 1)

	// A worker clone may initialize after reload, while the original
	// statement still pins the old library.
	worker := sig.Clone().(*loadableFuncSig)
	replacement, err := MockLoadUDFForTest("replacement.so", def.name, types.ETInt)
	require.NoError(t, err)
	require.NoError(t, ReplaceLoadableFunction(replacement))
	require.True(t, LoadableFunctionMatches(def.name, replacement.soName, types.ETInt, false))
	def.Drop() // Releasing the same registry reference twice is harmless.
	require.Equal(t, int64(0), atomic.LoadInt64(&dlcloseCalls))
	require.Equal(t, 1, entry.refs)
	eval(sig, 2)
	eval(worker, 1)
	require.Equal(t, 2, entry.refs)

	sig.cleanupRuntime()
	require.Equal(t, int64(0), atomic.LoadInt64(&dlcloseCalls))
	eval(worker, 2)
	ctx.GetSessionVars().StmtCtx.UDFCleanup()
	require.Equal(t, int64(1), atomic.LoadInt64(&dlcloseCalls))
	udfSoHandleCache.mu.Lock()
	_, ok := udfSoHandleCache.handles[soName]
	// Even reuse of the same native handle address must not revive old symbols.
	reloaded := &soHandleRef{handle: fakeHandle, refs: 1}
	udfSoHandleCache.handles[soName] = reloaded
	udfSoHandleCache.mu.Unlock()
	require.False(t, ok)
	require.ErrorIs(t, sig.initRuntime(ctx), errCantInitializeUdf)
	require.Equal(t, 1, reloaded.refs)

	failingDef, err := MockLoadUDFForTest(soName, "test_udf_init_fail", types.ETInt)
	require.NoError(t, err)
	failingDef.soHandle = reloaded
	failingSig := &loadableFuncSig{def: failingDef}
	require.ErrorIs(t, failingSig.initRuntime(ctx), errCantInitializeUdf)
	require.Equal(t, 1, reloaded.refs)
	failingDef.Drop()
	require.Equal(t, int64(2), atomic.LoadInt64(&dlcloseCalls))
}

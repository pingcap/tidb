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

package t

import (
	"context"
	"io"

	"github.com/pingcap/tidb/pkg/objstore/objectio"
)

// Storage is a test stub for storeapi.Storage.
type Storage interface {
	Open(ctx context.Context, path string) (objectio.Reader, error)
}

type readerWrapper struct {
	io.ReadSeekCloser
}

type parquetReader struct {
	r io.ReadSeeker
}

type fileMeta struct{ Rows int64 }

func (p *parquetReader) NumRows() int64      { return 0 }
func (p *parquetReader) MetaData() *fileMeta { return &fileMeta{} }
func (p *parquetReader) Close() error        { return nil }

func newParquetReader(r io.ReadSeeker) (*parquetReader, error) {
	return &parquetReader{r: r}, nil
}

type holder struct {
	r     objectio.Reader
	other *fileMeta
}

func badDirectLeak(ctx context.Context, s Storage) error {
	r, err := s.Open(ctx, "a.csv") // want `opened objectio\.Reader must be closed`
	if err != nil {
		return err
	}
	_, err = io.ReadAll(r)
	return err
}

func badDiscarded(ctx context.Context, s Storage) error {
	_, err := s.Open(ctx, "a.csv") // want `opened objectio\.Reader must be closed`
	return err
}

// Reproduces the exact #70929 bug: wrapped into a local struct, passed to parquet reader,
// neither r nor wrapper nor pr is ever closed.
func badWrappedParquetLeak(ctx context.Context, s Storage) (int64, error) {
	r, err := s.Open(ctx, "a.parquet") // want `opened objectio\.Reader must be closed`
	if err != nil {
		return 0, err
	}
	pr, err := newParquetReader(&readerWrapper{ReadSeekCloser: r})
	if err != nil {
		return 0, err
	}
	return pr.NumRows(), nil
}

func badReturnsMetadataLeak(ctx context.Context, s Storage) (*fileMeta, error) {
	r, err := s.Open(ctx, "a.parquet") // want `opened objectio\.Reader must be closed`
	if err != nil {
		return nil, err
	}
	pr, err := newParquetReader(&readerWrapper{ReadSeekCloser: r})
	if err != nil {
		return nil, err
	}
	return pr.MetaData(), nil
}

func goodDeferClose(ctx context.Context, s Storage) error {
	r, err := s.Open(ctx, "a.csv")
	if err != nil {
		return err
	}
	defer r.Close()
	_, err = io.ReadAll(r)
	return err
}

func goodDeferClosureClose(ctx context.Context, s Storage) (int64, error) {
	r, err := s.Open(ctx, "a.parquet")
	if err != nil {
		return 0, err
	}
	defer func() {
		_ = r.Close()
	}()
	pr, err := newParquetReader(&readerWrapper{ReadSeekCloser: r})
	if err != nil {
		return 0, err
	}
	return pr.NumRows(), nil
}

func mustParquetReader(r io.ReadSeeker) *parquetReader {
	return &parquetReader{r: r}
}

func goodWrapperClosedOnly(ctx context.Context, s Storage) (int64, error) {
	r, err := s.Open(ctx, "a.parquet")
	if err != nil {
		return 0, err
	}
	pr := mustParquetReader(&readerWrapper{ReadSeekCloser: r})
	defer pr.Close()
	return pr.NumRows(), nil
}

// Separate constructor-failure test where error cleanup closes r directly
// and the success path relies on pr.Close().
func goodWrapperClosedWithErrCleanup(ctx context.Context, s Storage) (int64, error) {
	r, err := s.Open(ctx, "a.parquet")
	if err != nil {
		return 0, err
	}
	pr, err := newParquetReader(&readerWrapper{ReadSeekCloser: r})
	if err != nil {
		_ = r.Close()
		return 0, err
	}
	defer pr.Close()
	return pr.NumRows(), nil
}

func goodReturnDirect(ctx context.Context, s Storage) (objectio.Reader, error) {
	return s.Open(ctx, "a.csv")
}

func goodReturnWrapped(ctx context.Context, s Storage) (*readerWrapper, error) {
	r, err := s.Open(ctx, "a.parquet")
	if err != nil {
		return nil, err
	}
	return &readerWrapper{ReadSeekCloser: r}, nil
}

func goodStoreOnReceiver(ctx context.Context, h *holder, s Storage) error {
	r, err := s.Open(ctx, "a.csv")
	if err != nil {
		return err
	}
	h.r = r
	return nil
}

func helperCloses(r objectio.Reader) error {
	defer r.Close()
	_, err := io.ReadAll(r)
	return err
}

func goodHelperCloses(ctx context.Context, s Storage) error {
	r, err := s.Open(ctx, "a.csv")
	if err != nil {
		return err
	}
	return helperCloses(r)
}

func goodNolint(ctx context.Context, s Storage) error {
	//nolint:readerclose
	r, err := s.Open(ctx, "a.csv")
	if err != nil {
		return err
	}
	_, err = io.ReadAll(r)
	return err
}

var pkgStorage Storage
var _, _ = pkgStorage.Open(context.Background(), "pkg.csv") // want `opened objectio\.Reader must be closed`

func badDeferAndGoOpen(ctx context.Context, s Storage) {
	defer s.Open(ctx, "defer.csv") // want `opened objectio\.Reader must be closed`
	go s.Open(ctx, "go.csv")       // want `opened objectio\.Reader must be closed`
}

func openTwo(ctx context.Context, s Storage) (objectio.Reader, objectio.Reader, error) {
	r1, err := s.Open(ctx, "1.csv")
	if err != nil {
		return nil, nil, err
	}
	r2, err := s.Open(ctx, "2.csv")
	if err != nil {
		_ = r1.Close()
		return nil, nil, err
	}
	return r1, r2, nil
}

func badTupleSecondLeaked(ctx context.Context, s Storage) error {
	r1, r2, err := openTwo(ctx, s) // want `opened objectio\.Reader must be closed`
	if err != nil {
		return err
	}
	defer r1.Close()
	_, err = io.ReadAll(r2)
	return err
}

func badTupleSecondDiscarded(ctx context.Context, s Storage) error {
	r1, _, err := openTwo(ctx, s) // want `opened objectio\.Reader must be closed`
	if err != nil {
		return err
	}
	defer r1.Close()
	return nil
}

func goodTupleBothForwarded(ctx context.Context, s Storage) (objectio.Reader, objectio.Reader, error) {
	return openTwo(ctx, s)
}

func goodTupleBothClosed(ctx context.Context, s Storage) error {
	r1, r2, err := openTwo(ctx, s)
	if err != nil {
		return err
	}
	defer r1.Close()
	defer r2.Close()
	return nil
}

func goodMapLookupClose(ctx context.Context, s Storage) error {
	r, err := s.Open(ctx, "m.csv")
	if err != nil {
		return err
	}
	m := map[string]objectio.Reader{"x": r}
	defer m["x"].Close()
	return nil
}

func goodMapCommaOkClose(ctx context.Context, s Storage) error {
	r, err := s.Open(ctx, "m2.csv")
	if err != nil {
		return err
	}
	m := map[string]objectio.Reader{"x": r}
	if v, ok := m["x"]; ok {
		defer v.Close()
	}
	return nil
}

func badMapWrongKeyClose(ctx context.Context, s Storage) error {
	r, err := s.Open(ctx, "m3.csv") // want `opened objectio\.Reader must be closed`
	if err != nil {
		return err
	}
	m := map[string]objectio.Reader{"x": r}
	defer m["y"].Close()
	return nil
}

func badUncalledClosure(ctx context.Context, s Storage) error {
	r, err := s.Open(ctx, "c.csv") // want `opened objectio\.Reader must be closed`
	if err != nil {
		return err
	}
	f := func() { _ = r.Close() }
	_ = f
	return nil
}

func sampleStats(_ objectio.Reader) *fileMeta {
	return &fileMeta{}
}

func badUnrelatedHelperReturn(ctx context.Context, s Storage) (*fileMeta, error) {
	r, err := s.Open(ctx, "stats.csv") // want `opened objectio\.Reader must be closed`
	if err != nil {
		return nil, err
	}
	return sampleStats(r), nil
}

func enclose(objectio.Reader) {}

func badEncloseNoOp(ctx context.Context, s Storage) error {
	r, err := s.Open(ctx, "enclose.csv") // want `opened objectio\.Reader must be closed`
	if err != nil {
		return err
	}
	enclose(r)
	return nil
}

func stash(h *holder, r objectio.Reader) {
	h.r = r
}

func badStashLocalHolder(ctx context.Context, s Storage) error {
	r, err := s.Open(ctx, "stash.csv") // want `opened objectio\.Reader must be closed`
	if err != nil {
		return err
	}
	stash(&holder{}, r)
	return nil
}

func goodStashEscapingHolder(ctx context.Context, h *holder, s Storage) error {
	r, err := s.Open(ctx, "stash2.csv")
	if err != nil {
		return err
	}
	stash(h, r)
	return nil
}

func goodStashLocalReturned(ctx context.Context, s Storage) (*holder, error) {
	r, err := s.Open(ctx, "stash3.csv")
	if err != nil {
		return nil, err
	}
	lh := &holder{}
	stash(lh, r)
	return lh, nil
}

func badLocalSliceLeak(ctx context.Context, s Storage) error {
	r, err := s.Open(ctx, "slice.csv") // want `opened objectio\.Reader must be closed`
	if err != nil {
		return err
	}
	rs := make([]objectio.Reader, 1)
	rs[0] = r
	_ = rs
	return nil
}

func goodLocalSliceReturned(ctx context.Context, s Storage) ([]objectio.Reader, error) {
	r, err := s.Open(ctx, "slice2.csv")
	if err != nil {
		return nil, err
	}
	rs := make([]objectio.Reader, 1)
	rs[0] = r
	return rs, nil
}

func goodLocalSliceClosed(ctx context.Context, s Storage) error {
	r, err := s.Open(ctx, "slice3.csv")
	if err != nil {
		return err
	}
	rs := make([]objectio.Reader, 1)
	rs[0] = r
	defer rs[0].Close()
	return nil
}

func goodCallbackSliceAndStruct(ctx context.Context, s Storage) error {
	r1, err := s.Open(ctx, "cb1.csv")
	if err != nil {
		return err
	}
	callbacks := []func(){func() { _ = r1.Close() }}
	defer callbacks[0]()

	r2, err := s.Open(ctx, "cb2.csv")
	if err != nil {
		return err
	}
	cb := struct{ fn func() }{fn: func() { _ = r2.Close() }}
	defer cb.fn()
	return nil
}

func badMapOverwrittenKey(ctx context.Context, s Storage, other objectio.Reader) error {
	r, err := s.Open(ctx, "m_overwrite.csv") // want `opened objectio\.Reader must be closed`
	if err != nil {
		return err
	}
	m := map[string]objectio.Reader{"x": r}
	m["x"] = other
	defer m["x"].Close()
	return nil
}

type customMapKey string

func goodMapInterfaceKey(ctx context.Context, s Storage) error {
	r, err := s.Open(ctx, "m_any.csv")
	if err != nil {
		return err
	}
	m := map[any]objectio.Reader{}
	m[any("x")] = r
	defer m[any("x")].Close()
	return nil
}

func badMapDistinctInterfaceKeyTypes(ctx context.Context, s Storage) error {
	r, err := s.Open(ctx, "m_any_diff.csv") // want `opened objectio\.Reader must be closed`
	if err != nil {
		return err
	}
	m := map[any]objectio.Reader{}
	m[any(customMapKey("x"))] = r
	defer m[any("x")].Close()
	return nil
}

func wrapViaStash(r objectio.Reader) *holder {
	h := &holder{}
	stash(h, r)
	return h
}

func goodWrapViaStash(ctx context.Context, s Storage) (*holder, error) {
	r, err := s.Open(ctx, "wrap_stash.csv")
	if err != nil {
		return nil, err
	}
	return wrapViaStash(r), nil
}

func identityReader(r objectio.Reader) objectio.Reader {
	return r
}

func goodIdentityAlias(ctx context.Context, s Storage) error {
	r, err := s.Open(ctx, "identity.csv")
	if err != nil {
		return err
	}
	defer r.Close()
	borrowed := identityReader(r)
	_, err = io.ReadAll(borrowed)
	return err
}

func badCallbackWrongField(ctx context.Context, s Storage) error {
	r, err := s.Open(ctx, "cb_wrong_field.csv") // want `opened objectio\.Reader must be closed`
	if err != nil {
		return err
	}
	cb := struct{ cleanup, noop func() }{
		cleanup: func() { _ = r.Close() },
		noop:    func() {},
	}
	defer cb.noop()
	return nil
}

func consumeMap(_ map[string]objectio.Reader) {}

func goodReassignedCapturedMap(ctx context.Context, s Storage, other objectio.Reader) error {
	r, err := s.Open(ctx, "map_reassigned.csv")
	if err != nil {
		return err
	}
	m := make(map[string]objectio.Reader)
	defer func() { consumeMap(m) }()
	m["x"] = r
	saved := m
	m = make(map[string]objectio.Reader)
	m["x"] = other
	defer saved["x"].Close()
	return nil
}

func badMapBranchOverwrite(ctx context.Context, s Storage, other objectio.Reader, cond bool) error {
	r, err := s.Open(ctx, "map_branch_ow.csv") // want `opened objectio\.Reader must be closed`
	if err != nil {
		return err
	}
	m := map[string]objectio.Reader{"x": r}
	if cond {
		m["x"] = other
	}
	defer m["x"].Close()
	return nil
}

func wrapOther(r objectio.Reader) *fileMeta {
	h := &holder{}
	stash(h, r)
	return h.other
}

func badWrapOtherField(ctx context.Context, s Storage) (*fileMeta, error) {
	r, err := s.Open(ctx, "wrap_other.csv") // want `opened objectio\.Reader must be closed`
	if err != nil {
		return nil, err
	}
	return wrapOther(r), nil
}

func badDirectStashOtherField(ctx context.Context, s Storage) (*fileMeta, error) {
	r, err := s.Open(ctx, "stash_other.csv") // want `opened objectio\.Reader must be closed`
	if err != nil {
		return nil, err
	}
	h := &holder{}
	stash(h, r)
	return h.other, nil
}

func goodWrapSameField(ctx context.Context, s Storage) (objectio.Reader, error) {
	r, err := s.Open(ctx, "wrap_same_field.csv")
	if err != nil {
		return nil, err
	}
	h := &holder{}
	stash(h, r)
	return h.r, nil
}

func identityPhi(r objectio.Reader, branch int) objectio.Reader {
	var out objectio.Reader
	switch branch {
	case 0:
		out = r
	case 1:
		out = nil
	default:
		out = r
	}
	return out
}

func goodIdentityPhiAlias(ctx context.Context, s Storage, branch int) error {
	r, err := s.Open(ctx, "identity_phi.csv")
	if err != nil {
		return err
	}
	defer r.Close()
	borrowed := identityPhi(r, branch)
	if borrowed != nil {
		_, err = io.ReadAll(borrowed)
	}
	return err
}

func badCopiedHolderOtherField(ctx context.Context, s Storage) (*fileMeta, error) {
	r, err := s.Open(ctx, "copied_holder.csv") // want `opened objectio\.Reader must be closed`
	if err != nil {
		return nil, err
	}
	h := holder{}
	h.r = r
	c := h
	return c.other, nil
}

type cbBox struct {
	cleanup func()
	noop    func()
}

func runCBBox(c *cbBox)      { c.cleanup() }
func runCBNoop(c *cbBox)     { c.noop() }
func runCBSlice(cs []func()) { cs[0]() }

func goodCallbackHelperContainer(ctx context.Context, s Storage) error {
	r1, err := s.Open(ctx, "cb_helper_struct.csv")
	if err != nil {
		return err
	}
	c := &cbBox{cleanup: func() { _ = r1.Close() }, noop: func() {}}
	defer runCBBox(c)

	r2, err := s.Open(ctx, "cb_helper_slice.csv")
	if err != nil {
		return err
	}
	cs := []func(){func() { _ = r2.Close() }}
	defer runCBSlice(cs)
	return nil
}

func badCallbackHelperNoop(ctx context.Context, s Storage) error {
	r, err := s.Open(ctx, "cb_helper_noop.csv") // want `opened objectio\.Reader must be closed`
	if err != nil {
		return err
	}
	c := &cbBox{cleanup: func() { _ = r.Close() }, noop: func() {}}
	defer runCBNoop(c)
	return nil
}

func badReslicedCallbackOffset(ctx context.Context, s Storage) error {
	r, err := s.Open(ctx, "cb_reslice.csv") // want `opened objectio\.Reader must be closed`
	if err != nil {
		return err
	}
	cs := make([]func(), 2)
	cs[0] = func() { _ = r.Close() }
	cs[1] = func() {}
	defer runCBSlice(cs[1:])
	return nil
}

func cbHop(c *cbBox)   { runCBBox(c) }
func cbDeep3(c *cbBox) { cbHop(c) }
func cbDeep2(c *cbBox) { cbDeep3(c) }
func cbDeep1(c *cbBox) { cbDeep2(c) }

func goodCallbackRevisitShallower(ctx context.Context, s Storage) error {
	r, err := s.Open(ctx, "cb_revisit.csv")
	if err != nil {
		return err
	}
	c := &cbBox{cleanup: func() { _ = r.Close() }}
	defer cbDeep1(c)
	defer cbHop(c)
	return nil
}

// Close is a free no-op function (not a receiver method) and must NOT suppress leaks.
func Close(_ objectio.Reader) {}

func badFreeCloseFunc(ctx context.Context, s Storage) error {
	r, err := s.Open(ctx, "free_close.csv") // want `opened objectio\.Reader must be closed`
	if err != nil {
		return err
	}
	Close(r)
	return nil
}

func badCallbackOverwritten(ctx context.Context, s Storage) error {
	r1, err := s.Open(ctx, "cb_ow_struct.csv") // want `opened objectio\.Reader must be closed`
	if err != nil {
		return err
	}
	c := struct{ fn func() }{fn: func() { _ = r1.Close() }}
	c.fn = func() {}
	defer c.fn()

	r2, err := s.Open(ctx, "cb_ow_slice.csv") // want `opened objectio\.Reader must be closed`
	if err != nil {
		return err
	}
	cs := []func(){func() { _ = r2.Close() }}
	cs[0] = func() {}
	defer cs[0]()
	return nil
}

func badMapLookupBeforeStore(ctx context.Context, s Storage, other objectio.Reader) error {
	r, err := s.Open(ctx, "map_before_store.csv") // want `opened objectio\.Reader must be closed`
	if err != nil {
		return err
	}
	m := map[string]objectio.Reader{"x": other}
	defer m["x"].Close()
	m["x"] = r
	return nil
}

func badSliceWrongIndexClose(ctx context.Context, s Storage, other objectio.Reader) error {
	r, err := s.Open(ctx, "slice_wrong_idx.csv") // want `opened objectio\.Reader must be closed`
	if err != nil {
		return err
	}
	rs := []objectio.Reader{r, other}
	defer rs[1].Close()
	return nil
}

func goodSliceRightIndexClose(ctx context.Context, s Storage, other objectio.Reader) error {
	r, err := s.Open(ctx, "slice_right_idx.csv")
	if err != nil {
		return err
	}
	rs := []objectio.Reader{r, other}
	defer rs[0].Close()
	return nil
}

func badNegativeSliceOffsetTerminates(ctx context.Context, s Storage) error {
	r, err := s.Open(ctx, "neg_slice_offset.csv") // want `opened objectio\.Reader must be closed`
	if err != nil {
		return err
	}
	rs := []objectio.Reader{r}
	offset := -1
	for len(rs) > 0 {
		rs = rs[offset:]
	}
	return nil
}

func goodCallbackPrecreatedAddr(ctx context.Context, s Storage) error {
	r1, err := s.Open(ctx, "cb_preaddr_struct.csv")
	if err != nil {
		return err
	}
	c := struct{ fn func() }{}
	p := &c.fn
	*p = func() { _ = r1.Close() }
	defer (*p)()

	r2, err := s.Open(ctx, "cb_preaddr_slice.csv")
	if err != nil {
		return err
	}
	cs := make([]func(), 1)
	ps := &cs[0]
	*ps = func() { _ = r2.Close() }
	defer (*ps)()
	return nil
}

func overwriteAndRunBox(p *cbBox) {
	p.cleanup = func() {}
	p.cleanup()
}

func badHelperOverwritesCallback(ctx context.Context, s Storage) error {
	r, err := s.Open(ctx, "cb_helper_ow.csv") // want `opened objectio\.Reader must be closed`
	if err != nil {
		return err
	}
	c := &cbBox{cleanup: func() { _ = r.Close() }}
	defer overwriteAndRunBox(c)
	return nil
}

func wrapSlicePhi(r objectio.Reader, b bool) []objectio.Reader {
	rs := []objectio.Reader{r}
	if b {
		rs = rs[:]
	}
	return rs
}

func goodWrapSlicePhi(ctx context.Context, s Storage, b bool) ([]objectio.Reader, error) {
	r, err := s.Open(ctx, "wrap_slice_phi.csv")
	if err != nil {
		return nil, err
	}
	return wrapSlicePhi(r, b), nil
}

func goodCallbackAddrPhi(ctx context.Context, s Storage, b bool) error {
	r, err := s.Open(ctx, "cb_addr_phi.csv")
	if err != nil {
		return err
	}
	c := struct{ fn func() }{fn: func() { _ = r.Close() }}
	var p *func()
	if b {
		p = &c.fn
	} else {
		p = &c.fn
	}
	defer (*p)()
	return nil
}

func ignoreCallbackPtr(_ *func()) {}

func overwriteCallbackPtr(p *func()) {
	*p = func() {}
	(*p)()
}

func callCallbackPtr(p *func()) {
	(*p)()
}

func badCallbackAddrIgnored(ctx context.Context, s Storage) error {
	r1, err := s.Open(ctx, "cb_addr_ignored.csv") // want `opened objectio\.Reader must be closed`
	if err != nil {
		return err
	}
	c1 := struct{ fn func() }{}
	p1 := &c1.fn
	*p1 = func() { _ = r1.Close() }
	ignoreCallbackPtr(p1)

	r2, err := s.Open(ctx, "cb_addr_ow_helper.csv") // want `opened objectio\.Reader must be closed`
	if err != nil {
		return err
	}
	c2 := struct{ fn func() }{}
	p2 := &c2.fn
	*p2 = func() { _ = r2.Close() }
	overwriteCallbackPtr(p2)
	return nil
}

func goodCallbackAddrCalledByHelper(ctx context.Context, s Storage) error {
	r, err := s.Open(ctx, "cb_addr_helper_ok.csv")
	if err != nil {
		return err
	}
	c := struct{ fn func() }{}
	p := &c.fn
	*p = func() { _ = r.Close() }
	defer callCallbackPtr(p)
	return nil
}

func goodCallbackAddrInStruct(ctx context.Context, s Storage) error {
	r, err := s.Open(ctx, "cb_addr_struct.csv")
	if err != nil {
		return err
	}
	c := struct{ fn func() }{fn: func() { _ = r.Close() }}
	p := struct{ addr *func() }{addr: &c.fn}
	defer (*p.addr)()
	return nil
}

func badCallbackPtrReassigned(ctx context.Context, s Storage) error {
	r, err := s.Open(ctx, "cb_ptr_reassigned.csv") // want `opened objectio\.Reader must be closed`
	if err != nil {
		return err
	}
	c := struct{ fn func() }{fn: func() { _ = r.Close() }}
	noop := func() {}
	p := &c.fn
	defer func() { _ = p }()
	p = &noop
	defer (*p)()
	return nil
}

func overwritePhiPtr(p, other *func(), b bool) {
	q := p
	if b {
		q = other
	}
	*q = func() {}
	(*q)()
}

func badCallbackHelperPhiOverwrite(ctx context.Context, s Storage, b bool) error {
	r, err := s.Open(ctx, "cb_phi_ow.csv") // want `opened objectio\.Reader must be closed`
	if err != nil {
		return err
	}
	c := struct{ fn func() }{fn: func() { _ = r.Close() }}
	noop := func() {}
	overwritePhiPtr(&c.fn, &noop, b)
	return nil
}

func identityCallbackPtr(p *func()) *func() { return p }

func goodCallbackIdentityPtrReturn(ctx context.Context, s Storage) error {
	r, err := s.Open(ctx, "cb_id_ptr_ret.csv")
	if err != nil {
		return err
	}
	c := struct{ fn func() }{fn: func() { _ = r.Close() }}
	defer (*identityCallbackPtr(&c.fn))()
	return nil
}

func replaceCallbackPtr(p *func()) { *p = func() {} }

func forwardAfterReplace(p *func()) *func() {
	replaceCallbackPtr(p)
	return p
}

func badCallbackNestedReplaceForward(ctx context.Context, s Storage) error {
	r, err := s.Open(ctx, "cb_nested_fwd.csv") // want `opened objectio\.Reader must be closed`
	if err != nil {
		return err
	}
	c := struct{ fn func() }{fn: func() { _ = r.Close() }}
	defer (*forwardAfterReplace(&c.fn))()
	return nil
}

type addrBox struct {
	addr *func()
}

func runAddrBox(p *addrBox) { (*p.addr)() }

func badCallbackAddrBoxReplacedBeforeHelper(ctx context.Context, s Storage) error {
	r, err := s.Open(ctx, "cb_addrbox_ow.csv") // want `opened objectio\.Reader must be closed`
	if err != nil {
		return err
	}
	c := struct{ fn func() }{fn: func() { _ = r.Close() }}
	p := addrBox{addr: &c.fn}
	c.fn = func() {}
	defer runAddrBox(&p)
	return nil
}

func goodCallbackAddrBoxHelper(ctx context.Context, s Storage) error {
	r, err := s.Open(ctx, "cb_addrbox_ok.csv")
	if err != nil {
		return err
	}
	c := struct{ fn func() }{fn: func() { _ = r.Close() }}
	p := addrBox{addr: &c.fn}
	defer runAddrBox(&p)
	return nil
}

func readOnlyCallbackPtr(_ *func()) {}

func forwardAfterReadOnly(p *func()) *func() {
	readOnlyCallbackPtr(p)
	return p
}

func goodCallbackReadOnlyForward(ctx context.Context, s Storage) error {
	r, err := s.Open(ctx, "cb_ro_fwd.csv")
	if err != nil {
		return err
	}
	c := struct{ fn func() }{fn: func() { _ = r.Close() }}
	defer (*forwardAfterReadOnly(&c.fn))()
	return nil
}

func overwriteAndRunAddrBox(p *addrBox) {
	*p.addr = func() {}
	(*p.addr)()
}

func badCallbackAddrBoxHelperReloadOverwrite(ctx context.Context, s Storage) error {
	r, err := s.Open(ctx, "cb_addrbox_reload_ow.csv") // want `opened objectio\.Reader must be closed`
	if err != nil {
		return err
	}
	c := struct{ fn func() }{fn: func() { _ = r.Close() }}
	p := addrBox{addr: &c.fn}
	defer overwriteAndRunAddrBox(&p)
	return nil
}

func badCallbackReplacedAfterDeferHelper(ctx context.Context, s Storage) error {
	r, err := s.Open(ctx, "cb_replaced_after_defer.csv") // want `opened objectio\.Reader must be closed`
	if err != nil {
		return err
	}
	c := struct{ fn func() }{fn: func() { _ = r.Close() }}
	p := addrBox{addr: &c.fn}
	defer runAddrBox(&p)
	c.fn = func() {}
	return nil
}

func goodDirectDeferEvalBeforeReplace(ctx context.Context, s Storage) error {
	r, err := s.Open(ctx, "cb_direct_defer_before_replace.csv")
	if err != nil {
		return err
	}
	c := struct{ fn func() }{fn: func() { _ = r.Close() }}
	p := addrBox{addr: &c.fn}
	defer (*p.addr)()
	c.fn = func() {}
	return nil
}

func badCallbackReplacedBeforePanic(ctx context.Context, s Storage) {
	r, err := s.Open(ctx, "cb_panic_replace.csv") // want `opened objectio\.Reader must be closed`
	if err != nil {
		return
	}
	c := struct{ fn func() }{fn: func() { _ = r.Close() }}
	p := addrBox{addr: &c.fn}
	defer runAddrBox(&p)
	c.fn = func() {}
	panic("boom")
}

func runSavedBeforeReassignAddrBox(p *addrBox) {
	saved := p.addr
	noop := func() {}
	p.addr = &noop
	*p.addr = func() {}
	(*saved)()
}

func goodCallbackSavedAddrBeforeSlotReassign(ctx context.Context, s Storage) error {
	r, err := s.Open(ctx, "cb_saved_before_reassign.csv")
	if err != nil {
		return err
	}
	c := struct{ fn func() }{fn: func() { _ = r.Close() }}
	p := addrBox{addr: &c.fn}
	defer runSavedBeforeReassignAddrBox(&p)
	return nil
}

func replaceViaIdentityAndForward(p *func()) *func() {
	*identityCallbackPtr(p) = func() {}
	return p
}

func badCallbackReplacedViaIdentityReturn(ctx context.Context, s Storage) error {
	r, err := s.Open(ctx, "cb_id_ret_ow.csv") // want `opened objectio\.Reader must be closed`
	if err != nil {
		return err
	}
	c := struct{ fn func() }{fn: func() { _ = r.Close() }}
	defer (*replaceViaIdentityAndForward(&c.fn))()
	return nil
}

func runSameValueSlotAssign(p *addrBox) {
	saved := p.addr
	p.addr = saved
	*p.addr = func() {}
	(*saved)()
}

func badCallbackSameValueReassign(ctx context.Context, s Storage) error {
	r, err := s.Open(ctx, "cb_same_val_reassign.csv") // want `opened objectio\.Reader must be closed`
	if err != nil {
		return err
	}
	c := struct{ fn func() }{fn: func() { _ = r.Close() }}
	p := addrBox{addr: &c.fn}
	defer runSameValueSlotAssign(&p)
	return nil
}

func unrelatedCallbackPtr(_ *func()) *func() {
	f := func() {}
	return &f
}

func forwardAfterUnrelatedWrite(p *func()) *func() {
	*unrelatedCallbackPtr(p) = func() {}
	return p
}

func goodCallbackForwardAfterUnrelatedWrite(ctx context.Context, s Storage) error {
	r, err := s.Open(ctx, "cb_unrel_write_ok.csv")
	if err != nil {
		return err
	}
	c := struct{ fn func() }{fn: func() { _ = r.Close() }}
	defer (*forwardAfterUnrelatedWrite(&c.fn))()
	return nil
}

func badCapturedClosureVarReassigned(ctx context.Context, s Storage) error {
	r, err := s.Open(ctx, "cb_captured_var_reassigned.csv") // want `opened objectio\.Reader must be closed`
	if err != nil {
		return err
	}
	f := func() { _ = r.Close() }
	_ = func() { _ = f }
	f = func() {}
	defer f()
	return nil
}

func runConditionalReassignAddrBox(p *addrBox, other bool) {
	saved := p.addr
	noop := func() {}
	next := saved
	if other {
		next = &noop
	}
	p.addr = next
	*p.addr = func() {}
	(*saved)()
}

func goodCallbackConditionalReassignAddrBox(ctx context.Context, s Storage, other bool) error {
	r, err := s.Open(ctx, "cb_cond_reassign.csv")
	if err != nil {
		return err
	}
	c := struct{ fn func() }{fn: func() { _ = r.Close() }}
	p := addrBox{addr: &c.fn}
	defer runConditionalReassignAddrBox(&p, other)
	return nil
}

type cbMethodFunc func()

func (p *cbMethodFunc) identity() *cbMethodFunc { return p }

func methodIdentityCB(p *cbMethodFunc) *cbMethodFunc {
	return p.identity()
}

func replaceViaMethodIdentityAndForward(p *cbMethodFunc) *cbMethodFunc {
	*methodIdentityCB(p) = func() {}
	return p
}

func badCallbackReplacedViaMethodIdentity(ctx context.Context, s Storage) error {
	r, err := s.Open(ctx, "cb_method_id_ow.csv") // want `opened objectio\.Reader must be closed`
	if err != nil {
		return err
	}
	c := struct{ fn cbMethodFunc }{fn: cbMethodFunc(func() { _ = r.Close() })}
	defer (*replaceViaMethodIdentityAndForward(&c.fn))()
	return nil
}

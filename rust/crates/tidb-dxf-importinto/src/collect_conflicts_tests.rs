// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! Go `pkg/dxf/importinto/collect_conflicts_internal_test.go`.

use std::collections::BTreeMap;

use tidb_datatype::Datum;
use tidb_kv::{CommonHandle, Handle, IntHandle};

use super::*;

/// Go `codecV2` of keyspace 1.
const KEYSPACE_1: &[u8] = &[b'x', 0, 0, 1];

/// Go `makeUniqueIndexKVPair`: the pair as the store of `keyspace` has it.
fn make_unique_index_kv_pair(keyspace: &[u8], index_value: i64, handle: &Handle) -> KVPair {
    let encoded_value = tidb_codec::encode_key(&[Datum::new_int(index_value)]).unwrap();
    KVPair {
        key: [keyspace, &tidb_tablecodec::table_key::encode_index_seek_key(1, 2, &encoded_value)].concat(),
        value: tidb_tablecodec::encode_handle_in_unique_index_value(handle, false),
    }
}

fn pairs(pairs: Vec<KVPair>) -> PairReceiver {
    let (tx, rx) = tidb_goruntime::chan::bounded(pairs.len());
    pairs.into_iter().for_each(|pair| tx.send(pair).unwrap());
    rx
}

fn mv_index() -> tidb_model::IndexInfo {
    tidb_model::IndexInfo { id: 2, mv_index: true, ..Default::default() }
}

/// Go `TestDispatchMVIndexKVPairs`, "channel selection".
#[test]
fn test_create_conflict_handler_channels() {
    let normal = tidb_model::IndexInfo::default();
    let mv = mv_index();
    for (name, concurrency, target_idx, need_dispatch) in [
        ("MV index", 4, Some(&mv), true),
        ("single MV index handler", 1, Some(&mv), false),
        ("normal index", 4, Some(&normal), false),
        ("data KV", 4, None, false),
    ] {
        let (_tx, pair_rx) = tidb_goruntime::chan::bounded::<KVPair>(0);
        let (handler_rxs, dispatch) = create_conflict_handler_channels(pair_rx, concurrency, target_idx);
        assert_eq!(dispatch.is_some(), need_dispatch, "{name}");
        assert_eq!(handler_rxs.len(), concurrency, "{name}");
        for rx in &handler_rxs {
            let capacity = if need_dispatch { BUFFERED_HANDLE_LIMIT.load(Ordering::Relaxed) } else { 0 };
            assert_eq!(rx.capacity(), Some(capacity), "{name}");
        }
    }
}

/// Go `TestDispatchMVIndexKVPairs`.
#[test]
fn test_dispatch_mv_index_kv_pairs() {
    let common = tidb_codec::encode_key(&[Datum::new_string_datum("common-handle")]).unwrap();
    let handles: [Handle; 3] =
        [IntHandle::new(1).into(), IntHandle::new(2).into(), CommonHandle::new(common).unwrap().into()];
    for keyspace in [&[][..], KEYSPACE_1] {
        let mut input = Vec::new();
        for (i, handle) in handles.iter().enumerate() {
            input.push(make_unique_index_kv_pair(keyspace, i as i64 * 2 + 1, handle));
            input.push(make_unique_index_kv_pair(keyspace, i as i64 * 2 + 2, handle));
        }
        const HANDLER_COUNT: usize = 4;
        let (txs, rxs): (Vec<_>, Vec<_>) =
            (0..HANDLER_COUNT).map(|_| tidb_goruntime::chan::bounded(handles.len() * 2)).unzip();
        dispatch_mv_index_kv_pairs(&Context::background(), keyspace, &pairs(input), txs, 1).unwrap();

        let mut routes = BTreeMap::<Vec<u8>, Vec<usize>>::new();
        for (handler_idx, rx) in rxs.iter().enumerate() {
            for pair in rx {
                // The handlers get the keys as the store has them.
                let key = pair.key.strip_prefix(keyspace).unwrap();
                let handle = tidb_tablecodec::decode_index_handle(key, &pair.value, 1).unwrap().unwrap();
                routes.entry(handle.encoded().to_vec()).or_default().push(handler_idx);
            }
        }
        assert_eq!(routes.len(), handles.len());
        for handle in &handles {
            let encoded = handle.encoded().to_vec();
            let expected = crc32fast::hash(&encoded) as usize % HANDLER_COUNT;
            assert_eq!(routes[&encoded], [expected, expected], "{keyspace:?}");
        }
    }
}

/// Go `TestDispatchMVIndexKVPairsErrorsAndCancellation`.
#[test]
fn test_dispatch_mv_index_kv_pairs_errors_and_cancellation() {
    let dispatch = |ctx: &Context, keyspace: &[u8], input: &PairReceiver| {
        let (tx, rx) = tidb_goruntime::chan::bounded::<KVPair>(1);
        let error = dispatch_mv_index_kv_pairs(ctx, keyspace, input, vec![tx], 1).unwrap_err();
        assert_eq!(rx.try_recv().unwrap_err(), tidb_goruntime::chan::TryRecvError::Disconnected);
        error
    };
    // "decode key error"
    let input = pairs(vec![KVPair { key: b"key".to_vec(), value: Vec::new() }]);
    dispatch(&Context::background(), KEYSPACE_1, &input);
    // "decode index handle error"
    let mut pair = make_unique_index_kv_pair(&[], 1, &IntHandle::new(1).into());
    pair.key = tidb_tablecodec::table_key::encode_index_seek_key(1, 2, &[0xff]);
    dispatch(&Context::background(), &[], &pairs(vec![pair]));
    // "canceled context"
    let (ctx, cancel) = Context::with_cancel(&Context::background());
    cancel.cancel();
    let (_open, input) = tidb_goruntime::chan::bounded::<KVPair>(0);
    assert_eq!(dispatch(&ctx, &[], &input).to_string(), "context canceled");
    // "canceled while sending": the only handler's buffer is full.
    let (ctx, cancel) = Context::with_cancel(&Context::background());
    let input = pairs((0..3).map(|i| make_unique_index_kv_pair(&[], i, &IntHandle::new(1).into())).collect());
    let (tx, rx) = tidb_goruntime::chan::bounded::<KVPair>(1);
    let sender = std::thread::spawn({
        let input = input.clone();
        move || dispatch_mv_index_kv_pairs(&ctx, &[], &input, vec![tx], 1)
    });
    while input.len() > 1 {
        std::thread::yield_now();
    }
    cancel.cancel();
    assert_eq!(sender.join().unwrap().unwrap_err().to_string(), "context canceled");
    assert_eq!(rx.iter().count(), 1);
}

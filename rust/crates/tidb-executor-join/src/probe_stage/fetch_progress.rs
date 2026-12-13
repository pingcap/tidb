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

use super::*;
use crate::HashJoinCtxV2;
use std::sync::mpsc;
use std::time::Duration;
use tidb_datatype::{FieldType, FieldTypeCode};
use tidb_expr::{column::Column, schema::Schema};
use tidb_goruntime::{chan, proc};

const STACK: usize = 2 * 1024 * 1024;

struct WaitingSource {
    meta: ExecutorMeta,
    started: chan::Sender<()>,
    lock: mpsc::Receiver<()>,
    released: Arc<AtomicBool>,
}

impl Executor for WaitingSource {
    fn open(&mut self) -> Result<(), ExecError> {
        Ok(())
    }

    fn next(&mut self, chunk: &mut Chunk) -> Result<(), ExecError> {
        chunk.reset();
        self.started.send(()).unwrap();
        // The timeout breaks the deadlock when close holds the worker.
        let ok = self.lock.recv_timeout(Duration::from_secs(3)).is_ok();
        self.released.store(ok, Ordering::Release);
        Ok(())
    }

    fn close(&mut self) -> Result<(), ExecError> {
        Ok(())
    }
    fn schema(&self) -> &Schema {
        self.meta.schema()
    }
    fn ret_field_types(&self) -> &[FieldType] {
        self.meta.ret_field_types()
    }
    fn init_cap(&self) -> usize {
        self.meta.init_cap()
    }
    fn max_chunk_size(&self) -> usize {
        self.meta.max_chunk_size()
    }
    fn new_chunk(&self) -> Chunk {
        self.meta.new_chunk()
    }
}

#[test]
fn fetch_progress_during_close() {
    proc::spawn(STACK, || {
        let meta = || {
            let col = Column::new(1, FieldType::new(FieldTypeCode::LongLong));
            ExecutorMeta::new(Schema::new(vec![col]), 1, 32, 32)
        };
        let (started, fetching) = chan::bounded(1);
        let (release, lock) = mpsc::channel();
        let released = Arc::new(AtomicBool::new(false));
        let mut source: Option<Box<dyn Executor>> = Some(Box::new(WaitingSource {
            meta: meta(),
            started,
            lock,
            released: Arc::clone(&released),
        }));
        let mut build = HashJoinV2Exec::new(
            HashJoinCtxV2::new(1, JoinType::LeftOuter, true),
            &[0],
            &[false],
        );
        // The build finished with empty partitions. A left outer join still
        // has to fetch its preserved probe side.
        build.hash_table_context.hash_table = crate::hash_table_v2::HashTableV2::new_for_test(
            vec![crate::join_row_table::RowTable::default(); build.ctx.partition_number],
        );
        let memory = StatementMemory::default();
        let killed = memory.sql_killer().get_kill_event_chan();
        // No worker needs to consume a chunk. Only the fetcher remains busy.
        let mut stage =
            ProbeStage::new(&mut source, &meta(), &build, memory, |_, _, _| {}).unwrap();
        assert!(source.is_none());
        let (worker_id, chunk) = stage.resources.pop_front().unwrap();
        let request = FetchRequest {
            worker_id,
            chunk,
            required_rows: 1,
        };
        assert!(stage.request_fetch(request, &killed).unwrap());
        fetching.recv().unwrap();

        // Close must let the lock holder run on the same SQL worker.
        let commit = proc::spawn_local(STACK, move || release.send(()).is_ok()).unwrap();
        stage.close().unwrap();
        assert!(
            released.load(Ordering::Acquire),
            "the fetcher wait blocked the commit"
        );
        assert!(commit.join().unwrap());
        stage.close().unwrap();
        assert!(stage.take_source().is_some());
        assert!(stage.take_source().is_none());
    })
    .unwrap()
    .join()
    .unwrap();
}

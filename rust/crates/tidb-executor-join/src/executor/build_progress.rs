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
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::time::Duration;
use tidb_expr::column::Column;
use tidb_exprctx::NoColumns;
use tidb_goruntime::proc;

const STACK: usize = 2 * 1024 * 1024;

enum Input {
    Probe(mpsc::Receiver<()>),
    Build(mpsc::Sender<()>, mpsc::Receiver<()>, Arc<AtomicBool>),
}

struct Child {
    meta: ExecutorMeta,
    input: Input,
}

impl Executor for Child {
    fn open(&mut self) -> Result<(), ExecError> {
        Ok(())
    }

    fn next(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
        req.reset();
        match &self.input {
            Input::Probe(started) => {
                // Both children now run on goroutine threads. Report the
                // error only once the build is waiting for the commit.
                started.recv_timeout(Duration::from_secs(3)).expect("the build started");
                Err(ExecError::internal("probe failed"))
            }
            Input::Build(started, rx, released) => {
                started.send(()).expect("the probe is waiting");
                // The timeout breaks the deadlock on the blocking implementation.
                let ok = rx.recv_timeout(Duration::from_secs(3)).is_ok();
                released.store(ok, Ordering::Release);
                Err(ExecError::internal("build failed"))
            }
        }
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
fn build_progress_on_probe_error() {
    proc::spawn(STACK, || {
        let key = FieldType::new(FieldTypeCode::LongLong);
        let meta =
            |id| ExecutorMeta::new(Schema::new(vec![Column::new(id, key.clone())]), id, 32, 32);
        let (started, ready) = mpsc::channel();
        let (tx, rx) = mpsc::channel();
        let released = Arc::new(AtomicBool::new(false));
        let plan = HashJoinV2Plan {
            concurrency: 2,
            join_type: JoinType::Inner,
            right_as_build_side: true,
            build_key_indices: vec![0],
            probe_key_indices: vec![0],
            build_key_types: vec![key.clone()],
            probe_key_types: vec![key.clone()],
            l_used: vec![0],
            r_used: vec![],
            l_used_in_other_condition: vec![],
            r_used_in_other_condition: vec![],
            build_filter: vec![],
            probe_filter: vec![],
            other_condition: vec![],
            vectorized: true,
        };
        let mut join = HashJoinV2Exec::new(
            meta(3),
            plan,
            Box::new(Child {
                meta: meta(1),
                input: Input::Probe(ready),
            }),
            Box::new(Child {
                meta: meta(2),
                input: Input::Build(started, rx, Arc::clone(&released)),
            }),
            NoColumns,
            StatementMemory::default(),
        );
        join.open().unwrap();
        let mut output = join.new_chunk();
        let error = join.next(&mut output).unwrap_err();
        // Only this session runs on the local scheduler. Its Close must
        // let a commit on the same worker run while waiting for the build.
        let commit = proc::spawn_local(STACK, move || tx.send(()).is_ok()).unwrap();
        join.close().unwrap();
        assert!(commit.join().unwrap());
        assert!(matches!(error, ExecError::Internal(s) if s == "probe failed"));
        assert!(
            released.load(Ordering::Acquire),
            "the build wait blocked the commit"
        );
    })
    .unwrap()
    .join()
    .unwrap();
}

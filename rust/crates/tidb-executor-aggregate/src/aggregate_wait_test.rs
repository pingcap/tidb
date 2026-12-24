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

// The fetcher cannot produce its third chunk until another connection scheduled
// on the very same SQL worker runs. A blocking final receive stalls both.
#[test]
fn hash_agg_wait_releases_sql_worker() {
    use std::sync::mpsc;
    use std::time::Duration;
    use tidb_goruntime::proc;
    struct Gate(Box<dyn Executor>, Option<mpsc::Receiver<()>>, usize);
    impl Executor for Gate {
        fn open(&mut self) -> Result<(), ExecError> {
            self.0.open()
        }
        fn next(&mut self, chunk: &mut Chunk) -> Result<(), ExecError> {
            // The caller fetches the first two chunks. Only then does
            // the fetcher run on its own and the SQL worker await output.
            self.2 += 1;
            if self.2 == 3 {
                let rx = self.1.take().unwrap();
                rx.recv_timeout(Duration::from_secs(3))
                    .map_err(|_| ExecError::internal("sibling session could not run"))?;
            }
            self.0.next(chunk)
        }
        fn close(&mut self) -> Result<(), ExecError> {
            self.0.close()
        }
        fn schema(&self) -> &Schema {
            self.0.schema()
        }
        fn ret_field_types(&self) -> &[FieldType] {
            self.0.ret_field_types()
        }
        fn init_cap(&self) -> usize {
            self.0.init_cap()
        }
        fn max_chunk_size(&self) -> usize {
            self.0.max_chunk_size()
        }
        fn new_chunk(&self) -> Chunk {
            self.0.new_chunk()
        }
    }
    let (done, result) = mpsc::channel();
    proc::spawn(2 * 1024 * 1024, move || {
        let memory =
            tidb_variable::mem_quota::StatementMemory::new(-1, tidb_vardef::OomAction::Log, 0);
        let mut exec = build_hash_agg_executor(KeyValueRows::generate(3, 1, 1), memory);
        let (tx, rx) = mpsc::channel();
        exec.child = Some(Box::new(Gate(exec.child.take().unwrap(), Some(rx), 0)));
        exec.open().unwrap();
        let mut chunk = exec.new_chunk();
        let sibling = proc::spawn_local(256 * 1024, move || {
            let _ = tx.send(());
        })
        .unwrap();
        let first = exec.next(&mut chunk).map(|_| chunk.num_rows());
        exec.close().unwrap();
        sibling.join().unwrap();
        done.send(first).unwrap();
    })
    .unwrap();
    assert_eq!(
        result
            .recv_timeout(Duration::from_secs(10))
            .unwrap()
            .unwrap(),
        1
    );
}

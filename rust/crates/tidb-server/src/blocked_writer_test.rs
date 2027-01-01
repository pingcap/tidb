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

/// A stalled client holds the writer's stream lock. A KILL checkpoint
/// must still be able to probe it. Bound the wait even on a regression.
#[test]
fn a_probe_beside_a_blocked_writer_answers_without_waiting() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{mpsc, Arc};

    let (reader, client) = connection();
    let mut stream = reader.stream.clone();
    let reader = SharedReadConn::new(reader);
    let probe = reader.liveness();
    let written = Arc::new(AtomicUsize::new(0));
    let progress = Arc::clone(&written);
    let writer = tidb_goruntime::proc::spawn(4 << 20, move || {
        let chunk = vec![0_u8; 64 << 10];
        while stream.write_all(&chunk).is_ok() {
            progress.fetch_add(chunk.len(), Ordering::SeqCst);
        }
    })
    .unwrap();
    let mut seen = 0;
    tidb_goruntime::testify::eventuallyf(|| {
        std::thread::sleep(Duration::from_millis(100));
        let now = written.load(Ordering::SeqCst);
        let stalled = now > 0 && now == seen;
        seen = now;
        stalled
    }, Duration::from_secs(5), Duration::from_millis(1), "writer to fill the socket");
    let (release, stop) = mpsc::channel();
    let watchdog = std::thread::spawn(move || {
        let _ = stop.recv_timeout(Duration::from_secs(2));
        drop(client);
    });
    let asked = Instant::now();
    let alive = probe.is_alive();
    let elapsed = asked.elapsed();
    let _ = release.send(());
    watchdog.join().unwrap();
    writer.join().unwrap();
    assert!(elapsed < Duration::from_millis(500), "the probe waited {elapsed:?}");
    assert!(alive, "a blocked writer is no end of stream");
    drop(reader);
    assert!(!probe.is_alive());
}

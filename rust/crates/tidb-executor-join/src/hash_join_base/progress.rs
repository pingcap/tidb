// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.

//! Both hash joins now use HashJoinRun for progress and shutdown.
use super::*;
use tidb_goruntime::proc;

const STACK: usize = 2 * 1024 * 1024;

#[test]
fn probe_wait_allows_commit_and_rejects_late_results() {
    proc::spawn(STACK, || {
        let (worker, run) = HashJoinRun::new(1, 1);
        let sender = worker.clone();
        let (release, wait) = std::sync::mpsc::channel();
        let producer = std::thread::spawn(move || {
            let released = wait.recv_timeout(Duration::from_secs(3)).is_ok();
            sender.send_error(ExecError::internal("probe failure"));
            released
        });
        let commit = proc::spawn_local(STACK, move || release.send(()).is_ok()).unwrap();
        let mut output = Chunk::new(&[], 1, 1);
        let error = run.next(&mut output).unwrap_err();
        assert!(matches!(error, ExecError::Internal(msg) if msg == "probe failure"));
        assert!(producer.join().unwrap(), "the consumer blocked the commit");
        assert!(commit.join().unwrap());
        assert!(worker.finished.load(Ordering::SeqCst));
        run.close(&mut [None, None]);
        assert!(worker.join_result_ch.send(Err(ExecError::internal("late"))).is_err());
    })
    .unwrap()
    .join()
    .unwrap();
}

#[test]
fn close_releases_a_sender_on_a_full_queue() {
    proc::spawn(STACK, || {
        let (worker, run) = HashJoinRun::new(1, 1);
        // One buffered result per worker plus one.
        worker.send_error(ExecError::internal("first"));
        worker.send_error(ExecError::internal("second"));
        let done = added(&run.waiter_wg);
        let (ready, started) = bounded(0);
        let sender = proc::spawn_local(STACK, move || {
            let _done = done;
            ready.send(()).unwrap();
            matches!(
                worker.join_result_ch.send_timeout(Err(ExecError::internal("third")), Duration::from_secs(3)),
                Err(tidb_goruntime::chan::SendTimeoutError::Disconnected(_))
            ) && worker.close_ch.recv().is_err()
        })
        .unwrap();
        started.recv().unwrap();
        run.close(&mut [None, None]);
        assert!(sender.join().unwrap());
    })
    .unwrap()
    .join()
    .unwrap();
}

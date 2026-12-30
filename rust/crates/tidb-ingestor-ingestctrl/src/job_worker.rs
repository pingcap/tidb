// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! Go `pkg/ingestor/ingestctrl/job_worker.go`.
use crate::{
    Error, Result,
    region_job::{
        ImportClient, JobStage, RegionJob, TiKVWriteResult, get_next_stage_on_ingest_error, short_error,
    },
};
use std::sync::Arc;
use std::time::Duration;
use tidb_br::logutil;
use tidb_gocontext::{Context, CtxError};
use tidb_log::Field;
use tidb_proto::metapb;
use tidb_resourcemanager_pool_workerpool::Worker;

/// Go `regionJobBaseWorker`: runs region jobs through its write, ingest and
/// regeneration hooks.
#[derive(Clone)]
pub struct RegionJobBaseWorker {
    /// Go `ctx`.
    pub ctx: Context,
    /// Go `writeFn`.
    pub write_fn: Arc<dyn Fn(&Context, &RegionJob) -> Result<TiKVWriteResult> + Send + Sync>,
    /// Go `ingestFn`.
    pub ingest_fn: Arc<dyn Fn(&Context, &mut RegionJob) -> Result<()> + Send + Sync>,
    /// Go `preRunJobFn`.
    pub pre_run_job_fn: Arc<dyn Fn(&Context, &RegionJob) -> Result<()> + Send + Sync>,
    /// Go `afterRunJobFn`: called after the job is executed, success or not.
    pub after_run_job_fn: Option<Arc<dyn Fn(&[metapb::Peer]) + Send + Sync>>,
    /// Go `regenerateJobsFn`: if the region info is stale, new jobs are
    /// generated based on the old job.
    pub regenerate_jobs_fn: Arc<dyn Fn(&Context, &RegionJob) -> Result<Vec<RegionJob>> + Send + Sync>,
}

impl Worker<RegionJob, RegionJob, Error> for RegionJobBaseWorker {
    /// Go `regionJobBaseWorker.HandleTask`. A job not sent on, after a
    /// cancellation, an error or a panic, is done when it drops.
    fn handle_task(&mut self, job: RegionJob, send: &mut dyn FnMut(RegionJob)) -> Result<()> {
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            tidb_failpoint::inject("github.com/pingcap/tidb/pkg/ingestor/ingestctrl/injectPanicForRegionJob", |_| {});
            self.process(job, send)
        }))
        .unwrap_or_else(|panic| {
            tidb_util::misc::recover("regionJob", "regionJob", panic);
            Err(Error::Other("region job worker panic".into()))
        })
    }

    /// Go `regionJobBaseWorker.Close`.
    fn close(&mut self) -> Result<()> {
        Ok(())
    }
}

impl RegionJobBaseWorker {
    /// Go `regionJobBaseWorker.process`.
    fn process(&self, mut job: RegionJob, send: &mut dyn FnMut(RegionJob)) -> Result<()> {
        let peers = job.region.as_ref().map_or_else(Vec::new, |r| r.region.peers.clone());
        tidb_failpoint::inject_call(
            "github.com/pingcap/tidb/pkg/ingestor/ingestctrl/beforeExecuteRegionJob",
            &mut self.ctx.clone(),
        );
        let working = tidb_metrics::globalsort::GLOBAL_SORT_INGEST_WORKER_CNT.with_label_values(&["execute job"]);
        working.inc();
        let result = self.run_job(&mut job);
        working.dec();
        if let Some(after) = &self.after_run_job_fn {
            after(&peers);
        }
        let jobs = if job.stage == JobStage::NeedRescan {
            // Don't need to put the job back to retry when it fails, because
            // regenerateJobsFn has done the retry internally.
            let mut jobs = (self.regenerate_jobs_fn)(&self.ctx, &job)?;
            // 1 "needRescan" job becomes len(jobs) "regionScanned" jobs, all of
            // which are ref'd before any is sent.
            for new_job in &mut jobs {
                new_job.job_ref = job.job_ref.as_ref().map(crate::region_job::JobRef::acquire);
                new_job.last_retryable_error = job.last_retryable_error.clone();
            }
            jobs
        } else {
            vec![job]
        };
        for job in jobs {
            if self.ctx.err().is_none() {
                send(job);
            }
        }
        result
    }

    /// Go `regionJobBaseWorker.runJob`: tries to convert the job to the
    /// ingested stage. A retryable error leaves the job in the stage that
    /// says what to do with it; any other is returned.
    pub fn run_job(&self, job: &mut RegionJob) -> Result<()> {
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ingestor/ingestctrl/mockRunJobSucceed").is_some() {
            job.convert_stage_to(JobStage::RegionScanned);
            return Ok(());
        }
        (self.pre_run_job_fn)(&self.ctx, job)?;
        loop {
            // the job might in wrote stage if it comes from retry
            if job.stage == JobStage::RegionScanned && !self.write(job)? {
                return Ok(());
            }
            // if the job is empty, it might go to ingested stage directly.
            if job.stage == JobStage::Wrote && !self.ingest(job)? {
                return Ok(());
            }
            // if the stage is not ingested, it means some error happened, the job should
            // be sent back to caller to retry later, else we handle remaining data.
            if job.stage != JobStage::Ingested {
                return Ok(());
            }
            let Some(remaining) = job.write_result.as_mut().and_then(|r| r.remaining_start_key.take()) else {
                return Ok(());
            };
            // partially write and ingest, update the job key range and continue
            job.key_range.start = remaining;
            job.convert_stage_to(JobStage::RegionScanned);
        }
    }

    /// The write step of Go `runJob`: whether the job goes on.
    fn write(&self, job: &mut RegionJob) -> Result<bool> {
        // if the region has no leader, such as when PD leader fail-over, and
        // hasn't got the region heartbeat, the scanned regions might not
        // contain the leader info. it's meaningless to write in this case.
        // here we check store ID, not the nilness of leader Peer, as PD will
        // return an empty Peer if no leader instead of nil.
        let region = job.region.as_ref().expect("a scanned region job has its region");
        if region.leader.map_or(0, |peer| peer.store_id) == 0 {
            let error = tidb_ingestor_errdef::ERR_NO_LEADER.gen_with_stack_by_args(&[(region.region.id as i64).into()]);
            job.last_retryable_error = Some(Error::Ingest(error));
            job.convert_stage_to(JobStage::NeedRescan);
            return Ok(false);
        }
        match self.write_with_timeout(job) {
            Ok(written) if written.empty_job => job.convert_stage_to(JobStage::Ingested),
            Ok(written) => {
                job.write_result = Some(written);
                job.convert_stage_to(JobStage::Wrote);
            }
            Err(error) => {
                if !is_retryable_import_tikv_error(&error) {
                    return Err(error);
                }
                let text = error.to_string();
                tidb_metrics::ddl::RETRYABLE_ERROR_COUNT.with_label_values(&[&text]).inc();
                // currently only one case will restart write
                job.convert_stage_to(if text.contains("RequestTooNew") {
                    // TiKV hasn't synced the newest region info with PD, it's ok to
                    // rewrite without rescan.
                    JobStage::RegionScanned
                } else {
                    JobStage::NeedRescan
                });
                tidb_log::warn(
                    "meet retryable error when writing to TiKV",
                    &[short_error(&error), Field::string("job stage", job.stage.to_string())],
                );
                job.last_retryable_error = Some(error);
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// The ingest step of Go `runJob`: whether the job goes on.
    fn ingest(&self, job: &mut RegionJob) -> Result<bool> {
        let Err(error) = (self.ingest_fn)(&self.ctx, job) else {
            job.convert_stage_to(JobStage::Ingested);
            return Ok(true);
        };
        if !is_retryable_import_tikv_error(&error) {
            return Err(error);
        }
        tidb_metrics::ddl::RETRYABLE_ERROR_COUNT.with_label_values(&[&error.to_string()]).inc();
        job.convert_stage_to(get_next_stage_on_ingest_error(&error));
        if let Error::IngestRegion { region, .. } = &error {
            job.region = Some(region.clone());
        }
        let mut fields = vec![short_error(&error), Field::string("job stage", job.stage.to_string())];
        // Go `RegionInfo.ToZapFields`: skipped without a region.
        fields.extend(job.region.as_ref().map(|region| logutil::region(&region.region)));
        fields.push(logutil::key("start", &job.key_range.start));
        fields.push(logutil::key("end", &job.key_range.end));
        tidb_log::warn("meet retryable error when ingesting, will handle the job later", &fields);
        job.last_retryable_error = Some(error);
        Ok(false)
    }

    /// Go `regionJobBaseWorker.writeWithTimeout`: if the write takes too long,
    /// it fails with `ErrWriteTooSlow` and the caller retries the whole job
    /// instead of being stuck forever.
    fn write_with_timeout(&self, job: &RegionJob) -> Result<TiKVWriteResult> {
        let mut timeout = Duration::from_secs(15 * 60);
        tidb_failpoint::inject("github.com/pingcap/tidb/pkg/ingestor/ingestctrl/shortWaitNTimeout", |val| {
            timeout = Duration::from_millis(val.int().max(0) as u64);
        });
        let (ctx, cancel) = Context::with_timeout(&self.ctx, timeout);
        let written = (self.write_fn)(&ctx, job);
        cancel.cancel();
        written.map_err(|error| {
            let timed_out = matches!(tidb_terror::root_cause(&error).downcast_ref(), Some(CtxError::DeadlineExceeded));
            if timed_out && self.ctx.err().is_none() {
                tidb_log::info("experiencing a wait timeout while writing to TiKV", &[]);
                return Error::Source(Arc::new(tidb_lightning_common::WriteTooSlow));
            }
            error
        })
    }
}

/// Go `blkStoreRegionJobWorker.preRunJob`: every store of the job's region has
/// room, when the stores do not check it themselves.
pub(crate) fn pre_run_job(client: &dyn ImportClient, check_tikv_space: bool, ctx: &Context, job: &RegionJob) -> Result<()> {
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ingestor/ingestctrl/WriteToTiKVNotEnoughDiskSpace").is_some() {
        return Err(Error::Ingest(tidb_ingestor_errdef::ERR_KV_DISK_FULL.gen_with_stack("the remaining storage capacity of TiKV is less than 10%; please increase the storage capacity of TiKV and try again")));
    }
    if check_tikv_space {
        let region = job.region.as_ref().expect("a region job has its region");
        for peer in &region.region.peers {
            match client.store_info(ctx, peer.store_id) {
                Ok(store) => crate::local::check_disk_avail(&store)?,
                Err(error) => {
                    tidb_log::warn("failed to get StoreInfo from pd http api", &[tidb_logutil::zap_error(&error)]);
                }
            }
        }
    }
    Ok(())
}

/// Go `regionJobBaseWorker.isRetryableImportTiKVError`, including EOF on restart.
pub fn is_retryable_import_tikv_error(error: &(dyn std::error::Error + 'static)) -> bool {
    if tidb_terror::root_cause(error)
        .downcast_ref::<std::io::Error>()
        .is_some_and(|e| e.kind() == std::io::ErrorKind::UnexpectedEof)
    {
        return true;
    }
    tidb_lightning_common::is_retryable_error(error)
}

#[cfg(test)]
mod tests {
    use tidb_gocontext::GoContext as _;
    use super::*;
    use crate::region_job::RegionInfo;
    use tidb_ingestor_engineapi::Range;
    use tidb_ingestor_errdef::*;
    /// Go `TestRegionJobBaseWorker region fixture`.
    fn region() -> RegionInfo {
        RegionInfo {
            region: metapb::Region {
                id: 1,
                peers: vec![metapb::Peer {
                    store_id: 1,
                    ..Default::default()
                }],
                ..Default::default()
            },
            leader: Some(metapb::Peer {
                store_id: 1,
                ..Default::default()
            }),
            ..Default::default()
        }
    }
    /// A job of `[start, end)` in that region.
    fn job(start: &[u8], end: &[u8]) -> RegionJob {
        RegionJob::new(region(), None, Range { start: start.to_vec(), end: end.to_vec() }, 0, 0, None)
    }
    /// Go `TestRegionJobBaseWorker`: success, no leader, empty job,
    /// nonretryable error, rewrite, replacement region, rescan and preflight failure.
    #[test]
    fn test_region_job_base_worker() {
        for case in 0..8 {
            let write = move |_: &Context, _: &RegionJob| {
                Ok(TiKVWriteResult {
                    empty_job: case == 2,
                    ..Default::default()
                })
            };
            let ingest = move |_: &Context, _: &mut RegionJob| match case {
                3 => Err(Error::Ingest(ERR_KV_DISK_FULL.clone())),
                4 => Err(Error::Ingest(ERR_KV_INGEST_FAILED.clone())),
                5 => Err(Error::IngestRegion {
                    error: ERR_KV_EPOCH_NOT_MATCH.clone(),
                    region: RegionInfo {
                        region: metapb::Region {
                            id: 123,
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                }),
                6 => Err(Error::Ingest(ERR_KV_NOT_LEADER.clone())),
                _ => Ok(()),
            };
            let working = || tidb_metrics::globalsort::GLOBAL_SORT_INGEST_WORKER_CNT.with_label_values(&["execute job"]).get();
            let pre = move |_: &Context, _: &RegionJob| {
                assert_eq!(working(), 1.0);
                if case == 7 {
                    Err(Error::Other(
                        "the remaining storage capacity of TiKV is less than 10%".into(),
                    ))
                } else {
                    Ok(())
                }
            };
            let regen =
                |_: &Context, old: &RegionJob| Ok((0..3).map(|_| job(&old.key_range.start, &old.key_range.end)).collect());
            let mut worker = RegionJobBaseWorker {
                ctx: Context::background(),
                write_fn: Arc::new(write),
                ingest_fn: Arc::new(ingest),
                pre_run_job_fn: Arc::new(pre),
                after_run_job_fn: None,
                regenerate_jobs_fn: Arc::new(regen),
            };
            let mut job = job(b"a", b"z");
            if case == 1 {
                job.region.as_mut().unwrap().leader = None;
            }
            let mut output = Vec::new();
            let result = worker.handle_task(job, &mut |job| output.push(job));
            assert_eq!(working(), 0.0);
            assert_eq!(result.is_err(), case == 3 || case == 7);
            assert_eq!(output.len(), if case == 1 || case == 6 { 3 } else { 1 });
            match case {
                0 | 2 => assert_eq!(output[0].stage, JobStage::Ingested),
                1 => assert!(
                    ERR_NO_LEADER.equal(
                        output[0]
                            .last_retryable_error
                            .as_ref()
                            .map(|e| e as &dyn std::error::Error)
                    )
                ),
                3 => {
                    assert_eq!(output[0].stage, JobStage::Wrote);
                    assert!(output[0].last_retryable_error.is_none());
                }
                4 => assert_eq!(output[0].stage, JobStage::RegionScanned),
                5 => {
                    assert_eq!(output[0].stage, JobStage::RegionScanned);
                    assert_eq!(output[0].region.as_ref().unwrap().region.id, 123);
                }
                6 => assert!(
                    ERR_KV_NOT_LEADER.equal(
                        output[0]
                            .last_retryable_error
                            .as_ref()
                            .map(|e| e as &dyn std::error::Error)
                    )
                ),
                _ => {}
            }
        }
    }
    /// Go `TestIsRetryableTiKVWriteError`.
    #[test]
    fn test_is_retryable_tikv_write_error() {
        let eof = std::io::Error::from(std::io::ErrorKind::UnexpectedEof);
        assert!(is_retryable_import_tikv_error(&eof));
        assert!(is_retryable_import_tikv_error(&Error::Source(
            std::sync::Arc::new(eof)
        )));
        assert!(!is_retryable_import_tikv_error(&Error::Ingest(
            ERR_KV_DISK_FULL.clone()
        )));
    }
    /// Go `TestRegionJobResetRetryCounter`: a rescan creates fresh retry counters,
    /// while an already-exhausted old job may still succeed without another retry.
    #[test]
    fn test_region_job_reset_retry_counter() {
        let write = |_: &Context, _: &RegionJob| Ok(TiKVWriteResult::default());
        let ingest = |_: &Context, job: &mut RegionJob| {
            if job.key_range.start == b"c" && job.retry_count == 30 {
                Err(Error::Ingest(ERR_KV_NOT_LEADER.clone()))
            } else {
                Ok(())
            }
        };
        let pre = |_: &Context, _: &RegionJob| Ok(());
        let regen = |_: &Context, old: &RegionJob| Ok(vec![job(&old.key_range.start, &old.key_range.end)]);
        let mut worker = RegionJobBaseWorker {
            ctx: Context::background(),
            write_fn: Arc::new(write),
            ingest_fn: Arc::new(ingest),
            pre_run_job_fn: Arc::new(pre),
            after_run_job_fn: None,
            regenerate_jobs_fn: Arc::new(regen),
        };
        for (start, end, rescan) in [
            (b"c".as_slice(), b"c2".as_slice(), true),
            (b"c2".as_slice(), b"d".as_slice(), false),
        ] {
            let mut job = job(start, end);
            job.retry_count = 30;
            let mut jobs = Vec::new();
            worker.handle_task(job, &mut |job| jobs.push(job)).unwrap();
            assert_eq!(jobs.len(), 1);
            let job = jobs.pop().unwrap();
            if rescan {
                assert_eq!(job.retry_count, 0);
                assert!(
                    ERR_KV_NOT_LEADER.equal(
                        job.last_retryable_error
                            .as_ref()
                            .map(|e| e as &dyn std::error::Error)
                    )
                );
                worker.handle_task(job, &mut |job| jobs.push(job)).unwrap();
                assert_eq!(jobs[0].stage, JobStage::Ingested);
            } else {
                assert_eq!(job.stage, JobStage::Ingested);
            }
        }
    }
    /// Go `TestWorkerPoolWithErrors`: normal completion, drainer/generator errors,
    /// and recovered worker panic all release every job reference.
    #[test]
    fn test_worker_pool_with_errors() {
        use crate::region_job::{JobTracker, recovered_error};
        use tidb_driver_error::panic_recovery::ErrorGroupWithRecover;
        use tidb_resourcemanager_pool_workerpool::WorkerPool;
        use tidb_resourcemanager_poolmanager::Channel;
        for case in 0..4 {
            let path = if case == 3 {
                "github.com/pingcap/tidb/pkg/ingestor/ingestctrl/injectPanicForRegionJob"
            } else {
                "github.com/pingcap/tidb/pkg/ingestor/ingestctrl/mockRunJobSucceed"
            };
            let _failpoint =
                tidb_failpoint::enable_for_test(path, if case == 3 { "panic" } else { "return" });
            let (group, ctx) = ErrorGroupWithRecover::with_ctx(&Context::background(), recovered_error);
            let worker = RegionJobBaseWorker {
                ctx: ctx.clone(),
                write_fn: Arc::new(|_, _| panic!("failpoint must bypass writes")),
                ingest_fn: Arc::new(|_, _| Ok(())),
                pre_run_job_fn: Arc::new(|_, _| Ok(())),
                after_run_job_fn: None,
                regenerate_jobs_fn: Arc::new(|_, _| Ok(vec![])),
            };
            let (jobs, results) = (Channel::bounded(0), Channel::bounded(0));
            let pool = WorkerPool::<RegionJob, RegionJob, Error>::new(
                "TestWorkerPoolWithErrors".to_owned(),
                tidb_resourcemanager_util::Component::DistTask,
                4,
                move || Some(Box::new(worker.clone()) as _),
                Vec::new(),
            );
            pool.set_task_receiver(jobs.clone());
            pool.set_result_sender(results.clone());
            let wctx = tidb_resourcemanager_pool_workerpool::Context::with_parent_receiver(ctx.done());
            pool.start(Arc::clone(&wctx));
            let tracker = JobTracker::default();
            let (sender, completed) = (jobs.sender().unwrap(), results.receiver());
            tidb_goruntime::thread::scope(|scope| {
                scope.spawn(|| {
                    group.run(|| {
                        for index in 0.. {
                            tidb_goruntime::select! {
                                recv(ctx.done()) -> _ => break,
                                recv(completed) -> job => if job.is_err() { break; }
                            }
                            if case == 1 && index == 2 {
                                return Err(Error::Other("drainer error".into()));
                            }
                        }
                        Ok(())
                    });
                });
                scope.spawn(|| {
                    group.run(|| {
                        tidb_goruntime::select! {
                            recv(wctx.cancelled()) -> _ => {},
                            recv(ctx.done()) -> _ => {},
                        }
                        pool.release();
                        wctx.operator_error().map_or(Ok(()), Err)
                    });
                });
                group.run(|| {
                    for index in 0..4 {
                        let mut job = job(&[], &[]);
                        job.job_ref = Some(tracker.acquire());
                        tidb_goruntime::select! { recv(ctx.done()) -> _ => break,send(sender,job) -> _ => {} }
                        if case == 2 && index == 2 {
                            return Err(Error::Other("generator error".into()));
                        }
                    }
                    tracker.wait(&ctx);
                    wctx.cancel();
                    Ok(())
                });
            });
            let error = group.wait().err().map(|error| error.to_string());
            let expected =
                [None, Some("drainer error"), Some("generator error"), Some("region job worker panic")][case];
            assert_eq!(error.as_deref(), expected);
            tracker.wait(&Context::background());
        }
    }
}

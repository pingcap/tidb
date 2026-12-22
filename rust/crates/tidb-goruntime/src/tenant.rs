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

//! Tenants of the goroutine scheduler and the CPU each one used.
//!
//! A node serving several keyspaces runs every tenant's goroutines on the
//! same workers. Each goroutine carries a tenant slot ([`crate::proc::set_tenant`],
//! inherited by the goroutines it starts); this module is the process table
//! of slots (keyspace to slot, with a weight and counters) and the CPU
//! ledger.
//!
//! The ledger: a worker adds each poll's wall time ([`crate::proc::nanotime`]
//! before and after the resume) to its own per-tenant table. Sysmon already
//! reads every worker thread's CPU clock each period; it splits that
//! period's CPU over the tenants polled in it by their share of the polled
//! wall time, and what no poll covers (the scheduler itself, its idle
//! spinning, the socket polls and the transport tasks of
//! [`crate::proc::spawn_io`], whose connections serve every tenant) is
//! unattributed. A goroutine suspended on a wait (a TiKV reply) is not
//! polled, so it is charged nothing while it waits. Threads shared by every
//! tenant ([`crate::proc::background_runtime`]'s) are counted on their own
//! ([`track_shared_thread`]) and charged to no tenant.
//!
//! A node serving one keyspace never sets a tenant: everything is slot
//! [`UNTAGGED`], and nothing is scheduled differently.

// The table's locks are std's, as the scheduler's own are: held briefly,
// never across a suspend, and taken by sysmon and thread exits too.
#![allow(clippy::disallowed_types)]

use std::sync::atomic::{AtomicBool, AtomicU16, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex};

/// A tenant's slot in the process table.
pub type TenantSlot = u16;

/// Work for no tenant in particular: the process itself, a connection
/// before it knows its keyspace, and every goroutine of a node serving one
/// keyspace.
pub const UNTAGGED: TenantSlot = 0;

/// Slots in the table, [`UNTAGGED`] included. A keyspace registered past
/// this is counted as [`UNTAGGED`].
pub const MAX_TENANTS: usize = 1024;

/// One row of the process table.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Tenant {
    /// Its slot.
    pub slot: TenantSlot,
    /// The keyspace's name (empty for [`UNTAGGED`]).
    pub name: Arc<str>,
    /// The keyspace's ID, once a registration named it.
    pub keyspace_id: Option<u32>,
    /// Its weight for a share of the workers (1 until set).
    pub weight: u32,
    /// CPU its goroutines used on the workers, in nanoseconds.
    pub cpu_ns: u64,
    /// SQL CPU request units its resource-group controller reported for it,
    /// in milli-RU ([`add_reported_ru`]).
    pub reported_milli_ru: u64,
}

/// Keyspace name to slot.
type SlotByName = std::collections::HashMap<Arc<str>, TenantSlot>;
/// Each slot's keyspace name and ID (index = slot).
type Keyspaces = Vec<(Arc<str>, Option<u32>)>;

struct Table {
    by_keyspace: Mutex<(SlotByName, Keyspaces)>,
    /// Slots in use, [`UNTAGGED`] included (read without the lock).
    len: AtomicUsize,
    weight: Box<[AtomicU32]>,
    /// Written by sysmon only.
    cpu_ns: Box<[AtomicU64]>,
    reported_milli_ru: Box<[AtomicU64]>,
    /// A keyspace found the table full (logged once).
    full: AtomicBool,
}

fn atomics<T>(new: impl Fn() -> T) -> Box<[T]> {
    (0..MAX_TENANTS).map(|_| new()).collect()
}

static TABLE: LazyLock<Table> = LazyLock::new(|| Table {
    by_keyspace: Mutex::new((std::collections::HashMap::new(), vec![(Arc::from(""), None)])),
    len: AtomicUsize::new(1),
    weight: atomics(|| AtomicU32::new(1)),
    cpu_ns: atomics(|| AtomicU64::new(0)),
    reported_milli_ru: atomics(|| AtomicU64::new(0)),
    full: AtomicBool::new(false),
});

/// Worker CPU no poll covered: the scheduler, its idle spinning, socket
/// polls and transport tasks.
static UNATTRIBUTED_NS: AtomicU64 = AtomicU64::new(0);

/// The slot of keyspace `name` (whose ID is `keyspace_id`, when the caller
/// knows it), registering it on first use. A keyspace keeps its slot for
/// the life of the process, so a reopened keyspace continues its counters.
/// The empty name is [`UNTAGGED`].
pub fn register(name: &str, keyspace_id: Option<u32>) -> TenantSlot {
    if name.is_empty() {
        return UNTAGGED;
    }
    let table = &*TABLE;
    let mut guard = table.by_keyspace.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let (by_keyspace, slots) = &mut *guard;
    if let Some(slot) = by_keyspace.get(name).copied() {
        let known = &mut slots[usize::from(slot)].1;
        if known.is_none() {
            *known = keyspace_id;
        }
        return slot;
    }
    if slots.len() >= MAX_TENANTS {
        if !table.full.swap(true, Ordering::Relaxed) {
            eprintln!("goroutine tenants: more than {MAX_TENANTS} keyspaces; keyspace {name} and later ones are counted as untagged");
        }
        return UNTAGGED;
    }
    let slot = TenantSlot::try_from(slots.len()).unwrap_or(UNTAGGED);
    let name: Arc<str> = Arc::from(name);
    slots.push((Arc::clone(&name), keyspace_id));
    by_keyspace.insert(name, slot);
    table.len.store(slots.len(), Ordering::Release);
    slot
}

/// The slot keyspace `name` was registered at, if it was.
#[must_use]
pub fn slot_of(name: &str) -> Option<TenantSlot> {
    TABLE.by_keyspace.lock().unwrap_or_else(std::sync::PoisonError::into_inner).0.get(name).copied()
}

/// Slots in use, [`UNTAGGED`] included.
pub(crate) fn len() -> usize {
    TABLE.len.load(Ordering::Acquire)
}

/// A slot as an index of the per-tenant tables (out of range: [`UNTAGGED`]).
pub(crate) fn index(slot: TenantSlot) -> usize {
    let index = usize::from(slot);
    if index < MAX_TENANTS {
        index
    } else {
        0
    }
}

/// Sets the weight of `slot` (for a weighted share; recorded only for now).
pub fn set_weight(slot: TenantSlot, weight: u32) {
    TABLE.weight[index(slot)].store(weight.max(1), Ordering::Relaxed);
}

/// CPU the goroutines of `slot` used on the workers, in nanoseconds (as of
/// sysmon's last period).
#[must_use]
pub fn cpu_ns(slot: TenantSlot) -> u64 {
    TABLE.cpu_ns[index(slot)].load(Ordering::Relaxed)
}

/// Worker CPU charged to no tenant, in nanoseconds.
#[must_use]
pub fn unattributed_cpu_ns() -> u64 {
    UNATTRIBUTED_NS.load(Ordering::Relaxed)
}

/// Records SQL CPU request units a resource-group controller computed for
/// `slot` (reported, not charged).
pub fn add_reported_ru(slot: TenantSlot, ru: f64) {
    if ru.is_finite() && ru > 0.0 {
        // Milli-RU: one third of a request unit per CPU millisecond keeps
        // three digits.
        #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
        let milli = (ru * 1000.0).round() as u64;
        TABLE.reported_milli_ru[index(slot)].fetch_add(milli, Ordering::Relaxed);
    }
}

/// The process table.
#[must_use]
pub fn snapshot() -> Vec<Tenant> {
    let table = &*TABLE;
    let slots = table.by_keyspace.lock().unwrap_or_else(std::sync::PoisonError::into_inner).1.clone();
    slots
        .into_iter()
        .enumerate()
        .map(|(index, (name, keyspace_id))| Tenant {
            slot: TenantSlot::try_from(index).unwrap_or(UNTAGGED),
            name,
            keyspace_id,
            weight: table.weight[index].load(Ordering::Relaxed),
            cpu_ns: table.cpu_ns[index].load(Ordering::Relaxed),
            reported_milli_ru: table.reported_milli_ru[index].load(Ordering::Relaxed),
        })
        .collect()
}

/// A poll (or the part of one a tenant change splits) that runs this long
/// is charged the worker thread's CPU over it rather than its wall time: a
/// poll that blocks the thread in the OS is charged only the CPU it used.
const CPU_MEASURED_POLL_NS: u64 = 1_000_000;

/// How old the last read of the thread's CPU clock may be when a poll
/// starts. The read is a system call, and only a poll of
/// [`CPU_MEASURED_POLL_NS`] uses it. Its CPU at the poll's start is taken
/// from the wall clock since the read, less what the worker was parked; time
/// the OS took the thread away in between is taken for CPU, which this
/// bounds. A goroutine whose last poll was a long one ([`LongPoll`]) does
/// not rely on that: its next poll starts with a read.
const CPU_MARK_NS: u64 = 4_000_000;

/// Whether a goroutine's last poll ran [`CPU_MEASURED_POLL_NS`] or more: the
/// next one is then likely to need the CPU clock too, and to be long enough
/// to pay for a read at its start. (The scheduler's own average of the runs
/// counts each for 40 us at most.) Written on the owning thread.
#[derive(Default)]
pub(crate) struct LongPoll(AtomicBool);

impl LongPoll {
    #[inline]
    pub(crate) fn expected(&self) -> bool {
        self.0.load(Ordering::Relaxed)
    }

    /// A poll ended that ran for `ns` and was expected to be long or not.
    #[inline]
    pub(crate) fn note(&self, expected: bool, ns: u64) {
        let long = ns >= CPU_MEASURED_POLL_NS;
        if long != expected {
            self.0.store(long, Ordering::Relaxed);
        }
    }
}

/// One worker's ledger. The worker alone writes it, on every poll, and
/// sysmon reads it: it has cache lines of its own (two, for the adjacent
/// line prefetch of x86-64 and Apple's 128-byte lines), so that a poll does
/// not take away a line that other workers read or write to reach this one.
#[repr(align(128))]
pub(crate) struct Ledger {
    /// The time of the polls that ended, by tenant slot: a poll's wall
    /// time, or its thread CPU when it ran [`CPU_MEASURED_POLL_NS`] or more
    /// ([`Ledger::poll_cost`]).
    pub(crate) wall: Box<[AtomicU64; MAX_TENANTS]>,
    /// `proc::nanotime` when the running poll (part) started, and its
    /// tenant.
    pub(crate) poll_started: AtomicU64,
    pub(crate) poll_tenant: AtomicU16,
    /// The worker thread's CPU clock as last read ([`Ledger::mark`]), when
    /// (`proc::nanotime`), and how long the worker was parked since.
    cpu_mark: AtomicU64,
    cpu_mark_at: AtomicU64,
    parked_since_mark: AtomicU64,
    /// Reads of the CPU clock.
    #[cfg(test)]
    pub(crate) reads: AtomicU64,
}

impl Default for Ledger {
    fn default() -> Self {
        Self {
            wall: Box::new([const { AtomicU64::new(0) }; MAX_TENANTS]),
            poll_started: AtomicU64::new(0),
            poll_tenant: AtomicU16::new(UNTAGGED),
            cpu_mark: AtomicU64::new(0),
            cpu_mark_at: AtomicU64::new(0),
            parked_since_mark: AtomicU64::new(0),
            #[cfg(test)]
            reads: AtomicU64::new(0),
        }
    }
}

impl Ledger {
    /// At a poll's start (`now`): reads the worker thread's CPU clock
    /// (`thread_cpu`, with the `proc::nanotime` of the read) when the last
    /// read is [`CPU_MARK_NS`] old, so that a long poll's CPU is measured
    /// from at most that far back, or when this poll is expected to be long
    /// ([`LongPoll`]). Answers the poll's start.
    #[inline]
    pub(crate) fn mark(&self, now: u64, long: bool, thread_cpu: impl FnOnce() -> Option<(u64, u64)>) -> u64 {
        if !long
            && now.saturating_sub(self.cpu_mark_at.load(Ordering::Relaxed)) < CPU_MARK_NS
        {
            return now;
        }
        let Some((cpu, now)) = thread_cpu() else { return now };
        self.set_mark(cpu, now);
        now
    }

    fn set_mark(&self, cpu: u64, now: u64) {
        #[cfg(test)]
        self.reads.fetch_add(1, Ordering::Relaxed);
        self.cpu_mark.store(cpu, Ordering::Relaxed);
        self.cpu_mark_at.store(now, Ordering::Relaxed);
        self.parked_since_mark.store(0, Ordering::Relaxed);
    }

    /// The idle worker was parked for `ns`, on no CPU.
    pub(crate) fn parked(&self, ns: u64) {
        self.parked_since_mark.store(self.parked_since_mark.load(Ordering::Relaxed) + ns, Ordering::Relaxed);
    }

    /// The ledger time of the running poll (part), which ends at `ended`:
    /// its wall time, or the thread CPU over it once it ran
    /// [`CPU_MEASURED_POLL_NS`] (the CPU clock now, less what it was at the
    /// poll's start ([`CPU_MARK_NS`]), at most the poll's wall time).
    #[inline]
    pub(crate) fn poll_cost(&self, ended: u64, thread_cpu: impl FnOnce() -> Option<u64>) -> u64 {
        let started = self.poll_started.load(Ordering::Relaxed);
        let wall = ended.saturating_sub(started);
        if wall < CPU_MEASURED_POLL_NS {
            return wall;
        }
        let Some(cpu) = thread_cpu() else { return wall };
        let ran = started
            .saturating_sub(self.cpu_mark_at.load(Ordering::Relaxed))
            .saturating_sub(self.parked_since_mark.load(Ordering::Relaxed));
        let before = self.cpu_mark.load(Ordering::Relaxed) + ran;
        self.set_mark(cpu, ended);
        cpu.saturating_sub(before).min(wall)
    }

    /// Adds `used` nanoseconds to `tenant`.
    #[inline]
    pub(crate) fn add(&self, tenant: TenantSlot, used: u64) {
        let wall = &self.wall[index(tenant)];
        wall.store(wall.load(Ordering::Relaxed) + used, Ordering::Release);
    }
}

/// The poll (or the part of one since a tenant change) running on a worker
/// as sysmon read its ledger.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct RunningPoll {
    /// The worker's `schedtick` (odd), which tells one poll part from the
    /// next.
    pub(crate) tick: u64,
    /// When it started (`proc::nanotime`).
    pub(crate) started: u64,
    /// Its tenant slot's index.
    pub(crate) tenant: usize,
}

/// One worker's view in sysmon: each tenant's ledger time as of the last
/// period, and the CPU credited so far to the poll running then.
#[derive(Default)]
pub(crate) struct WorkerCharge {
    seen: Vec<u64>,
    deltas: Vec<u64>,
    /// The running poll's tick and the CPU credited to it so far.
    running: Option<(u64, u64)>,
    /// When the last period was read.
    read_at: u64,
}

impl WorkerCharge {
    /// Charges a period of one worker: `ledger` is each tenant's ledger
    /// time on it so far (cumulative nanoseconds: polls' wall time, or
    /// their thread CPU for the long ones), `cpu` the worker thread's CPU
    /// used in the period (`None` when unknown: nothing is charged),
    /// `running` the poll running at `now` (not in the ledger yet).
    ///
    /// The running poll is credited the CPU the ended polls leave of the
    /// period, at most its wall time in the period: a poll blocked in the
    /// OS is credited none of the others' CPU, and when it ends the ledger
    /// takes its own CPU, less what it was credited.
    ///
    /// The ledger time is the CPU of the polls while the thread ran
    /// without being descheduled; the thread's CPU caps it when the OS took
    /// the thread away within a poll. The capped total is split by each
    /// tenant's share of the ledger time, and the rest is unattributed.
    pub(crate) fn charge(&mut self, ledger: &[u64], cpu: Option<u64>, running: Option<RunningPoll>, now: u64) {
        if self.seen.len() < ledger.len() {
            self.seen.resize(ledger.len(), 0);
        }
        let ended: u64 = self.seen.iter().zip(ledger).map(|(seen, now)| now.saturating_sub(*seen)).sum();
        let credited = running.map(|poll| {
            let from = poll.started.max(self.read_at);
            let credit = cpu.map_or(0, |cpu| cpu.saturating_sub(ended).min(now.saturating_sub(from)));
            match self.running {
                Some((tick, before)) if tick == poll.tick => (poll, before + credit),
                _ => (poll, credit),
            }
        });
        self.running = credited.map(|(poll, credit)| (poll.tick, credit));
        self.read_at = now;
        self.deltas.clear();
        let mut polled = 0u64;
        for (slot, (seen, now)) in self.seen.iter_mut().zip(ledger).enumerate() {
            let mut now = *now;
            if let Some((poll, credit)) = credited {
                if poll.tenant == slot {
                    now += credit;
                }
            }
            // A ledger that ends below what was credited (or read while a
            // poll was changing tenant) is not taken back: nothing is
            // charged twice.
            let delta = now.saturating_sub(*seen);
            *seen = (*seen).max(now);
            polled = polled.saturating_add(delta);
            self.deltas.push(delta);
        }
        let Some(cpu) = cpu else { return };
        let attributed = cpu.min(polled);
        let mut charged = 0u64;
        if attributed > 0 {
            for (slot, delta) in self.deltas.iter().enumerate() {
                if *delta == 0 {
                    continue;
                }
                let share = u64::try_from(u128::from(attributed) * u128::from(*delta) / u128::from(polled)).unwrap_or(0);
                TABLE.cpu_ns[slot].fetch_add(share, Ordering::Relaxed);
                charged += share;
            }
        }
        UNATTRIBUTED_NS.fetch_add(cpu - charged, Ordering::Relaxed);
    }
}

/// A thread shared by every tenant whose CPU is counted on its own.
struct SharedThread {
    name: Arc<str>,
    cpu: crate::proc::ThreadCpu,
    /// Its CPU clock when it was registered.
    from: u64,
    id: u64,
}

/// CPU by thread name, in nanoseconds.
pub type CpuByName = Vec<(Arc<str>, u64)>;

/// Live shared threads, and the CPU of the ended ones by name.
static SHARED: Mutex<(Vec<SharedThread>, CpuByName)> = Mutex::new((Vec::new(), Vec::new()));
static SHARED_IDS: AtomicU64 = AtomicU64::new(0);

/// Removes the thread's entry when it ends, keeping its CPU.
struct SharedThreadGuard(u64);

impl Drop for SharedThreadGuard {
    fn drop(&mut self) {
        let mut shared = SHARED.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let (live, ended) = &mut *shared;
        let Some(position) = live.iter().position(|thread| thread.id == self.0) else { return };
        let thread = live.swap_remove(position);
        let used = thread.cpu.nanos().map_or(0, |now| now.saturating_sub(thread.from));
        match ended.iter_mut().find(|(name, _)| *name == thread.name) {
            Some((_, total)) => *total += used,
            None => ended.push((thread.name, used)),
        }
    }
}

thread_local! {
    static SHARED_THREAD: std::cell::RefCell<Option<SharedThreadGuard>> = const { std::cell::RefCell::new(None) };
}

/// Counts the calling thread's CPU under `name` from now until it ends, as
/// CPU shared by every tenant (the background runtime's threads):
/// [`shared_thread_cpu`] reports it and no tenant is charged.
pub fn track_shared_thread(name: &str) {
    let Some(from) = crate::proc::ThreadCpu::current().nanos() else { return };
    let id = SHARED_IDS.fetch_add(1, Ordering::Relaxed);
    SHARED.lock().unwrap_or_else(std::sync::PoisonError::into_inner).0.push(SharedThread {
        name: Arc::from(name),
        cpu: crate::proc::ThreadCpu::current(),
        from,
        id,
    });
    let previous = SHARED_THREAD.with(|guard| guard.borrow_mut().replace(SharedThreadGuard(id)));
    drop(previous);
}

/// CPU of the shared threads by name ([`track_shared_thread`]), in
/// nanoseconds.
#[must_use]
pub fn shared_thread_cpu() -> CpuByName {
    let shared = SHARED.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let (live, ended) = &*shared;
    let mut totals = ended.clone();
    for thread in live {
        let used = thread.cpu.nanos().map_or(0, |now| now.saturating_sub(thread.from));
        match totals.iter_mut().find(|(name, _)| *name == thread.name) {
            Some((_, total)) => *total += used,
            None => totals.push((Arc::clone(&thread.name), used)),
        }
    }
    totals
}

/// The test build's reference: each poll's CPU read from the worker
/// thread's own clock (`CLOCK_THREAD_CPUTIME_ID`) before and after it, per
/// tenant.
#[cfg(test)]
pub(crate) static REFERENCE_NS: LazyLock<Box<[AtomicU64]>> = LazyLock::new(|| atomics(|| AtomicU64::new(0)));

#[cfg(test)]
#[allow(unsafe_code)]
mod tests {
    use std::sync::atomic::Ordering;
    use std::time::{Duration, Instant};

    use super::*;
    use crate::proc;

    const STACK: usize = 256 * 1024;

    /// Spins for about `micros` of thread CPU.
    fn burn(micros: u64) {
        let until = thread_cpu_ns() + micros * 1000;
        let mut x = 1u64;
        while thread_cpu_ns() < until {
            for _ in 0..200 {
                x = std::hint::black_box(x.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1));
            }
        }
        std::hint::black_box(x);
    }

    fn thread_cpu_ns() -> u64 {
        let mut time = libc::timespec { tv_sec: 0, tv_nsec: 0 };
        // SAFETY: `time` is a valid out-parameter.
        unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut time) };
        u64::try_from(time.tv_sec).unwrap_or(0) * 1_000_000_000 + u64::try_from(time.tv_nsec).unwrap_or(0)
    }

    fn process_cpu_ns() -> u64 {
        // SAFETY: plain-old-data out-parameter.
        let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
        // SAFETY: `usage` is a valid out-parameter.
        unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut usage) };
        let nanos = |time: libc::timeval| {
            u64::try_from(time.tv_sec).unwrap_or(0) * 1_000_000_000 + u64::try_from(time.tv_usec).unwrap_or(0) * 1000
        };
        nanos(usage.ru_utime) + nanos(usage.ru_stime)
    }

    fn reference(slot: TenantSlot) -> u64 {
        REFERENCE_NS[usize::from(slot)].load(Ordering::Relaxed)
    }

    #[test]
    fn a_keyspace_keeps_its_slot() {
        let first = register("ks-a", None);
        let second = register("ks-b", Some(9_000_002));
        assert_ne!(first, UNTAGGED);
        assert_ne!(first, second);
        assert_eq!(register("ks-a", Some(9_000_001)), first);
        assert_eq!(slot_of("ks-b"), Some(second));
        assert_eq!(register("", Some(1)), UNTAGGED);
        let rows = snapshot();
        assert_eq!(rows[usize::from(first)].name.as_ref(), "ks-a");
        assert_eq!(rows[usize::from(first)].keyspace_id, Some(9_000_001));
        assert_eq!(rows[0].slot, UNTAGGED);
    }

    /// A finished goroutine's scheduler entry is reused for the next one on
    /// its worker: it takes the starter's tenant, not the finished one's.
    /// A transport task, which serves every tenant, works for none.
    #[test]
    fn a_new_goroutine_has_its_starters_tenant() {
        let tenant = register("reused-entry", None);
        proc::spawn(STACK, move || {
            let child = || proc::spawn_local(STACK, proc::tenant).unwrap().join().unwrap();
            for expected in [tenant, UNTAGGED, tenant, UNTAGGED] {
                proc::set_tenant(expected);
                assert_eq!(child(), expected, "spawn_local");
                assert_eq!(proc::go(STACK, proc::tenant).unwrap().join().unwrap(), expected, "go");
                assert_eq!(proc::spawn(STACK, proc::tenant).unwrap().join().unwrap(), expected, "spawn");
                let (seen, sees) = crate::chan::bounded(1);
                proc::go_detached(STACK, move || { let _ = seen.try_send(proc::tenant()); }).unwrap();
                assert_eq!(sees.recv().unwrap(), expected, "go_detached");
                let (seen, sees) = crate::chan::bounded(1);
                proc::spawn_local_detached(STACK, move || { let _ = seen.try_send(proc::tenant()); }).unwrap();
                assert_eq!(sees.recv().unwrap(), expected, "spawn_local_detached");
            }
            proc::set_tenant(tenant);
            let (seen, sees) = crate::chan::bounded(1);
            proc::spawn_io(async move {
                let _ = seen.try_send(proc::tenant());
            });
            assert_eq!(sees.recv().unwrap(), UNTAGGED, "a transport task");
        })
        .unwrap()
        .join()
        .unwrap();
    }

    /// The split: polled time capped by the thread's CPU, by share; the rest
    /// unattributed; a tenant not polled in the period is charged nothing.
    #[test]
    fn a_period_splits_by_polled_share() {
        let a = register("split-a", None);
        let b = register("split-b", None);
        let (a_index, b_index) = (usize::from(a), usize::from(b));
        let width = a_index.max(b_index) + 1;
        let mut charge = WorkerCharge::default();
        let mut wall = vec![0u64; width];
        charge.charge(&wall, None, None, MS);
        let (a0, b0, u0) = (cpu_ns(a), cpu_ns(b), unattributed_cpu_ns());
        // Idle worker: 3 ms of polls (2:1) and 0.5 ms of its own work.
        wall[a_index] += 2_000_000;
        wall[b_index] += 1_000_000;
        charge.charge(&wall, Some(3_500_000), None, 11 * MS);
        assert_eq!(cpu_ns(a) - a0, 2_000_000);
        assert_eq!(cpu_ns(b) - b0, 1_000_000);
        assert!(unattributed_cpu_ns() - u0 >= 500_000);
        // Descheduled within polls: 10 ms polled on 6 ms of CPU.
        wall[a_index] += 5_000_000;
        wall[b_index] += 5_000_000;
        charge.charge(&wall, Some(6_000_000), None, 21 * MS);
        assert_eq!(cpu_ns(a) - a0, 5_000_000);
        assert_eq!(cpu_ns(b) - b0, 4_000_000);
    }

    const MS: u64 = 1_000_000;

    /// A poll running across sysmon's looks is credited only the CPU the
    /// ended polls leave: blocked in the OS, none of the other tenant's.
    #[test]
    fn a_running_poll_is_credited_only_the_cpu_left() {
        let a = register("running-a", None);
        let b = register("running-b", None);
        let (a_index, b_index) = (usize::from(a), usize::from(b));
        let width = a_index.max(b_index) + 1;
        let mut charge = WorkerCharge::default();
        let mut ledger = vec![0u64; width];
        charge.charge(&ledger, None, None, 100 * MS);
        let (a0, b0) = (cpu_ns(a), cpu_ns(b));
        // A ran 2 ms, then B's poll started at 103 ms and blocks: the
        // period's 2 ms of CPU are A's.
        ledger[a_index] += 2 * MS;
        let blocked = RunningPoll { tick: 7, started: 103 * MS, tenant: b_index };
        charge.charge(&ledger, Some(2 * MS), Some(blocked), 110 * MS);
        assert_eq!((cpu_ns(a) - a0, cpu_ns(b) - b0), (2 * MS, 0));
        // Still blocked a whole period, using 0.1 ms.
        charge.charge(&ledger, Some(MS / 10), Some(blocked), 120 * MS);
        assert_eq!((cpu_ns(a) - a0, cpu_ns(b) - b0), (2 * MS, MS / 10));
        // It ended at 121 ms having used 0.3 ms (the poll's measured CPU),
        // and A's next poll burns 4 ms and is running.
        ledger[b_index] += 3 * MS / 10;
        let burning = RunningPoll { tick: 9, started: 121 * MS, tenant: a_index };
        charge.charge(&ledger, Some(4 * MS + MS / 5), Some(burning), 125 * MS);
        assert_eq!((cpu_ns(a) - a0, cpu_ns(b) - b0), (6 * MS, 3 * MS / 10));
        // Still running a whole period on 9 ms of CPU, then it ends at 13 ms
        // measured while nothing else runs.
        charge.charge(&ledger, Some(9 * MS), Some(burning), 135 * MS);
        assert_eq!(cpu_ns(a) - a0, 15 * MS);
        ledger[a_index] += 13 * MS;
        charge.charge(&ledger, Some(0), None, 145 * MS);
        assert_eq!((cpu_ns(a) - a0, cpu_ns(b) - b0), (15 * MS, 3 * MS / 10));
        // A poll that turns out to have used less than credited is not
        // taken back, and the tenant's next polls are charged only past it.
        let over = RunningPoll { tick: 11, started: 145 * MS, tenant: b_index };
        charge.charge(&ledger, Some(5 * MS), Some(over), 150 * MS);
        assert_eq!(cpu_ns(b) - b0, 3 * MS / 10 + 5 * MS);
        ledger[b_index] += 4 * MS;
        charge.charge(&ledger, Some(0), None, 160 * MS);
        ledger[b_index] += 2 * MS;
        charge.charge(&ledger, Some(2 * MS), None, 170 * MS);
        assert_eq!(cpu_ns(b) - b0, 3 * MS / 10 + 5 * MS + MS);
    }

    /// The reads of the CPU clock and the charges of a goroutine's polls, by
    /// the calls the scheduler makes around each, on a clock of the test:
    /// the thread runs for `run` ns of a poll's `wall`, and is off its core
    /// for all of the 300 us between polls, which no park shows.
    #[test]
    fn a_poll_after_a_long_one_starts_with_a_clock_read() {
        let ledger = Ledger::default();
        let long = LongPoll::default();
        let (mut now, mut cpu) = (1_000 * MS, 50 * MS);
        let mut poll = |wall: u64, run: u64| {
            now += 300_000;
            let reads = ledger.reads.load(Ordering::Relaxed);
            let expected = long.expected();
            let started = ledger.mark(now, expected, || Some((cpu, now)));
            let at_start = ledger.reads.load(Ordering::Relaxed) - reads;
            ledger.poll_started.store(started, Ordering::Relaxed);
            now += wall;
            cpu += run;
            let used = ledger.poll_cost(now, || Some(cpu));
            long.note(expected, now - started);
            (at_start, ledger.reads.load(Ordering::Relaxed) - reads - at_start, used)
        };
        // (reads at the start, reads at the end, charge). The first read is
        // the one of a worker that has none yet.
        assert_eq!(poll(100_000, 100_000), (1, 0, 100_000));
        // A first long poll is measured from the last read: the 300 us off
        // the core are taken for CPU.
        assert_eq!(poll(2 * MS, 2 * MS), (0, 1, 2 * MS - 300_000));
        // The ones after it from their own start, 0.3 ms after a read: all
        // their CPU, and only that.
        for _ in 0..150 {
            assert_eq!(poll(2 * MS, 2 * MS), (1, 1, 2 * MS));
        }
        assert_eq!(poll(2 * MS, MS / 10), (1, 1, MS / 10));
        // A short poll ends it.
        assert_eq!(poll(20_000, 20_000), (1, 0, 20_000));
        for _ in 0..9 {
            assert_eq!(poll(20_000, 20_000), (0, 0, 20_000));
        }
        // Short polls read at the first start 4 ms after the last read: 40
        // ms of them, a poll each 0.32 ms, read ten times.
        let reads: u64 = (0..125).map(|_| poll(20_000, 20_000).0).sum();
        assert_eq!(reads, 10);
    }

    /// The accuracy gate (plan step 2), in a process of its own so its
    /// process CPU is this test's: two tenants with known CPU loads on two
    /// workers. Tenant CPU plus unattributed is within 3% of the process
    /// CPU, each tenant within 5% of the per-poll thread clock, a goroutine
    /// that suspends across the other tenants' polls is charged only its own
    /// time, and helpers started with `go`, `spawn_local` and `spawn` count
    /// for their starter's tenant. Then a tenant whose polls block the
    /// worker in the OS beside one that burns CPU: each within its own CPU.
    #[test]
    fn two_tenants_are_charged_their_own_cpu() {
        if std::env::var_os(CHILD).is_some() {
            return;
        }
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "tenant::tests::ledger_child", "--ignored", "--nocapture", "--test-threads=1"])
            .env(CHILD, "1")
            .env("GOMAXPROCS", "2")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        println!("{stdout}");
        assert!(output.status.success(), "ledger child failed:\n{stdout}\n{stderr}");
        assert!(stdout.contains("1 passed"), "ledger child did not run:\n{stdout}\n{stderr}");
    }

    const CHILD: &str = "TIDB_GORUNTIME_TENANT_LEDGER_CHILD";

    #[test]
    #[ignore = "run by two_tenants_are_charged_their_own_cpu in a process of its own"]
    fn ledger_child() {
        if std::env::var_os(CHILD).is_none() {
            return;
        }
        assert_eq!(proc::gomaxprocs(), 2);
        let a = register("tenant-a", None);
        let b = register("tenant-b", None);
        let c = register("tenant-c", None);
        let d = register("tenant-d", None);
        // Start the workers and let them settle.
        proc::spawn(STACK, || ()).unwrap().join().unwrap();
        std::thread::sleep(Duration::from_millis(50));
        let slots = [UNTAGGED, a, b, c, d];
        let before: Vec<u64> = slots.iter().map(|slot| cpu_ns(*slot)).collect();
        let reference_before: Vec<u64> = slots.iter().map(|slot| reference(*slot)).collect();
        let unattributed_before = unattributed_cpu_ns();
        let process_before = process_cpu_ns();
        let started = Instant::now();

        // Chunks of ~200 us of CPU with a yield between them, so the
        // tenants' polls interleave on a worker.
        let burner = |chunks: u32| {
            move || {
                for _ in 0..chunks {
                    burn(200);
                    proc::yield_now();
                }
            }
        };
        // Worker 0 (the connection worker): A (2 parts) beside B (1 part),
        // with A's helper started by `go`, and a sleeper of tenant C that
        // suspends across their polls.
        let first = proc::spawn_connection(STACK, move || {
            proc::set_tenant(a);
            let a_local = proc::spawn_local(STACK, burner(1500)).unwrap();
            let a_go = proc::go(STACK, burner(500)).unwrap();
            proc::set_tenant(b);
            let b_local = proc::spawn_local(STACK, burner(1000)).unwrap();
            proc::set_tenant(c);
            let sleeper = proc::spawn_local(STACK, move || {
                assert_eq!(proc::tenant(), c);
                let mut suspended = Duration::ZERO;
                for _ in 0..20 {
                    burn(100);
                    let at = Instant::now();
                    proc::sleep(Duration::from_millis(20));
                    suspended += at.elapsed();
                }
                suspended
            })
            .unwrap();
            proc::set_tenant(UNTAGGED);
            a_local.join().unwrap();
            a_go.join().unwrap();
            b_local.join().unwrap();
            sleeper.join().unwrap()
        })
        .unwrap();
        // Worker 1: D, started from a goroutine of D with `spawn`, beside
        // B's goroutine.
        let second = proc::spawn(STACK, move || {
            proc::set_tenant(d);
            let d_spawned = proc::spawn(STACK, burner(1500)).unwrap();
            proc::set_tenant(b);
            let b_local = proc::spawn_local(STACK, burner(500)).unwrap();
            d_spawned.join().unwrap();
            b_local.join().unwrap();
        })
        .unwrap();
        let suspended = first.join().unwrap();
        second.join().unwrap();
        let elapsed = started.elapsed();
        // Sysmon charges a period at its next look.
        std::thread::sleep(Duration::from_millis(60));
        let process = process_cpu_ns() - process_before;
        let charged: Vec<u64> = slots.iter().zip(&before).map(|(slot, before)| cpu_ns(*slot) - before).collect();
        let referenced: Vec<u64> =
            slots.iter().zip(&reference_before).map(|(slot, before)| reference(*slot) - before).collect();
        let unattributed = unattributed_cpu_ns() - unattributed_before;
        let tenants: u64 = charged.iter().sum();
        println!(
            "ledger: elapsed {elapsed:?} process {process} tenants {tenants} unattributed {unattributed} \
             charged {charged:?} reference {referenced:?} suspended {suspended:?}"
        );
        let ratio = |x: u64, y: u64| x as f64 / y as f64;
        let sum = ratio(tenants + unattributed, process);
        assert!((0.97..=1.03).contains(&sum), "tenants+unattributed {} vs process {process}: {sum:.4}", tenants + unattributed);
        for (index, name) in [(1, "A"), (2, "B"), (4, "D")] {
            let within = ratio(charged[index], referenced[index]);
            assert!(
                (0.95..=1.05).contains(&within),
                "tenant {name}: charged {} vs reference {}: {within:.4}",
                charged[index],
                referenced[index]
            );
        }
        // A: 2000 chunks, B: 1500, D: 1500 (~200 us each).
        assert!(charged[1] > 300_000_000 && charged[2] > 220_000_000 && charged[4] > 220_000_000, "{charged:?}");
        // C burned ~2 ms and slept ~400 ms across the others' polls.
        assert!(suspended >= Duration::from_millis(400));
        assert!(charged[3] < 10_000_000, "a sleeper was charged {} ns", charged[3]);
        assert!(
            charged[3].abs_diff(referenced[3]) < 2_000_000,
            "sleeper charged {} vs reference {}",
            charged[3],
            referenced[3]
        );
        blocked_poll_phase();
        short_blocked_polls_phase();
        contended_polls_phase();
        long_poll_reads_phase();
    }

    /// One worker shared by a tenant whose polls block the thread in the OS
    /// for 8 of every 10 ms and one that burns CPU for the other 2: each is
    /// charged its own CPU, not a share of the polls' wall time.
    fn blocked_poll_phase() {
        let e = register("tenant-e", None);
        let f = register("tenant-f", None);
        let slots = [e, f];
        let before: Vec<u64> = slots.iter().map(|slot| cpu_ns(*slot)).collect();
        let reference_before: Vec<u64> = slots.iter().map(|slot| reference(*slot)).collect();
        let started = Instant::now();
        let both = proc::spawn_connection(STACK, move || {
            proc::set_tenant(e);
            let blocker = proc::spawn_local(STACK, || {
                for _ in 0..40 {
                    std::thread::sleep(Duration::from_millis(8));
                    proc::yield_now();
                }
            })
            .unwrap();
            proc::set_tenant(f);
            let burner = proc::spawn_local(STACK, || {
                for _ in 0..40 {
                    burn(2000);
                    proc::yield_now();
                }
            })
            .unwrap();
            proc::set_tenant(UNTAGGED);
            blocker.join().unwrap();
            burner.join().unwrap();
        })
        .unwrap();
        both.join().unwrap();
        let elapsed = started.elapsed();
        std::thread::sleep(Duration::from_millis(60));
        let charged: Vec<u64> = slots.iter().zip(&before).map(|(slot, before)| cpu_ns(*slot) - before).collect();
        let referenced: Vec<u64> =
            slots.iter().zip(&reference_before).map(|(slot, before)| reference(*slot) - before).collect();
        println!("ledger blocked: elapsed {elapsed:?} charged [E, F] {charged:?} reference {referenced:?}");
        let within = charged[1] as f64 / referenced[1] as f64;
        assert!(
            (0.95..=1.05).contains(&within),
            "burning tenant F: charged {} vs reference {}: {within:.4}",
            charged[1],
            referenced[1]
        );
        assert!(charged[1] > 70_000_000, "{charged:?}");
        // E blocked ~320 ms in the OS on a few ms of CPU.
        assert!(elapsed >= Duration::from_millis(320));
        assert!(charged[0] < 5_000_000, "a blocked tenant was charged {} ns", charged[0]);
        assert!(
            charged[0].abs_diff(referenced[0]) < 2_000_000,
            "blocked tenant charged {} vs reference {}",
            charged[0],
            referenced[0]
        );
    }

    /// Polls that block for 2 ms, less than [`CPU_MARK_NS`], on a worker that
    /// otherwise turns over the shortest polls: most of the CPU between two
    /// of them is the scheduler's, and none of it is the blocked tenant's.
    /// Then the same on a worker that parks between them.
    fn short_blocked_polls_phase() {
        const POLLS: u32 = 100;
        for busy in [true, false] {
            let name = if busy { "busy" } else { "parking" };
            let blocked = register(&format!("short-blocked-{name}"), None);
            let chatty = register(&format!("chatty-{name}"), None);
            let (before, reference_before) = (cpu_ns(blocked), reference(blocked));
            proc::spawn_connection(STACK, move || {
                proc::set_tenant(blocked);
                let done = std::rc::Rc::new(std::cell::Cell::new(false));
                let over = std::rc::Rc::clone(&done);
                let blocker = proc::spawn_local(STACK, move || {
                    for _ in 0..POLLS {
                        std::thread::sleep(Duration::from_millis(2));
                        proc::sleep(Duration::from_millis(3));
                    }
                    over.set(true);
                })
                .unwrap();
                proc::set_tenant(chatty);
                let chatter = proc::spawn_local(STACK, move || {
                    while busy && !done.get() {
                        proc::yield_now();
                    }
                })
                .unwrap();
                proc::set_tenant(UNTAGGED);
                blocker.join().unwrap();
                chatter.join().unwrap();
            })
            .unwrap()
            .join()
            .unwrap();
            std::thread::sleep(Duration::from_millis(60));
            let charged = cpu_ns(blocked) - before;
            let referenced = reference(blocked) - reference_before;
            println!("ledger short blocked ({name}): charged {charged} reference {referenced}");
            // Of the 200 ms the polls took.
            assert!(
                charged.abs_diff(referenced) < 10_000_000,
                "{name}: a tenant blocked in short polls was charged {charged} ns, its polls used {referenced}"
            );
        }
    }

    /// Polls of 2 ms of CPU while more threads than cores want to run: the
    /// OS takes the worker away in and between polls, which no park shows.
    /// The tenant is charged its CPU, neither the wall time of its polls nor
    /// less for the time the worker waited for a core.
    fn contended_polls_phase() {
        const POLLS: u32 = 150;
        let long = register("contended-long", None);
        let chatty = register("contended-chatty", None);
        let (before, reference_before) = (cpu_ns(long), reference(long));
        let over = Arc::new(AtomicBool::new(false));
        let cores = std::thread::available_parallelism().map_or(4, usize::from);
        let hogs: Vec<_> = (0..cores * 2)
            .map(|_| {
                let over = Arc::clone(&over);
                std::thread::spawn(move || {
                    while !over.load(Ordering::Relaxed) {
                        std::hint::spin_loop();
                    }
                })
            })
            .collect();
        let wall = proc::spawn_connection(STACK, move || {
            proc::set_tenant(long);
            let done = std::rc::Rc::new(std::cell::Cell::new(false));
            let ended = std::rc::Rc::clone(&done);
            let burner = proc::spawn_local(STACK, move || {
                let mut wall = Duration::ZERO;
                for _ in 0..POLLS {
                    let started = Instant::now();
                    burn(2000);
                    wall += started.elapsed();
                    proc::yield_now();
                }
                ended.set(true);
                wall
            })
            .unwrap();
            proc::set_tenant(chatty);
            let chatter = proc::spawn_local(STACK, move || {
                while !done.get() {
                    proc::yield_now();
                }
            })
            .unwrap();
            proc::set_tenant(UNTAGGED);
            let wall = burner.join().unwrap();
            chatter.join().unwrap();
            wall
        })
        .unwrap()
        .join()
        .unwrap();
        over.store(true, Ordering::Relaxed);
        for hog in hogs {
            hog.join().unwrap();
        }
        std::thread::sleep(Duration::from_millis(60));
        let charged = cpu_ns(long) - before;
        let referenced = reference(long) - reference_before;
        println!("ledger contended: wall {wall:?} charged {charged} reference {referenced}");
        let within = charged as f64 / referenced as f64;
        assert!((0.90..=1.10).contains(&within), "charged {charged} vs reference {referenced}: {within:.4}");
    }

    /// The scheduler's own polls: a goroutine's long polls read the CPU
    /// clock at both ends, and the next goroutine to use its entry does not
    /// start as one with long polls. Within [`CPU_MARK_NS`] of a read, so it
    /// is tried again when the OS took the worker away for longer.
    fn long_poll_reads_phase() {
        const POLLS: u64 = 20;
        let tried: Vec<(u64, u64)> = (0..20)
            .map(|_| {
                proc::spawn_connection(STACK, || {
                    let before = proc::clock_reads();
                    proc::spawn_local(STACK, || {
                        for _ in 0..POLLS {
                            burn(1500);
                            proc::yield_now();
                        }
                        burn(1500);
                    })
                    .unwrap()
                    .join()
                    .unwrap();
                    let after_long = proc::clock_reads();
                    proc::spawn_local(STACK, || ()).unwrap().join().unwrap();
                    (after_long - before, proc::clock_reads() - after_long)
                })
                .unwrap()
                .join()
                .unwrap()
            })
            .collect();
        println!("ledger clock reads (21 long polls, then a new goroutine): {tried:?}");
        // Each long poll reads at its end, and all but the first at its start.
        assert!(tried.iter().all(|(long, _)| *long >= 2 * POLLS + 1), "{tried:?}");
        assert!(tried.iter().any(|(_, next)| *next == 0), "{tried:?}");
    }
}

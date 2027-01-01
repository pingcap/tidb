// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Go's `context` package: one cancellation tree for client-go, TiDB and what
//! runs between them.
//!
//! The package starts no goroutine and has no channel of its own: `Done()` is
//! a future ([`Context::done_async`]), and an embedder whose code selects on a
//! channel keeps it on the context ([`Context::done_channel`]).

use std::any::{Any, TypeId};
use std::sync::atomic::{fence, AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, OnceLock, PoisonError, Weak};
use std::time::{Duration, Instant};

/// Why a context ended (Go `ctx.Err()`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CtxError {
    /// Go `context.Canceled`.
    Canceled,
    /// Go `context.DeadlineExceeded`.
    DeadlineExceeded,
}

impl std::fmt::Display for CtxError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Canceled => "context canceled",
            Self::DeadlineExceeded => "context deadline exceeded",
        })
    }
}

impl std::error::Error for CtxError {}

impl From<CtxError> for String {
    fn from(error: CtxError) -> Self {
        error.to_string()
    }
}

/// Go `context.Cause(ctx)`'s error.
pub type Cause = Arc<dyn std::error::Error + Send + Sync>;

static CANCELED: LazyLock<Cause> = LazyLock::new(|| Arc::new(CtxError::Canceled));
static DEADLINE_EXCEEDED: LazyLock<Cause> = LazyLock::new(|| Arc::new(CtxError::DeadlineExceeded));

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

const SHARDS: usize = 8;

#[repr(align(64))]
#[derive(Default)]
struct CachePadded<T>(T);

/// What a context keeps of the goroutines that use it. One goroutine's
/// context has one list, as Go's `cancelCtx` has; a root many threads derive
/// from ([`Context::with_cancel_shared`]) has one more per thread shard, so
/// that they do not share a lock.
#[derive(Default)]
struct Sharded<T> {
    first: Mutex<T>,
    /// The thread that uses `first` (0: none yet).
    owner: AtomicUsize,
    shards: OnceLock<Box<[CachePadded<Mutex<T>>; SHARDS]>>,
}

/// [`Sharded::first`], as an index beside the shards'.
const FIRST: usize = SHARDS;

/// This thread's token: picks its shard of what threads update apart.
#[doc(hidden)]
pub fn thread_token() -> usize {
    thread_local! {
        static TOKEN: usize = {
            static NEXT: AtomicUsize = AtomicUsize::new(1);
            NEXT.fetch_add(1, Ordering::Relaxed)
        };
    }
    TOKEN.with(|token| *token)
}

impl<T: Default> Sharded<T> {
    /// The list the calling thread adds to, and its index.
    fn mine(&self, shared: bool) -> (usize, &Mutex<T>) {
        if !shared {
            return (FIRST, &self.first);
        }
        let me = thread_token();
        // A read first: the owner is set once, and a compare-exchange that
        // fails still takes the line from the threads that read it.
        let owner = match self.owner.load(Ordering::Relaxed) {
            0 => self
                .owner
                .compare_exchange(0, me, Ordering::Relaxed, Ordering::Relaxed)
                .map_or_else(|owner| owner, |_| me),
            owner => owner,
        };
        if owner == me {
            return (FIRST, &self.first);
        }
        let shards = self.shards.get_or_init(|| Box::new(std::array::from_fn(|_| CachePadded::default())));
        (me % SHARDS, &shards[me % SHARDS].0)
    }

    fn at(&self, index: usize) -> Option<&Mutex<T>> {
        if index == FIRST {
            return Some(&self.first);
        }
        self.shards.get().map(|shards| &shards[index].0)
    }

    fn lists(&self) -> impl Iterator<Item = &Mutex<T>> {
        std::iter::once(&self.first).chain(self.shards.get().into_iter().flat_map(|shards| shards.iter().map(|shard| &shard.0)))
    }
}

/// Numbered entries whose numbers are reused, the first held in place.
struct Slab<T> {
    first: Option<T>,
    more: Vec<Option<T>>,
    free: Vec<usize>,
}

impl<T> Default for Slab<T> {
    fn default() -> Self {
        Self { first: None, more: Vec::new(), free: Vec::new() }
    }
}

impl<T> Slab<T> {
    fn insert(&mut self, value: T) -> usize {
        if self.first.is_none() {
            self.first = Some(value);
            return 0;
        }
        match self.free.pop() {
            Some(key) => {
                self.more[key - 1] = Some(value);
                key
            }
            None => {
                self.more.push(Some(value));
                self.more.len()
            }
        }
    }

    fn get_mut(&mut self, key: usize) -> Option<&mut T> {
        match key {
            0 => self.first.as_mut(),
            key => self.more.get_mut(key - 1)?.as_mut(),
        }
    }

    fn remove(&mut self, key: usize) {
        match key {
            0 => self.first = None,
            key => {
                if self.more.get_mut(key - 1).and_then(Option::take).is_some() {
                    self.free.push(key);
                }
            }
        }
    }

    fn take(&mut self) -> Self {
        std::mem::take(self)
    }

    fn into_values(self) -> impl Iterator<Item = T> {
        self.first.into_iter().chain(self.more.into_iter().flatten())
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        usize::from(self.first.is_some()) + self.more.iter().flatten().count()
    }
}

/// An embedder's channel for `ctx.Done()`.
trait DoneChannel: Send + Sync {
    fn channel(&self) -> &dyn Any;
    fn close(&self);
}

struct Channel<T> {
    channel: T,
    close: fn(&T),
}

impl<T: Send + Sync + 'static> DoneChannel for Channel<T> {
    fn channel(&self) -> &dyn Any {
        &self.channel
    }

    fn close(&self) {
        (self.close)(&self.channel);
    }
}

/// Go `cancelCtx`, `timerCtx` and `afterFuncCtx`.
struct Node {
    /// Set after `reason`, before the waiters and children are told.
    ended: AtomicBool,
    /// A missing cause is the reason itself.
    reason: OnceLock<(CtxError, Option<Cause>)>,
    shared: bool,
    /// Go `ctx.Deadline()`: the earliest of its own and its ancestors'.
    deadline: Option<Instant>,
    own_deadline: Option<Instant>,
    parent: Option<Arc<Node>>,
    /// Where this context sits among its parent's children.
    registration: OnceLock<(usize, usize)>,
    children: Sharded<Slab<Weak<Node>>>,
    waiters: Sharded<Slab<std::task::Waker>>,
    /// The deadline [`timer`] watches for it.
    timer: Mutex<Option<Instant>>,
    /// Go `afterFuncCtx.f`, until it starts or is stopped.
    after_func: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    done: OnceLock<Box<dyn DoneChannel>>,
}

impl Node {
    fn id(&self) -> usize {
        std::ptr::from_ref(self) as usize
    }

    fn has_ended(&self) -> bool {
        self.ended.load(Ordering::Acquire)
    }

    /// Go `propagateCancel`: the child joins its parent's children, then
    /// reads the parent's flag. A cancel that took the children before set the
    /// flag before that, so the child sees it; one that takes them after
    /// finds the child there.
    fn new(parent: &Context, requested_deadline: Option<Instant>, shared: bool) -> Arc<Self> {
        let parent = &parent.node;
        let inherited = parent.as_ref().and_then(|parent| parent.deadline);
        let own_deadline = requested_deadline.filter(|&deadline| inherited.is_none_or(|inherited| deadline < inherited));
        let node = Arc::new(Self {
            ended: AtomicBool::new(false),
            reason: OnceLock::new(),
            shared,
            deadline: own_deadline.or(inherited),
            own_deadline,
            parent: parent.clone(),
            registration: OnceLock::new(),
            children: Sharded::default(),
            waiters: Sharded::default(),
            timer: Mutex::new(None),
            after_func: Mutex::new(None),
            done: OnceLock::new(),
        });
        if let Some(parent) = parent {
            let (shard, children) = parent.children.mine(parent.shared);
            let key = lock(children).insert(Arc::downgrade(&node));
            let _ = node.registration.set((shard, key));
            fence(Ordering::SeqCst);
            if parent.err().is_some() {
                let (reason, cause) = parent.reason.get().cloned().expect("an ended context has its reason");
                node.cancel(reason, cause);
            }
        }
        if own_deadline.is_some_and(|deadline| deadline <= Instant::now()) {
            node.cancel(CtxError::DeadlineExceeded, None);
        }
        node
    }

    /// Go `removeChild`.
    fn detach(&self) {
        let (Some(parent), Some(&(shard, key))) = (&self.parent, self.registration.get()) else {
            return;
        };
        let Some(children) = parent.children.at(shard) else {
            return;
        };
        let mut children = lock(children);
        // A cancel may have taken the child, and a later one its number.
        if children.get_mut(key).is_some_and(|child| std::ptr::eq(child.as_ptr(), self)) {
            children.remove(key);
        }
    }

    /// Go `cancelCtx.cancel`: the descendants get the same reason and cause.
    /// Whether this call is the one that ended the context.
    fn cancel(&self, reason: CtxError, cause: Option<Cause>) -> bool {
        if self.reason.set((reason, cause.clone())).is_err() {
            return false;
        }
        self.ended.store(true, Ordering::SeqCst);
        fence(Ordering::SeqCst);
        if let Some(done) = self.done.get() {
            done.close();
        }
        for waiters in self.waiters.lists() {
            let waiters = lock(waiters).take();
            waiters.into_values().for_each(std::task::Waker::wake);
        }
        self.detach();
        let after_func = lock(&self.after_func).take();
        if let Some(start) = after_func {
            start();
        }
        let deadline = lock(&self.timer).take();
        if let Some(deadline) = deadline {
            timer::remove(deadline, self.id());
        }
        for children in self.children.lists() {
            let children = lock(children).take();
            for child in children.into_values().filter_map(|child| child.upgrade()) {
                child.cancel(reason, cause.clone());
            }
        }
        true
    }

    /// Go `ctx.Err()`. Go's runtime timer cancels a context at its deadline;
    /// here whoever asks after it does, on the highest ancestor whose own
    /// deadline passed.
    fn err(&self) -> Option<CtxError> {
        if !self.has_ended() {
            let now = self.deadline.map(|_| Instant::now())?;
            if self.deadline? > now {
                return None;
            }
            let mut expired = self;
            let mut ancestor = Some(self);
            while let Some(node) = ancestor {
                if node.own_deadline.is_some_and(|deadline| now >= deadline) {
                    expired = node;
                }
                ancestor = node.parent.as_deref();
            }
            expired.cancel(CtxError::DeadlineExceeded, None);
            // Another goroutine's cancel may still be on its way down here.
            self.cancel(CtxError::DeadlineExceeded, None);
        }
        self.reason.get().map(|(reason, _)| *reason)
    }

    /// Has [`timer`] end this context, and its ancestors, at their deadlines.
    fn arm_timers(self: &Arc<Self>) {
        let mut node = Some(self);
        while let Some(current) = node.filter(|node| node.deadline.is_some()) {
            if let Some(deadline) = current.own_deadline {
                if deadline <= Instant::now() {
                    current.cancel(CtxError::DeadlineExceeded, None);
                } else {
                    let mut armed = lock(&current.timer);
                    // A cancel sets the flag before it takes the timer.
                    if armed.is_none() && !current.has_ended() {
                        timer::insert(deadline, current);
                        *armed = Some(deadline);
                    }
                }
            }
            node = current.parent.as_ref();
        }
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        if !*self.ended.get_mut() {
            self.detach();
        }
        let deadline = self.timer.get_mut().unwrap_or_else(PoisonError::into_inner).take();
        if let Some(deadline) = deadline {
            timer::remove(deadline, self.id());
        }
    }
}

struct ValueNode {
    key: TypeId,
    value: Arc<dyn Any + Send + Sync>,
    parent: Option<Arc<ValueNode>>,
}

/// Go `context.Context`: cancellation, a deadline and values.
#[derive(Clone, Default)]
pub struct Context {
    node: Option<Arc<Node>>,
    values: Option<Arc<ValueNode>>,
}

impl std::fmt::Debug for Context {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("Context").field("err", &self.err()).finish_non_exhaustive()
    }
}

/// Go `context.CancelFunc`.
#[derive(Clone)]
pub struct CancelFunc {
    node: Arc<Node>,
}

impl CancelFunc {
    /// Cancels the context and its descendants (Go's `cancel()`).
    pub fn cancel(&self) {
        self.cancel_first();
    }

    /// [`Self::cancel`], and whether this call is the one that ended the
    /// context: among concurrent failures, the one the others were stopped by.
    pub fn cancel_first(&self) -> bool {
        self.node.cancel(CtxError::Canceled, None)
    }
}

/// Go `context.CancelCauseFunc`.
#[derive(Clone)]
pub struct CancelCauseFunc {
    node: Arc<Node>,
}

impl CancelCauseFunc {
    /// Cancels the context and its descendants with `cause` (Go's
    /// `cancel(cause)`; a `None` cause is `context.Canceled`).
    pub fn cancel(&self, cause: Option<Cause>) {
        self.node.cancel(CtxError::Canceled, cause);
    }
}

/// The `stop` function of Go `context.AfterFunc`. Dropping it also stops the
/// call: the context does not keep it.
#[must_use]
pub struct AfterFunc {
    node: Arc<Node>,
}

impl AfterFunc {
    /// Go `stop()`: whether it stopped the call, which had not started.
    pub fn stop(self) -> bool {
        let stopped = lock(&self.node.after_func).take().is_some();
        self.node.cancel(CtxError::Canceled, None);
        stopped
    }
}

impl Context {
    /// Go `context.Background()`: never done.
    #[must_use]
    pub const fn background() -> Self {
        Self { node: None, values: None }
    }

    fn child(&self, node: &Arc<Node>) -> Self {
        Self { node: Some(Arc::clone(node)), values: self.values.clone() }
    }

    /// Go `context.WithCancel(parent)`.
    #[must_use]
    pub fn with_cancel(parent: &Self) -> (Self, CancelFunc) {
        let node = Node::new(parent, None, false);
        (parent.child(&node), CancelFunc { node })
    }

    /// Go `context.WithCancel(context.Background())` of a long-lived owner (a
    /// store) whose context every request in flight derives from and waits
    /// on, on every thread.
    #[must_use]
    pub fn with_cancel_shared() -> (Self, CancelFunc) {
        let node = Node::new(&Self::background(), None, true);
        (Self { node: Some(Arc::clone(&node)), values: None }, CancelFunc { node })
    }

    /// Go `context.WithCancelCause(parent)`.
    #[must_use]
    pub fn with_cancel_cause(parent: &Self) -> (Self, CancelCauseFunc) {
        let node = Node::new(parent, None, false);
        (parent.child(&node), CancelCauseFunc { node })
    }

    /// Go `context.WithDeadline(parent, deadline)`.
    #[must_use]
    pub fn with_deadline(parent: &Self, deadline: Instant) -> (Self, CancelFunc) {
        let node = Node::new(parent, Some(deadline), false);
        (parent.child(&node), CancelFunc { node })
    }

    /// Go `context.WithTimeout(parent, timeout)`.
    #[must_use]
    pub fn with_timeout(parent: &Self, timeout: Duration) -> (Self, CancelFunc) {
        let node = Node::new(parent, Instant::now().checked_add(timeout), false);
        (parent.child(&node), CancelFunc { node })
    }

    /// Not Go: this context's values and the cancellation of its nearest
    /// ancestor without a deadline, but no deadline. TiDB's per-call
    /// deadlines have no Go counterpart (Go's scanner runs on the statement
    /// `ctx`); a scan that pages past one keeps the caller's cancellation
    /// through this. A cancel of the deadline-carrying contexts in between
    /// does not reach it.
    #[must_use]
    pub fn without_deadline(&self) -> Self {
        let mut scope = self.node.clone();
        while let Some(node) = scope.as_ref().filter(|node| node.deadline.is_some()) {
            scope = node.parent.clone();
        }
        let node = Node::new(&Self { node: scope, values: None }, None, false);
        self.child(&node)
    }

    /// Go `context.WithValue(parent, key, val)`, keyed by the key type `K`:
    /// the parent's cancellation, with `val` answering `Value(K)`.
    #[must_use]
    pub fn with_value<K: 'static, V: Any + Send + Sync>(parent: &Self, value: V) -> Self {
        Self {
            node: parent.node.clone(),
            values: Some(Arc::new(ValueNode {
                key: TypeId::of::<K>(),
                value: Arc::new(value),
                parent: parent.values.clone(),
            })),
        }
    }

    /// Go `ctx.Value(key)` for the key type `K`: the nearest value set under
    /// it, if it is a `V`.
    #[must_use]
    pub fn value<K: 'static, V: Any + Send + Sync>(&self) -> Option<&V> {
        let key = TypeId::of::<K>();
        let mut node = self.values.as_deref();
        while let Some(current) = node {
            if current.key == key {
                return current.value.downcast_ref::<V>();
            }
            node = current.parent.as_deref();
        }
        None
    }

    /// Go `context.AfterFunc(ctx, f)`, whose `f` starts a goroutine: `start`
    /// runs on the goroutine that ends the context, or here when it has ended.
    pub fn on_done(&self, start: impl FnOnce() + Send + 'static) -> AfterFunc {
        let node = Node::new(self, None, false);
        let mut start: Option<Box<dyn FnOnce() + Send>> = Some(Box::new(start));
        {
            let mut after_func = lock(&node.after_func);
            // A cancel sets the flag before it takes the function.
            if !node.has_ended() {
                *after_func = start.take();
            }
        }
        match start {
            Some(start) => start(),
            None => node.arm_timers(),
        }
        AfterFunc { node }
    }

    /// Go `ctx.Deadline()`: when the context ends by itself (its own deadline
    /// or an ancestor's), `None` when it does not.
    #[must_use]
    pub fn deadline(&self) -> Option<Instant> {
        self.node.as_ref().and_then(|node| node.deadline)
    }

    /// Go `ctx.Done() != nil`: whether anything can end this context, which
    /// nothing does to `context.Background()`.
    #[must_use]
    pub fn can_end(&self) -> bool {
        self.node.is_some()
    }

    /// Whether the context has been cancelled, without a look at the clock:
    /// for a caller that knows it has no deadline.
    #[inline]
    #[must_use]
    pub fn is_canceled(&self) -> bool {
        self.node.as_ref().is_some_and(|node| node.has_ended())
    }

    /// Go `ctx.Err()`.
    #[inline]
    #[must_use]
    pub fn err(&self) -> Option<CtxError> {
        self.node.as_ref().and_then(|node| node.err())
    }

    /// Go `if err := ctx.Err(); err != nil { return err }`.
    pub fn check(&self) -> Result<(), CtxError> {
        self.err().map_or(Ok(()), Err)
    }

    /// Go `context.Cause(ctx)`: why the context ended, `None` while it has
    /// not.
    #[must_use]
    pub fn cause(&self) -> Option<Cause> {
        let node = self.node.as_ref()?;
        node.err()?;
        let (reason, cause) = node.reason.get()?;
        Some(cause.clone().unwrap_or_else(|| match reason {
            CtxError::Canceled => Arc::clone(&CANCELED),
            CtxError::DeadlineExceeded => Arc::clone(&DEADLINE_EXCEEDED),
        }))
    }

    /// Go `<-ctx.Done()`: resolves once the context ends; `Background()`'s
    /// never does.
    #[must_use]
    pub fn done_async(&self) -> Done {
        Done { node: self.node.clone(), watch_deadline: true, waiter: None }
    }

    /// [`Self::done_async`] for a caller that waits for [`Self::deadline`] itself,
    /// on a timer of its own goroutine: resolves when the context is ended,
    /// not when its deadline passes.
    #[must_use]
    pub fn canceled(&self) -> Done {
        Done { node: self.node.clone(), watch_deadline: false, waiter: None }
    }

    /// The channel an embedder answers `ctx.Done()` with, made by `make` at
    /// the first call; `close` closes it, maybe more than once, when the
    /// context ends. `None` for `context.Background()`, whose channel is nil.
    ///
    /// # Panics
    ///
    /// A context keeps one type of channel.
    pub fn done_channel<T: Send + Sync + 'static>(&self, make: impl FnOnce() -> T, close: fn(&T)) -> Option<&T> {
        let node = self.node.as_ref()?;
        node.arm_timers();
        let done = node.done.get_or_init(|| Box::new(Channel { channel: make(), close }));
        fence(Ordering::SeqCst);
        // A cancel that did not see the channel set the flag before.
        if node.has_ended() {
            done.close();
        }
        Some(done.channel().downcast_ref().expect("a context keeps one type of channel"))
    }

    /// A call Go passes `ctx` to: `call`'s output, or `ctx.Err()` once the
    /// context ends, which drops `call`. A context that has ended starts
    /// nothing.
    ///
    /// # Errors
    ///
    /// The context ended first.
    pub async fn under<T>(&self, call: impl std::future::Future<Output = T>) -> Result<T, CtxError> {
        use std::future::Future as _;
        use std::task::Poll;
        if let Some(error) = self.err() {
            return Err(error);
        }
        let mut call = std::pin::pin!(call);
        let mut done = std::pin::pin!(self.done_async());
        std::future::poll_fn(|cx| match call.as_mut().poll(cx) {
            Poll::Ready(output) => Poll::Ready(Ok(output)),
            Poll::Pending => done.as_mut().poll(cx).map(|()| Err(self.err().unwrap_or(CtxError::Canceled))),
        })
        .await
    }
}

/// [`Context::done_async`]'s future.
#[must_use = "a future does nothing unless polled"]
pub struct Done {
    node: Option<Arc<Node>>,
    watch_deadline: bool,
    /// Its place among the context's waiters, from the first poll on.
    waiter: Option<(usize, usize)>,
}

impl std::future::Future for Done {
    type Output = ();

    fn poll(self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<()> {
        use std::task::Poll;
        let this = self.get_mut();
        let Some(node) = &this.node else {
            return Poll::Pending;
        };
        if this.watch_deadline {
            node.arm_timers();
        }
        if !node.has_ended() {
            match this.waiter {
                None => {
                    let (shard, waiters) = node.waiters.mine(node.shared);
                    this.waiter = Some((shard, lock(waiters).insert(cx.waker().clone())));
                }
                Some((shard, key)) => {
                    if let Some(waker) = node.waiters.at(shard).map(lock).as_mut().and_then(|waiters| waiters.get_mut(key)) {
                        waker.clone_from(cx.waker());
                    }
                }
            }
            fence(Ordering::SeqCst);
        }
        // A cancel that did not see the waiter set the flag before.
        if node.has_ended() {
            // The cancel empties the lists: the place is no longer its own.
            this.node = None;
            this.waiter = None;
            return Poll::Ready(());
        }
        Poll::Pending
    }
}

/// A wait that ends leaves nothing on a context that outlives it.
impl Drop for Done {
    fn drop(&mut self) {
        let (Some(node), Some((shard, key))) = (&self.node, self.waiter) else {
            return;
        };
        let Some(waiters) = node.waiters.at(shard) else {
            return;
        };
        let mut waiters = lock(waiters);
        if !node.has_ended() {
            waiters.remove(key);
        }
    }
}

/// The goroutine that ends contexts at their deadlines (Go's runtime timers),
/// for the contexts something waits on.
mod timer {
    use std::collections::BTreeMap;
    use std::sync::{Arc, Condvar, LazyLock, Mutex, Weak};
    use std::time::Instant;

    use super::{lock, CtxError, Node, PoisonError};

    #[derive(Default)]
    struct State {
        timers: BTreeMap<(Instant, usize), Weak<Node>>,
        /// The worker wakes at this instant or earlier, even if the timer has
        /// been removed since.
        wake_at: Option<Instant>,
    }

    #[derive(Default)]
    struct Scheduler {
        state: Mutex<State>,
        changed: Condvar,
    }

    static SCHEDULER: LazyLock<Scheduler> = LazyLock::new(|| {
        std::thread::Builder::new()
            .name("context-deadlines".to_owned())
            .spawn(|| SCHEDULER.run())
            .expect("the context deadline thread starts");
        Scheduler::default()
    });

    pub(super) fn insert(deadline: Instant, node: &Arc<Node>) {
        let mut state = lock(&SCHEDULER.state);
        state.timers.insert((deadline, node.id()), Arc::downgrade(node));
        if state.wake_at.is_none_or(|current| deadline < current) {
            state.wake_at = Some(deadline);
            drop(state);
            SCHEDULER.changed.notify_one();
        }
    }

    pub(super) fn remove(deadline: Instant, id: usize) {
        lock(&SCHEDULER.state).timers.remove(&(deadline, id));
    }

    #[cfg(test)]
    pub(super) fn contains(deadline: Instant, id: usize) -> bool {
        lock(&SCHEDULER.state).timers.contains_key(&(deadline, id))
    }

    impl Scheduler {
        fn next(&self) -> Weak<Node> {
            let mut state = lock(&self.state);
            loop {
                let Some((&(deadline, _), _)) = state.timers.first_key_value() else {
                    state.wake_at = None;
                    state = self.changed.wait(state).unwrap_or_else(PoisonError::into_inner);
                    continue;
                };
                let wait = deadline.saturating_duration_since(Instant::now());
                if wait.is_zero() {
                    return state.timers.pop_first().expect("the first timer is there").1;
                }
                state.wake_at = Some(deadline);
                state = self.changed.wait_timeout(state, wait).unwrap_or_else(PoisonError::into_inner).0;
            }
        }

        fn run(&self) {
            loop {
                // A cancel removes timers too, so it runs outside the lock.
                if let Some(node) = self.next().upgrade() {
                    node.cancel(CtxError::DeadlineExceeded, None);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests;

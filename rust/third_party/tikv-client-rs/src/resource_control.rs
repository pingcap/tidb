//! Native deterministic accounting from client-go's `internal/resourcecontrol`.

use std::any::Any;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::RwLock;
use std::time::Duration;

use async_trait::async_trait;
use prost::Message;

use crate::kv::AccessLocationType;
use crate::proto::{coprocessor, kvrpcpb, resource_manager};
use crate::store::{CoprocessorStreamResponse, Request};
use crate::Result;

/// client-go `tikvrpc.ResourceControlContextProvider`: the statement's
/// overrides, the resource group (empty for the request's own) and the
/// priority, asked when a new batch is made. It is called concurrently, also
/// by background commit work.
#[derive(Clone)]
pub struct ResourceControlContextProvider(Arc<dyn Fn() -> (String, u64) + Send + Sync>);

impl ResourceControlContextProvider {
    pub fn new(provider: impl Fn() -> (String, u64) + Send + Sync + 'static) -> Self {
        Self(Arc::new(provider))
    }

    /// client-go `ResourceControlContextProvider.Context`: the overrides over
    /// `base`, before the request enters resource control. An empty group
    /// bypasses resource control, including its accounting.
    #[must_use]
    pub fn context(&self, base: &str) -> kvrpcpb::ResourceControlContext {
        let mut context =
            kvrpcpb::ResourceControlContext { resource_group_name: base.to_owned(), ..Default::default() };
        if !base.is_empty() {
            let (group, priority) = (self.0)();
            if !group.is_empty() {
                context.resource_group_name = group;
            }
            context.override_priority = priority;
        }
        context
    }
}

/// The resource group a request is made for: its owner's, and the statement's
/// overrides of it.
#[derive(Clone, Copy, Default)]
pub(crate) struct ResourceGroup<'a> {
    pub(crate) name: Option<&'a str>,
    pub(crate) provider: Option<&'a ResourceControlContextProvider>,
}

/// Source RU pre-charge inputs translated from Rust's typed request and route
/// boundaries. A write byte count of `None` denotes a read request.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RequestInfo {
    pub write_bytes: Option<u64>,
    pub store_id: u64,
    pub replica_number: i64,
    pub request_size: u64,
    pub access_location: AccessLocationType,
    pub predicted_read_bytes: u64,
    pub is_coprocessor: bool,
    pub bypass: bool,
}

impl RequestInfo {
    /// Creates precomputed source admission information. `None` represents a
    /// read request; `Some(0)` remains a zero-byte write.
    pub fn new(write_bytes: Option<u64>, store_id: u64, replica_number: i64, bypass: bool) -> Self {
        Self {
            write_bytes,
            store_id,
            replica_number,
            request_size: 0,
            access_location: AccessLocationType::Unknown,
            predicted_read_bytes: 0,
            is_coprocessor: false,
            bypass,
        }
    }

    /// Go `resourcecontrol.MakeRequestInfo`: extract fields from the
    /// concrete typed TiKV request. Route-owned replica/location fields and
    /// the caller's predicted read hint are installed by `select` after this
    /// request-local extraction step.
    pub(crate) fn from_store_request(request: &dyn Request) -> Self {
        let context = request.tikv_context();
        let store_id = context
            .and_then(|context| context.peer.as_ref())
            .map_or(0, |peer| peer.store_id);
        let bypass = should_bypass(request);
        let request_size = request.network_request_size();
        let is_coprocessor = request.is_resource_control_coprocessor();
        if !request.is_resource_control_write() {
            return Self {
                write_bytes: None,
                store_id,
                replica_number: 0,
                request_size,
                access_location: AccessLocationType::Unknown,
                predicted_read_bytes: 0,
                is_coprocessor,
                bypass,
            };
        }

        // Go `MakeRequestInfo` runs before `codecV2.EncodeRequest`. Native
        // transactions retain physical keys, so charge their logical lengths.
        let prefix = context
            .filter(|context| context.api_version == kvrpcpb::ApiVersion::V2 as i32)
            .and_then(|context| match context.keyspace.as_ref() {
                Some(kvrpcpb::context::Keyspace::KeyspaceId(id)) => Some(*id),
                _ => None,
            })
            .and_then(|id| crate::request::ApiV2Codec::new(crate::request::KeyMode::Txn, id).ok())
            .map(|codec| codec.prefix());
        let logical_len = |key: &[u8]| {
            prefix
                .as_ref()
                .and_then(|prefix| key.strip_prefix(prefix.as_slice()))
                .unwrap_or(key)
                .len()
        };
        let write_bytes =
            if let Some(prewrite) = request.as_any().downcast_ref::<kvrpcpb::PrewriteRequest>() {
                prewrite
                    .mutations
                    .iter()
                    .map(|mutation| (logical_len(&mutation.key) + mutation.value.len()) as u64)
                    .sum::<u64>()
                    + logical_len(&prewrite.primary_lock) as u64
                    + prewrite
                        .secondaries
                        .iter()
                        .map(|key| logical_len(key) as u64)
                        .sum::<u64>()
            } else if let Some(commit) = request.as_any().downcast_ref::<kvrpcpb::CommitRequest>() {
                commit.keys.iter().map(|key| logical_len(key) as u64).sum()
            } else {
                0
            };
        Self {
            write_bytes: Some(write_bytes),
            store_id,
            replica_number: 0,
            request_size,
            access_location: AccessLocationType::Unknown,
            predicted_read_bytes: 0,
            is_coprocessor: false,
            bypass,
        }
    }

    pub fn is_write(&self) -> bool {
        self.write_bytes.is_some()
    }
    pub fn write_bytes(&self) -> u64 {
        self.write_bytes.unwrap_or_default()
    }

    pub fn replica_number(&self) -> i64 {
        self.replica_number
    }

    pub fn bypass(&self) -> bool {
        self.bypass
    }

    pub fn store_id(&self) -> u64 {
        self.store_id
    }

    pub fn request_size(&self) -> u64 {
        self.request_size
    }

    pub fn access_location_type(&self) -> AccessLocationType {
        self.access_location
    }

    pub fn predicted_read_bytes(&self) -> u64 {
        self.predicted_read_bytes
    }

    pub fn is_cop(&self) -> bool {
        self.is_coprocessor
    }
}

pub(crate) fn should_bypass(request: &dyn Request) -> bool {
    let request_source = request
        .tikv_context()
        .map_or("", |context| context.request_source.as_str());
    if cfg!(feature = "nextgen")
        && request_source.contains("stats")
        && request.resource_control_coprocessor_type() == Some(104)
    {
        return true;
    }
    request_source.contains("internal_others")
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ResponseInfo {
    pub read_bytes: u64,
    pub kv_cpu: Duration,
    pub response_size: u64,
}

pub(crate) enum Response<'a> {
    Cop(&'a coprocessor::Response),
    CopStream(Option<&'a coprocessor::Response>),
    Get(&'a kvrpcpb::GetResponse),
    BatchGet(&'a kvrpcpb::BatchGetResponse),
    Scan(&'a kvrpcpb::ScanResponse),
}

impl ResponseInfo {
    pub(crate) fn from_response(response: Response<'_>) -> Self {
        Self::from_response_sized(response, None)
    }

    /// [`Self::from_response`] for a response whose encoded size the caller
    /// has already measured (`network_response_size`, the same
    /// `encoded_len`), so it is not measured twice.
    fn from_response_sized(response: Response<'_>, encoded_len: Option<u64>) -> Self {
        let size_of = |measure: &dyn Fn() -> usize| encoded_len.unwrap_or_else(|| measure() as u64);
        match response {
            Response::Cop(response) => {
                let details = response.exec_details_v2.as_deref();
                let mut read_bytes = details
                    .and_then(|details| details.scan_detail_v2.as_ref())
                    .map(scan_read_bytes)
                    .unwrap_or(response.data.len() as u64);
                let mut kv_cpu_duration = kv_cpu(details, response.exec_details.as_ref());
                for task in &response.batch_responses {
                    let task_details = task.exec_details_v2.as_deref();
                    read_bytes = read_bytes.wrapping_add(
                        task_details
                            .and_then(|details| details.scan_detail_v2.as_ref())
                            .map(scan_read_bytes)
                            .unwrap_or(task.data.len() as u64),
                    );
                    kv_cpu_duration =
                        wrapping_duration_add(kv_cpu_duration, kv_cpu(task_details, None));
                }
                Self {
                    read_bytes,
                    kv_cpu: kv_cpu_duration,
                    response_size: size_of(&|| response.encoded_len()),
                }
            }
            Response::CopStream(response) => {
                let Some(response) = response else {
                    return Self::default();
                };
                let details = response.exec_details_v2.as_deref();
                Self {
                    read_bytes: details
                        .and_then(|details| details.scan_detail_v2.as_ref())
                        .map(scan_read_bytes)
                        .unwrap_or(response.data.len() as u64),
                    kv_cpu: kv_cpu(details, response.exec_details.as_ref()),
                    // `tikvrpc.Response.GetSize` does not include the
                    // CopStream wrapper even though its embedded first
                    // response supplies bytes and execution details.
                    response_size: 0,
                }
            }
            Response::Get(response) => Self::from_details(
                response.exec_details_v2.as_deref(),
                size_of(&|| response.encoded_len()) as usize,
            ),
            Response::BatchGet(response) => Self::from_details(
                response.exec_details_v2.as_deref(),
                size_of(&|| response.encoded_len()) as usize,
            ),
            Response::Scan(response) => {
                let response_size = size_of(&|| response.encoded_len());
                Self {
                    // client-go has no execution details for ScanResponse, so
                    // it uses the encoded response as its best read-byte
                    // estimate.
                    read_bytes: response_size,
                    response_size,
                    ..Self::default()
                }
            }
        }
    }

    /// Extracts source response accounting from an erased physical RPC response.
    /// Unsupported commands deliberately settle with zero values, matching
    /// client-go's `MakeResponseInfo` default case.
    pub(crate) fn from_dispatch_response(response: &dyn Any) -> Self {
        Self::from_dispatch_response_with_size(response, None)
    }

    /// [`Self::from_dispatch_response`] for a response whose encoded size the
    /// traffic accounting has already measured.
    pub(crate) fn from_dispatch_response_with_size(response: &dyn Any, encoded_len: Option<u64>) -> Self {
        if let Some(response) = response.downcast_ref::<coprocessor::Response>() {
            Self::from_response_sized(Response::Cop(response), encoded_len)
        } else if let Some(response) = response.downcast_ref::<CoprocessorStreamResponse>() {
            // Its size is never the wrapper's (see `from_response_sized`).
            Self::from_response(Response::CopStream(response.first.as_ref()))
        } else if let Some(response) = response.downcast_ref::<kvrpcpb::GetResponse>() {
            Self::from_response_sized(Response::Get(response), encoded_len)
        } else if let Some(response) = response.downcast_ref::<kvrpcpb::BatchGetResponse>() {
            Self::from_response_sized(Response::BatchGet(response), encoded_len)
        } else if let Some(response) = response.downcast_ref::<kvrpcpb::ScanResponse>() {
            Self::from_response_sized(Response::Scan(response), encoded_len)
        } else {
            Self::default()
        }
    }

    fn from_details(details: Option<&kvrpcpb::ExecDetailsV2>, size: usize) -> Self {
        Self {
            read_bytes: details
                .and_then(|details| details.scan_detail_v2.as_ref())
                .map(scan_read_bytes)
                .unwrap_or_default(),
            kv_cpu: kv_cpu(details, None),
            response_size: size as u64,
        }
    }

    pub fn read_bytes(&self) -> u64 {
        self.read_bytes
    }

    pub fn kv_cpu(&self) -> Duration {
        self.kv_cpu
    }

    pub const fn succeed(&self) -> bool {
        true
    }

    pub fn response_size(&self) -> u64 {
        self.response_size
    }
}

/// Result of source PD admission before a physical TiKV RPC.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RequestWaitResult {
    pub consumption: resource_manager::Consumption,
    pub penalty: Option<resource_manager::Consumption>,
    pub wait_duration: Duration,
    pub priority: u64,
}

/// Result of source PD settlement after a physical TiKV RPC response.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ResponseWaitResult {
    pub consumption: resource_manager::Consumption,
    pub wait_duration: Duration,
}

/// PD-backed resource-group admission and settlement controller.
///
/// This is the native counterpart of client-go's
/// `ResourceGroupKVInterceptor`. Implementations may wait for tokens and
/// return an error before dispatch; a successful TiKV response is always
/// settled through [`ResourceGroupController::on_response_wait`].
///
/// A `try_..._sync` method answers for a request that waits for nothing,
/// without `async_trait`'s `BoxFuture` allocation; `None` leaves it to the
/// method it is named after.
#[async_trait]
pub trait ResourceGroupController: Send + Sync {
    fn try_on_request_wait_sync(
        &self,
        _resource_group_name: &str,
        _request: RequestInfo,
    ) -> Option<Result<RequestWaitResult>> {
        None
    }

    async fn on_request_wait(
        &self,
        resource_group_name: &str,
        request: RequestInfo,
    ) -> Result<RequestWaitResult>;

    /// Settlement that never waits, client-go's `OnResponse`: a transaction
    /// file's commit.
    fn on_response(
        &self,
        resource_group_name: &str,
        request: RequestInfo,
        response: ResponseInfo,
    ) -> Result<ResponseWaitResult>;

    /// A controller that never waits keeps the defaults, which settle through
    /// [`ResourceGroupController::on_response`].
    fn try_on_response_wait_sync(
        &self,
        resource_group_name: &str,
        request: RequestInfo,
        response: ResponseInfo,
    ) -> Option<Result<ResponseWaitResult>> {
        Some(self.on_response(resource_group_name, request, response))
    }

    /// client-go's `OnResponseWait`, for a dispatched RPC.
    async fn on_response_wait(
        &self,
        resource_group_name: &str,
        request: RequestInfo,
        response: ResponseInfo,
    ) -> Result<ResponseWaitResult> {
        self.on_response(resource_group_name, request, response)
    }

    fn try_is_background_request_sync(&self, _resource_group_name: &str, _request_source: &str) -> Option<bool> {
        Some(false)
    }

    /// Background work is charged and reported by TiKV itself, so client-go
    /// bypasses controller-side admission and settlement for it.
    async fn is_background_request(&self, resource_group_name: &str, request_source: &str) -> bool {
        self.try_is_background_request_sync(resource_group_name, request_source).unwrap_or(false)
    }
}

pub type ResourceGroupControllerHandle = Arc<dyn ResourceGroupController>;

#[derive(Default)]
struct GlobalResourceControl {
    enabled: bool,
    controller: Option<ResourceGroupControllerHandle>,
}

pub(crate) struct GlobalControllerBox(pub(crate) ResourceGroupControllerHandle);

static GLOBAL_RESOURCE_CONTROL_ACTIVE: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// client-go `client.ResourceControlSwitch`, read without the slot's lock:
/// a store's own controller ([`StoreResourceControl`]) charges only while it
/// is on, as the global one does.
static RESOURCE_CONTROL_SWITCH: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

fn global_resource_control() -> &'static RwLock<GlobalResourceControl> {
    static RESOURCE_CONTROL: OnceLock<RwLock<GlobalResourceControl>> = OnceLock::new();
    RESOURCE_CONTROL.get_or_init(|| RwLock::new(GlobalResourceControl::default()))
}

pub(crate) fn global_controller_cache() -> &'static arc_swap::ArcSwapOption<GlobalControllerBox> {
    static CACHE: OnceLock<arc_swap::ArcSwapOption<GlobalControllerBox>> = OnceLock::new();
    CACHE.get_or_init(arc_swap::ArcSwapOption::empty)
}

fn publish_global_controller_cache(guard: &GlobalResourceControl) {
    let active = guard
        .enabled
        .then(|| {
            guard
                .controller
                .as_ref()
                .map(|c| Arc::new(GlobalControllerBox(c.clone())))
        })
        .flatten();
    let is_active = active.is_some();
    global_controller_cache().store(active);
    GLOBAL_CONTROLLER_GENERATION.fetch_add(1, std::sync::atomic::Ordering::Release);
    GLOBAL_RESOURCE_CONTROL_ACTIVE.store(is_active, std::sync::atomic::Ordering::Release);
}

/// Bumped by every publication of the process-wide controller, so a thread
/// knows when its own handle to it is stale.
static GLOBAL_CONTROLLER_GENERATION: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// Enables the process-wide source-compatible resource-control dispatch path.
pub fn enable_resource_control() {
    let mut guard = global_resource_control().write().unwrap();
    guard.enabled = true;
    RESOURCE_CONTROL_SWITCH.store(true, std::sync::atomic::Ordering::Release);
    publish_global_controller_cache(&guard);
}

/// Disables the process-wide source-compatible resource-control dispatch path.
pub fn disable_resource_control() {
    let mut guard = global_resource_control().write().unwrap();
    guard.enabled = false;
    RESOURCE_CONTROL_SWITCH.store(false, std::sync::atomic::Ordering::Release);
    publish_global_controller_cache(&guard);
}

/// Whether the process-wide resource-control dispatch path is enabled.
pub fn resource_control_enabled() -> bool {
    global_resource_control().read().unwrap().enabled
}

/// Installs the controller used by enabled process-wide resource control.
pub fn set_resource_control_interceptor(controller: ResourceGroupControllerHandle) {
    let mut guard = global_resource_control().write().unwrap();
    guard.controller = Some(controller);
    publish_global_controller_cache(&guard);
}

/// Removes the controller used by process-wide resource control.
pub fn unset_resource_control_interceptor() {
    let mut guard = global_resource_control().write().unwrap();
    guard.controller = None;
    publish_global_controller_cache(&guard);
}

/// One store's resource-control interceptor: client-go's
/// `client.ResourceControlInterceptor` scoped to the store whose RPC client
/// (`interceptedClient`, here the store's PD client, which owns its TiKV
/// clients) sends the request, instead of the package-wide value.
///
/// client-go keeps one interceptor per process because Go TiDB serves one
/// keyspace per process. A multi-keyspace process has one controller per
/// keyspace, each reporting its keyspace's RU to PD and applying its
/// keyspace's limits, so the controller has to come from the store the
/// request is sent through. Every plan built over the store's PD client
/// carries this slot ([`crate::request::PlanBuilder::new`]) and reads it at
/// each dispatch attempt, as client-go reads its interceptor per RPC, so a
/// controller installed, replaced or removed later, or a switch flipped
/// later, applies to plans already built. The global slot stays the
/// fallback for stores without a controller. The process switch
/// ([`enable_resource_control`]) governs both.
#[derive(Clone, Default)]
pub struct StoreResourceControl(Arc<RwLock<Option<Arc<ResourceGroupControllerHandle>>>>);

impl StoreResourceControl {
    /// Installs (or with `None` removes) the store's controller.
    pub fn set(&self, controller: Option<ResourceGroupControllerHandle>) {
        *self.0.write().unwrap_or_else(std::sync::PoisonError::into_inner) = controller.map(Arc::new);
    }

    /// The store's controller while the process switch is on.
    pub fn controller(&self) -> Option<ResourceGroupControllerHandle> {
        self.shared_controller().map(|handle| (*handle).clone())
    }

    /// Keep one handle across admission, the RPC and its response. Wrap
    /// the controller once on publication, not once per send.
    pub(crate) fn shared_controller(&self) -> Option<Arc<ResourceGroupControllerHandle>> {
        if !RESOURCE_CONTROL_SWITCH.load(std::sync::atomic::Ordering::Acquire) {
            return None;
        }
        self.0
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

impl std::fmt::Debug for StoreResourceControl {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let installed = self
            .0
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_some();
        f.debug_struct("StoreResourceControl")
            .field("installed", &installed)
            .finish()
    }
}

/// client-go's `ResourceControlInterceptor.Load()`, read by every send.
///
/// Go loads a pointer. Cloning the published `Arc` instead wrote one
/// reference count from every sender on every core; each thread now holds
/// its own handle to the published controller (one allocation per thread per
/// publication), so a send's clone and drop stay on the sending thread's
/// cache line. A publication is seen as soon as before: the generation is
/// bumped after the controller is stored.
pub(crate) fn global_controller() -> Option<Arc<ResourceGroupControllerHandle>> {
    if !GLOBAL_RESOURCE_CONTROL_ACTIVE.load(std::sync::atomic::Ordering::Acquire) {
        return None;
    }
    thread_local! {
        static LOCAL: std::cell::RefCell<Option<(u64, Option<Arc<ResourceGroupControllerHandle>>)>> =
            const { std::cell::RefCell::new(None) };
    }
    let load = || {
        global_controller_cache()
            .load()
            .as_ref()
            .map(|boxed| Arc::new(boxed.0.clone()))
    };
    let generation = GLOBAL_CONTROLLER_GENERATION.load(std::sync::atomic::Ordering::Acquire);
    LOCAL
        .try_with(|local| {
            let mut local = local.borrow_mut();
            if let Some((seen, handle)) = local.as_ref() {
                if *seen == generation {
                    return handle.clone();
                }
            }
            let handle = load();
            *local = Some((generation, handle.clone()));
            handle
        })
        .unwrap_or_else(|_| load())
}

/// The resource group a request is charged to and its controller. The group
/// name is the request's own (client-go passes the `resourceGroupName`
/// string header to `OnRequestWait`/`OnResponseWait`), borrowed rather than
/// copied for every send.
pub(crate) struct SelectedResourceControl<'a, 'n> {
    pub resource_group_name: std::borrow::Cow<'n, str>,
    pub controller: &'a dyn ResourceGroupController,
    pub request: RequestInfo,
    /// The group is not cached, so whether this is a background request is
    /// still to be asked ([`ResourceGroupController::is_background_request`]).
    pub maybe_background: bool,
}

/// `response` as the wait for its tokens can hold it across threads: the kinds
/// that report read bytes, the only ones that can owe that many.
fn sendable_response(
    response: Box<dyn std::any::Any>,
) -> std::result::Result<Box<dyn std::any::Any + Send>, Box<dyn std::any::Any>> {
    let response = match response.downcast::<coprocessor::Response>() {
        Ok(response) => return Ok(response),
        Err(response) => response,
    };
    let response = match response.downcast::<kvrpcpb::GetResponse>() {
        Ok(response) => return Ok(response),
        Err(response) => response,
    };
    let response = match response.downcast::<kvrpcpb::BatchGetResponse>() {
        Ok(response) => return Ok(response),
        Err(response) => response,
    };
    response.downcast::<kvrpcpb::ScanResponse>().map(|response| response as _)
}

impl<'a> SelectedResourceControl<'a, '_> {
    /// client-go's `OnResponseWait` for a response that waits for no tokens.
    /// `Err` is one that does: the caller awaits
    /// [`ResourceGroupController::on_response_wait`] with it.
    #[allow(clippy::type_complexity)]
    pub(crate) fn settle_at_once(
        &self,
        response: Box<dyn Any>,
        info: ResponseInfo,
    ) -> std::result::Result<(Box<dyn Any>, Result<ResponseWaitResult>), Box<dyn Any + Send>> {
        let group = &self.resource_group_name;
        if let Some(settlement) = self.controller.try_on_response_wait_sync(group, self.request, info) {
            return Ok((response, settlement));
        }
        let response = match sendable_response(response) {
            Ok(response) => return Err(response),
            Err(response) => response,
        };
        Ok((response, self.controller.on_response(group, self.request, info)))
    }

    /// This selection holding its own copy of the group name, for a caller
    /// that changes the request while the selection is alive.
    pub(crate) fn into_owned_name(self) -> SelectedResourceControl<'a, 'static> {
        SelectedResourceControl {
            resource_group_name: std::borrow::Cow::Owned(self.resource_group_name.into_owned()),
            controller: self.controller,
            request: self.request,
            maybe_background: self.maybe_background,
        }
    }
}

pub(crate) fn select<'a, 'n>(
    controller: &'a ResourceGroupControllerHandle,
    request: &'n dyn Request,
    replica_number: i64,
    access_location: AccessLocationType,
    predicted_read_bytes: u64,
) -> Option<SelectedResourceControl<'a, 'n>> {
    let resource_group_name = request.resource_group_name()?;
    let request_source = request
        .tikv_context()
        .map_or("", |context| context.request_source.as_str());
    let background = controller.try_is_background_request_sync(resource_group_name, request_source);
    if background == Some(true) {
        return None;
    }
    let mut request_info = RequestInfo::from_store_request(request);
    request_info.replica_number = replica_number;
    request_info.access_location = match access_location {
        AccessLocationType::LocalZone => AccessLocationType::LocalZone,
        AccessLocationType::CrossZone => AccessLocationType::CrossZone,
        AccessLocationType::Unknown | AccessLocationType::Other(_) => AccessLocationType::Unknown,
    };
    if !request_info.is_write() {
        request_info.predicted_read_bytes = predicted_read_bytes;
    }
    (!request_info.bypass).then_some(SelectedResourceControl {
        resource_group_name: std::borrow::Cow::Borrowed(resource_group_name),
        controller: controller.as_ref(),
        request: request_info,
        maybe_background: background.is_none(),
    })
}

fn scan_read_bytes(detail: &kvrpcpb::ScanDetailV2) -> u64 {
    if cfg!(feature = "nextgen") {
        detail
            .total_versions_size
            .max(detail.processed_versions_size)
    } else {
        detail.processed_versions_size
    }
}

fn kv_cpu(
    details_v2: Option<&kvrpcpb::ExecDetailsV2>,
    legacy_details: Option<&kvrpcpb::ExecDetails>,
) -> Duration {
    if let Some(detail) = details_v2.and_then(|details| details.time_detail_v2.as_ref()) {
        Duration::from_nanos(detail.process_wall_time_ns)
    } else if let Some(detail) = details_v2.and_then(|details| details.time_detail.as_ref()) {
        Duration::from_nanos(detail.process_wall_time_ms.wrapping_mul(1_000_000))
    } else if let Some(detail) = legacy_details.and_then(|details| details.time_detail.as_ref()) {
        Duration::from_nanos(detail.process_wall_time_ms.wrapping_mul(1_000_000))
    } else {
        Duration::ZERO
    }
}

fn wrapping_duration_add(left: Duration, right: Duration) -> Duration {
    // Go's time.Duration is an int64 nanosecond count. Rust's native duration
    // is unsigned, so retain the source's low-64-bit arithmetic at this wire
    // boundary; all ordinary nonnegative CPU durations remain unchanged.
    Duration::from_nanos((left.as_nanos() as u64).wrapping_add(right.as_nanos() as u64))
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::store::{BatchCoprocessorStreamRequest, CoprocessorStreamRequest};

    #[derive(Default)]
    struct NoopController {
        background: bool,
    }

    #[async_trait]
    impl ResourceGroupController for NoopController {
        async fn on_request_wait(
            &self,
            _: &str,
            _: RequestInfo,
        ) -> crate::Result<RequestWaitResult> {
            Ok(RequestWaitResult::default())
        }

        fn on_response(
            &self,
            _: &str,
            _: RequestInfo,
            _: ResponseInfo,
        ) -> crate::Result<ResponseWaitResult> {
            Ok(ResponseWaitResult::default())
        }

        fn try_is_background_request_sync(&self, _: &str, _: &str) -> Option<bool> {
            Some(self.background)
        }
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_internal_resourcecontrol_resource_control_test_TestResponseInfoReadBytes() {
        let response = coprocessor::Response {
            exec_details_v2: Some(Box::new(kvrpcpb::ExecDetailsV2 {
                scan_detail_v2: Some(kvrpcpb::ScanDetailV2 {
                    total_versions_size: 100,
                    processed_versions_size: 80,
                    ..Default::default()
                }),
                ..Default::default()
            })),
            ..Default::default()
        };
        let info = ResponseInfo::from_response(Response::Cop(&response));
        assert_eq!(
            info.read_bytes(),
            if cfg!(feature = "nextgen") { 100 } else { 80 }
        );

        if cfg!(feature = "nextgen") {
            let compatibility = coprocessor::Response {
                exec_details_v2: Some(Box::new(kvrpcpb::ExecDetailsV2 {
                    scan_detail_v2: Some(kvrpcpb::ScanDetailV2 {
                        total_versions_size: 80,
                        processed_versions_size: 100,
                        ..Default::default()
                    }),
                    ..Default::default()
                })),
                ..Default::default()
            };
            assert_eq!(
                ResponseInfo::from_response(Response::Cop(&compatibility)).read_bytes(),
                100
            );
        }
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_internal_resourcecontrol_resource_control_test_TestResponseInfoBatchedTasks() {
        let response = coprocessor::Response {
            exec_details_v2: Some(Box::new(kvrpcpb::ExecDetailsV2 {
                scan_detail_v2: Some(kvrpcpb::ScanDetailV2 {
                    processed_versions_size: 80,
                    total_versions_size: 100,
                    ..Default::default()
                }),
                time_detail_v2: Some(kvrpcpb::TimeDetailV2 {
                    process_wall_time_ns: 1_000,
                    ..Default::default()
                }),
                ..Default::default()
            })),
            batch_responses: vec![
                coprocessor::StoreBatchTaskResponse {
                    data: b"data".to_vec().into(),
                    exec_details_v2: Some(Box::new(kvrpcpb::ExecDetailsV2 {
                        scan_detail_v2: Some(kvrpcpb::ScanDetailV2 {
                            processed_versions_size: 10,
                            total_versions_size: 15,
                            ..Default::default()
                        }),
                        time_detail_v2: Some(kvrpcpb::TimeDetailV2 {
                            process_wall_time_ns: 100,
                            ..Default::default()
                        }),
                        ..Default::default()
                    })),
                    ..Default::default()
                },
                coprocessor::StoreBatchTaskResponse {
                    exec_details_v2: Some(Box::new(kvrpcpb::ExecDetailsV2 {
                        scan_detail_v2: Some(kvrpcpb::ScanDetailV2 {
                            processed_versions_size: 20,
                            total_versions_size: 25,
                            ..Default::default()
                        }),
                        time_detail_v2: Some(kvrpcpb::TimeDetailV2 {
                            process_wall_time_ns: 200,
                            ..Default::default()
                        }),
                        ..Default::default()
                    })),
                    ..Default::default()
                },
                coprocessor::StoreBatchTaskResponse {
                    data: b"12345678".to_vec().into(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let info = ResponseInfo::from_response(Response::Cop(&response));
        let expected = if cfg!(feature = "nextgen") {
            100 + 15 + 25 + 8
        } else {
            80 + 10 + 20 + 8
        };
        assert_eq!(info.read_bytes, expected);
        assert_eq!(info.kv_cpu, Duration::from_nanos(1_300));
        assert_eq!(info.response_size, response.encoded_len() as u64);
    }

    #[test]
    fn source_uncovered_response_read_bytes_wrap_like_go_uint64() {
        let response = coprocessor::Response {
            exec_details_v2: Some(Box::new(kvrpcpb::ExecDetailsV2 {
                scan_detail_v2: Some(kvrpcpb::ScanDetailV2 {
                    processed_versions_size: u64::MAX,
                    total_versions_size: u64::MAX,
                    ..Default::default()
                }),
                ..Default::default()
            })),
            batch_responses: vec![coprocessor::StoreBatchTaskResponse {
                data: vec![0].into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        assert_eq!(
            ResponseInfo::from_response(Response::Cop(&response)).read_bytes(),
            0
        );
    }

    #[test]
    fn source_uncovered_batched_kv_cpu_wraps_like_go_duration() {
        let response = coprocessor::Response {
            exec_details_v2: Some(Box::new(kvrpcpb::ExecDetailsV2 {
                time_detail_v2: Some(kvrpcpb::TimeDetailV2 {
                    process_wall_time_ns: u64::MAX,
                    ..Default::default()
                }),
                ..Default::default()
            })),
            batch_responses: vec![coprocessor::StoreBatchTaskResponse {
                exec_details_v2: Some(Box::new(kvrpcpb::ExecDetailsV2 {
                    time_detail_v2: Some(kvrpcpb::TimeDetailV2 {
                        process_wall_time_ns: 1,
                        ..Default::default()
                    }),
                    ..Default::default()
                })),
                ..Default::default()
            }],
            ..Default::default()
        };
        assert_eq!(
            ResponseInfo::from_response(Response::Cop(&response)).kv_cpu(),
            Duration::ZERO
        );
    }

    #[test]
    fn source_response_info_accounts_for_cop_streams() {
        let response = coprocessor::Response {
            exec_details_v2: Some(Box::new(kvrpcpb::ExecDetailsV2 {
                scan_detail_v2: Some(kvrpcpb::ScanDetailV2 {
                    processed_versions_size: 80,
                    total_versions_size: 100,
                    ..Default::default()
                }),
                time_detail_v2: Some(kvrpcpb::TimeDetailV2 {
                    process_wall_time_ns: 1_000,
                    ..Default::default()
                }),
                ..Default::default()
            })),
            ..Default::default()
        };
        let stream = ResponseInfo::from_response(Response::CopStream(Some(&response)));
        assert_eq!(
            stream.read_bytes(),
            if cfg!(feature = "nextgen") { 100 } else { 80 }
        );
        assert_eq!(stream.kv_cpu(), Duration::from_nanos(1_000));
        assert_eq!(stream.response_size(), 0);
        let dispatch_stream =
            CoprocessorStreamResponse::from_first_for_test(Some(response.clone()));
        assert_eq!(
            ResponseInfo::from_dispatch_response(&dispatch_stream),
            stream
        );
        assert_eq!(
            ResponseInfo::from_response(Response::CopStream(None)),
            ResponseInfo::default()
        );
    }

    #[test]
    fn source_response_info_accounts_for_transactional_reads() {
        let details = kvrpcpb::ExecDetailsV2 {
            scan_detail_v2: Some(kvrpcpb::ScanDetailV2 {
                processed_versions_size: 8,
                total_versions_size: 13,
                ..Default::default()
            }),
            time_detail: Some(kvrpcpb::TimeDetail {
                process_wall_time_ms: 2,
                ..Default::default()
            }),
            ..Default::default()
        };
        let get = kvrpcpb::GetResponse {
            value: b"value".to_vec(),
            exec_details_v2: Some(Box::new(details.clone())),
            ..Default::default()
        };
        let batch_get = kvrpcpb::BatchGetResponse {
            exec_details_v2: Some(Box::new(details)),
            ..Default::default()
        };
        let expected_read_bytes = if cfg!(feature = "nextgen") { 13 } else { 8 };
        for info in [
            ResponseInfo::from_response(Response::Get(&get)),
            ResponseInfo::from_response(Response::BatchGet(&batch_get)),
        ] {
            assert_eq!(info.read_bytes, expected_read_bytes);
            assert_eq!(info.kv_cpu, Duration::from_millis(2));
        }

        let scan = kvrpcpb::ScanResponse {
            pairs: vec![kvrpcpb::KvPair {
                key: b"key".to_vec(),
                value: b"value".to_vec(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let info = ResponseInfo::from_response(Response::Scan(&scan));
        assert_eq!(info.read_bytes, scan.encoded_len() as u64);
        assert_eq!(info.kv_cpu, Duration::ZERO);
        assert_eq!(info.response_size, scan.encoded_len() as u64);
    }

    #[test]
    fn source_test_bypass_ruv2_follows_request_info_bypass() {
        let request = kvrpcpb::PrewriteRequest {
            mutations: vec![kvrpcpb::Mutation {
                key: b"key".to_vec(),
                value: b"value".to_vec(),
                ..Default::default()
            }],
            primary_lock: b"primary".to_vec(),
            secondaries: vec![b"secondary".to_vec()],
            context: Some(kvrpcpb::Context {
                peer: Some(crate::proto::metapb::Peer {
                    store_id: 9,
                    ..Default::default()
                }),
                request_source: "tidb_internal_others".to_owned(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let info = RequestInfo::from_store_request(&request);
        assert!(info.is_write());
        assert_eq!(info.write_bytes(), 3 + 5 + 7 + 9);
        assert_eq!(info.store_id, 9);
        assert_eq!(info.request_size, request.encoded_len() as u64);
        assert!(info.bypass);
        assert_eq!(info.access_location, AccessLocationType::Unknown);
        assert_eq!(info.predicted_read_bytes, 0);

        let raw_delete = kvrpcpb::RawDeleteRequest::default();
        assert!(RequestInfo::from_store_request(&raw_delete).is_write());
        let raw_batch_delete = kvrpcpb::RawBatchDeleteRequest::default();
        assert!(!RequestInfo::from_store_request(&raw_batch_delete).is_write());
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_internal_resourcecontrol_resource_control_test_TestMakeRequestInfo() {
        let read = kvrpcpb::BatchGetRequest {
            context: Some(kvrpcpb::Context {
                peer: Some(crate::proto::metapb::Peer {
                    store_id: 1,
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        let info = RequestInfo::from_store_request(&read);
        assert!(!info.is_write());
        assert_eq!(info.write_bytes(), 0);
        assert!(!info.bypass());
        assert_eq!(info.store_id(), 1);
        assert_eq!(info.request_size(), read.encoded_len() as u64);

        let prewrite = kvrpcpb::PrewriteRequest {
            mutations: vec![kvrpcpb::Mutation {
                key: b"foo".to_vec(),
                value: b"bar".to_vec(),
                ..Default::default()
            }],
            primary_lock: b"baz".to_vec(),
            context: Some(kvrpcpb::Context {
                peer: Some(crate::proto::metapb::Peer {
                    store_id: 2,
                    ..Default::default()
                }),
                request_source: "xxx_internal_others".to_owned(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let info = RequestInfo::from_store_request(&prewrite);
        assert!(info.is_write());
        assert_eq!(info.write_bytes(), 9);
        assert!(info.bypass());
        assert_eq!(info.store_id(), 2);

        let commit = kvrpcpb::CommitRequest {
            keys: vec![b"qux".to_vec()],
            context: Some(kvrpcpb::Context {
                peer: Some(crate::proto::metapb::Peer {
                    store_id: 3,
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        let info = RequestInfo::from_store_request(&commit);
        assert!(info.is_write());
        assert_eq!(info.write_bytes(), 3);
        assert!(!info.bypass());
        assert_eq!(info.store_id(), 3);

        let mut nil_peer = commit;
        nil_peer.context = Some(kvrpcpb::Context::default());
        assert_eq!(RequestInfo::from_store_request(&nil_peer).store_id(), 0);

        let raw_delete = kvrpcpb::RawDeleteRequest {
            key: b"raw-key".to_vec(),
            ..Default::default()
        };
        assert!(raw_delete.encoded_len() > 0);
        assert_eq!(
            RequestInfo::from_store_request(&raw_delete).request_size(),
            0
        );
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_internal_resourcecontrol_resource_control_test_TestMakeRequestInfoPredictedReadBytes(
    ) {
        let request = kvrpcpb::BatchGetRequest {
            context: Some(kvrpcpb::Context {
                peer: Some(crate::proto::metapb::Peer {
                    store_id: 7,
                    ..Default::default()
                }),
                resource_control_context: Some(kvrpcpb::ResourceControlContext {
                    resource_group_name: "rg".to_owned(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        let controller: ResourceGroupControllerHandle = Arc::new(NoopController::default());

        let info = select(
            &controller,
            &request,
            0,
            AccessLocationType::Unknown,
            256 * 1024,
        )
        .unwrap()
        .request;
        assert!(!info.is_write());
        assert_eq!(info.predicted_read_bytes(), 256 * 1024);

        let info_without_hint = select(&controller, &request, 0, AccessLocationType::Unknown, 0)
            .unwrap()
            .request;
        assert_eq!(info_without_hint.predicted_read_bytes(), 0);
    }

    #[test]
    fn source_transactional_and_raw_write_command_matrix() {
        let writes: Vec<Box<dyn Request>> = vec![
            Box::new(kvrpcpb::PessimisticLockRequest::default()),
            Box::new(kvrpcpb::PrewriteRequest::default()),
            Box::new(kvrpcpb::CommitRequest::default()),
            Box::new(kvrpcpb::BatchRollbackRequest::default()),
            Box::new(kvrpcpb::PessimisticRollbackRequest::default()),
            Box::new(kvrpcpb::CheckTxnStatusRequest::default()),
            Box::new(kvrpcpb::CheckSecondaryLocksRequest::default()),
            Box::new(kvrpcpb::CleanupRequest::default()),
            Box::new(kvrpcpb::TxnHeartBeatRequest::default()),
            Box::new(kvrpcpb::ResolveLockRequest::default()),
            Box::new(kvrpcpb::FlashbackToVersionRequest::default()),
            Box::new(kvrpcpb::PrepareFlashbackToVersionRequest::default()),
            Box::new(kvrpcpb::FlushRequest::default()),
            Box::new(kvrpcpb::RawPutRequest::default()),
            Box::new(kvrpcpb::RawBatchPutRequest::default()),
            Box::new(kvrpcpb::RawDeleteRequest::default()),
        ];
        for request in writes {
            assert!(
                RequestInfo::from_store_request(request.as_ref()).is_write(),
                "{} should be a resource-control write",
                request.label()
            );
        }

        let reads: Vec<Box<dyn Request>> = vec![
            Box::new(kvrpcpb::GetRequest::default()),
            Box::new(kvrpcpb::RawGetRequest::default()),
            Box::new(kvrpcpb::RawBatchDeleteRequest::default()),
            Box::new(kvrpcpb::RawDeleteRangeRequest::default()),
            Box::new(kvrpcpb::DeleteRangeRequest::default()),
        ];
        for request in reads {
            assert!(
                !RequestInfo::from_store_request(request.as_ref()).is_write(),
                "{} should retain source read accounting",
                request.label()
            );
        }
    }

    #[test]
    fn source_test_get_resource_control_info_honors_selection_policy() {
        let request = kvrpcpb::GetRequest {
            context: Some(kvrpcpb::Context {
                resource_control_context: Some(kvrpcpb::ResourceControlContext {
                    resource_group_name: "rg".to_owned(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        let controller: ResourceGroupControllerHandle = Arc::new(NoopController::default());
        let selected = select(
            &controller,
            &request,
            3,
            AccessLocationType::CrossZone,
            256 * 1024,
        )
        .unwrap();
        assert_eq!(selected.request.replica_number, 3);
        assert_eq!(
            selected.request.access_location,
            AccessLocationType::CrossZone
        );
        assert_eq!(selected.request.predicted_read_bytes, 256 * 1024);

        let selected_without_hint =
            select(&controller, &request, 3, AccessLocationType::CrossZone, 0).unwrap();
        assert_eq!(selected_without_hint.request.predicted_read_bytes(), 0);

        let selected_unknown =
            select(&controller, &request, 3, AccessLocationType::Other(9), 0).unwrap();
        assert_eq!(
            selected_unknown.request.access_location_type(),
            AccessLocationType::Unknown
        );

        let write = kvrpcpb::PrewriteRequest {
            context: Some(kvrpcpb::Context {
                resource_control_context: Some(kvrpcpb::ResourceControlContext {
                    resource_group_name: "rg".to_owned(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        let selected = select(
            &controller,
            &write,
            3,
            AccessLocationType::CrossZone,
            256 * 1024,
        )
        .unwrap();
        assert_eq!(selected.request.predicted_read_bytes, 0);

        let mut bypass = request.clone();
        bypass.context.as_mut().unwrap().request_source = "tidb_internal_others".to_owned();
        assert!(select(&controller, &bypass, 3, AccessLocationType::CrossZone, 0,).is_none());

        let background: ResourceGroupControllerHandle =
            Arc::new(NoopController { background: true });
        assert!(select(&background, &request, 3, AccessLocationType::CrossZone, 0,).is_none());
    }

    // client-go's interceptor takes the group from every intercepted
    // request's `ResourceControlContext`, coprocessor requests included.
    #[test]
    fn coprocessor_requests_carry_their_resource_group_into_resource_control() {
        let context = kvrpcpb::Context {
            resource_control_context: Some(kvrpcpb::ResourceControlContext {
                resource_group_name: "rg1".to_owned(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let controller: ResourceGroupControllerHandle = Arc::new(NoopController::default());
        let mut cop = coprocessor::Request {
            context: Some(context.clone()),
            ..Default::default()
        };
        let selected = select(&controller, &cop, 0, AccessLocationType::Unknown, 0).unwrap();
        assert_eq!(selected.resource_group_name, "rg1");
        assert!(selected.request.is_cop());
        cop.set_resource_control_priority_if_unset(8);
        cop.set_resource_control_priority_if_unset(9);
        assert_eq!(cop.batch_priority(), 8);

        let mut stream = CoprocessorStreamRequest::new(cop.clone());
        assert_eq!(stream.resource_group_name(), Some("rg1"));
        stream.set_resource_group_name("rg2");
        assert_eq!(stream.resource_group_name(), Some("rg2"));

        let batch = BatchCoprocessorStreamRequest::new(coprocessor::BatchRequest {
            context: Some(context),
            ..Default::default()
        });
        assert_eq!(batch.resource_group_name(), Some("rg1"));
    }

    #[test]
    fn source_analyze_coprocessor_bypass_is_nextgen_only() {
        let request = coprocessor::Request {
            tp: 104,
            context: Some(kvrpcpb::Context {
                request_source: "tidb_internal_stats".to_owned(),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert_eq!(
            RequestInfo::from_store_request(&request).bypass,
            cfg!(feature = "nextgen")
        );
        assert!(RequestInfo::from_store_request(&request).is_coprocessor);

        let stream = CoprocessorStreamRequest::new(request.clone());
        let stream_info = RequestInfo::from_store_request(&stream);
        assert_eq!(stream_info.bypass, cfg!(feature = "nextgen"));
        assert!(stream_info.is_cop());

        let batch = BatchCoprocessorStreamRequest::new(coprocessor::BatchRequest {
            tp: 104,
            context: request.context.clone(),
            ..Default::default()
        });
        let batch_info = RequestInfo::from_store_request(&batch);
        assert_eq!(batch_info.bypass, cfg!(feature = "nextgen"));
        assert!(!batch_info.is_cop());
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_internal_resourcecontrol_resource_control_test_TestMakeRequestInfoIsCop() {
        let cop = coprocessor::Request::default();
        assert!(RequestInfo::from_store_request(&cop).is_cop());
        assert!(RequestInfo::from_store_request(&CoprocessorStreamRequest::new(cop)).is_cop());
        assert!(!RequestInfo::from_store_request(&kvrpcpb::GetRequest::default()).is_cop());
        assert!(!RequestInfo::from_store_request(&kvrpcpb::BatchGetRequest::default()).is_cop());
        assert!(!RequestInfo::from_store_request(&kvrpcpb::ScanRequest::default()).is_cop());
    }

    #[test]
    fn source_response_info_uses_legacy_cop_time_details_as_a_fallback() {
        let response = coprocessor::Response {
            exec_details: Some(kvrpcpb::ExecDetails {
                time_detail: Some(kvrpcpb::TimeDetail {
                    process_wall_time_ms: 3,
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        let info = ResponseInfo::from_response(Response::Cop(&response));
        assert_eq!(info.kv_cpu, Duration::from_millis(3));
    }

    #[test]
    fn source_request_info_counts_transactional_write_bytes() {
        let prewrite = kvrpcpb::PrewriteRequest {
            mutations: vec![kvrpcpb::Mutation {
                key: b"foo".to_vec(),
                value: b"bar".to_vec(),
                ..Default::default()
            }],
            primary_lock: b"baz".to_vec(),
            secondaries: vec![b"secondary".to_vec()],
            ..Default::default()
        };
        let info = RequestInfo::from_store_request(&prewrite);
        assert!(info.is_write());
        assert_eq!(info.write_bytes(), 18);
        let constructed = RequestInfo::new(Some(3), 3, 2, false);
        assert!(constructed.is_write());
        assert_eq!(constructed.write_bytes(), 3);
        assert_eq!(constructed.store_id(), 3);
        assert_eq!(constructed.replica_number(), 2);
        assert!(!constructed.bypass());
        assert!(!RequestInfo::new(None, 1, 0, false).is_write());

        let response = ResponseInfo::default();
        assert_eq!(response.read_bytes(), 0);
        assert_eq!(response.kv_cpu(), Duration::ZERO);
        assert!(response.succeed());
        assert_eq!(response.response_size(), 0);
    }
}

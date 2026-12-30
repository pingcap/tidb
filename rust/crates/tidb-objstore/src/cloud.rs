//! Go `pkg/objstore/s3like` (`store.go`) with the `s3store` client (and its
//! KS3 storage, `s3store.KS3Storage`), the `ossstore` client
//! (`crate::ossstore`), and the GCS (`gcs.go`) and Azure Blob (`azblob.go`)
//! storages, over `opendal` object transports. Keys, listing, ranges and URIs
//! follow the Go storages; the SDK clients are replaced by `opendal`'s.
//!
//! Errors never carry a request URL or credential: an `opendal` failure is
//! reported as its kind with the service's code and message, annotated with
//! the bucket and key the way Go annotates SDK errors.

use tidb_goruntime::proc::GoBlockOn as _;
use futures::TryStreamExt as _;
use std::future::IntoFuture;
use std::io::{self, Read, Seek, SeekFrom};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use tidb_gocontext::Context;
use tidb_proto::backup::{AzureBlobStorage, Gcs, S3};

use crate::error::{berrors, check_ctx, Error, ErrorKind, Result};
use crate::gopath;
use crate::objectio::{BufferedWriter, Reader, Writer};
use crate::s3_transport::{is_protected, protect_key};
use crate::storeapi::{self, BucketPrefix, Options, ReaderOption, Storage, WalkOption, WriterOption};

pub(crate) static RUNTIME: LazyLock<Arc<tokio::runtime::Runtime>> =
    LazyLock::new(|| tidb_goruntime::proc::background_runtime().expect("object storage runtime"));

/// An `opendal` failure without its request details.
pub(crate) fn native_error(error: &opendal::Error) -> Error {
    let kind = if error.kind() == opendal::ErrorKind::NotFound { ErrorKind::NotFound } else { ErrorKind::Other };
    let message = error.message();
    let reason = match message.strip_prefix(crate::s3_transport::OWN_ERROR) {
        Some(own) => Some(own.to_owned()),
        None => service_error(message),
    };
    match reason {
        Some(reason) => Error::new(kind, format!("object storage: {}, {reason}", error.kind())),
        None => Error::new(kind, format!("object storage: {}", error.kind())),
    }
}

/// The service's code and message as the SDKs print them (`api error
/// AccessDenied: Access Denied`), out of the parsed error `opendal` keeps in
/// its debug form (`S3Error { code: "AccessDenied", message: "..." }`). Any
/// other text may quote the request, so it is left out.
fn service_error(message: &str) -> Option<String> {
    let field = |name: &str| -> Option<String> {
        let rest = message.split_once(&format!("{name}: "))?.1;
        let Some(quoted) = rest.strip_prefix('"') else {
            return Some(rest.chars().take_while(char::is_ascii_alphanumeric).collect());
        };
        let (mut text, mut chars) = (String::new(), quoted.chars());
        loop {
            match chars.next()? {
                '"' => return Some(text),
                '\\' => match chars.next()? {
                    'n' => text.push(' '),
                    escaped => text.push(escaped),
                },
                c => text.push(c),
            }
        }
    };
    message.contains(" { ").then_some(())?;
    let code = field("code").filter(|code| !code.is_empty())?;
    Some(format!("api error {code}: {}", field("message").unwrap_or_default()))
}

/// [`run_client`] for a request `opendal` sends.
pub(crate) fn run<T>(ctx: &Context, future: impl std::future::Future<Output = opendal::Result<T>>) -> Result<T> {
    run_client(ctx, async { future.await.map_err(|e| native_error(&e)) })
}

/// Go `azblobChunkSize`: an Azure writer's block size when the writer option
/// names none.
const AZBLOB_CHUNK_SIZE: usize = 64 * 1024 * 1024;

/// Go `gcsMinimumChunkSize`: GCS's minimum multipart part.
const GCS_MINIMUM_CHUNK_SIZE: usize = 5 * 1024 * 1024;

/// Which Go storage a [`CloudStorage`] is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Flavor {
    /// Go `s3like.Storage` (also OSS's `OSSStore`).
    S3,
    /// Go `s3store.KS3Storage`.
    Ks3,
    /// Go `GCSStorage`.
    Gcs,
    /// Go `AzureBlobStorage`.
    Azure,
}

/// Go `s3like.Storage`, `GCSStorage` or `AzureBlobStorage`.
pub struct CloudStorage {
    pub(crate) op: opendal::Operator,
    pub(crate) flavor: Flavor,
    pub(crate) bucket: String,
    /// Go `gcs.Prefix` / `options.Prefix` as configured.
    pub(crate) raw_prefix: String,
    /// Go `s3like.Storage.bucketPrefix`.
    pub(crate) bucket_prefix: BucketPrefix,
    pub(crate) access_rec: Option<std::sync::Arc<tidb_objstore_recording::AccessStats>>,
    /// The provider's client for what `opendal` cannot send (a copy from
    /// another bucket or container, an OSS presign).
    pub(crate) client: CloudClient,
}

/// Go `s3like.Storage.s3Cli`, `GCSStorage`'s client and
/// `AzureBlobStorage`'s container client.
pub(crate) enum CloudClient {
    S3(crate::s3client::S3Client),
    Oss(crate::ossstore::OssClient),
    Gcs(crate::gcsclient::GcsClient),
    Azure(crate::azclient::AzureClient),
}

impl CloudStorage {
    /// The object key of `name`.
    fn key(&self, name: &str) -> String {
        match self.flavor {
            Flavor::S3 | Flavor::Ks3 => self.bucket_prefix.object_key(name),
            // Go `path.Join(prefix, name)`.
            Flavor::Gcs | Flavor::Azure => {
                let joined = gopath::join(&[&self.raw_prefix, name]);
                joined.trim_start_matches('/').to_owned()
            }
        }
    }

    /// [`CloudStorage::key`] as `opendal` must be given it.
    fn op_key(&self, name: &str) -> String {
        match self.flavor {
            Flavor::S3 | Flavor::Ks3 => protect_key(self.key(name)),
            Flavor::Gcs | Flavor::Azure => self.key(name),
        }
    }

    /// Go `s3like.RecordAPICall` of the S3-compatible stores: one per API
    /// call, not per attempt.
    fn record_api_calls(&self, api: &str, calls: usize) {
        use tidb_objstore_s3like::metrics as m;
        let backend = match (self.flavor, &self.client) {
            (Flavor::S3, CloudClient::Oss(_)) => m::BACKEND_OSS,
            (Flavor::S3, _) => m::BACKEND_S3,
            (Flavor::Ks3, _) => m::BACKEND_KS3,
            (Flavor::Gcs | Flavor::Azure, _) => return,
        };
        for _ in 0..calls {
            m::record_api_call(backend, api);
        }
    }

    fn file_info(&self, name: &str) -> String {
        match self.flavor {
            Flavor::S3 | Flavor::Ks3 => format!("file info: input.bucket='{}', input.key='{}'", self.bucket, self.key(name)),
            Flavor::Gcs => format!("file info: input.bucket='{}', input.key='{}'", self.bucket, self.key(name)),
            Flavor::Azure => format!("file info: bucket(container)='{}', key='{}'", self.bucket, self.key(name)),
        }
    }

    /// Go `GetBucketPrefix`.
    #[must_use]
    pub fn get_bucket_prefix(&self) -> &BucketPrefix {
        &self.bucket_prefix
    }
}

impl Storage for CloudStorage {
    fn write_file(&self, ctx: &Context, name: &str, data: &[u8]) -> Result<()> {
        self.record_api_calls(tidb_objstore_s3like::metrics::API_CALL_PUT_OBJECT, 1);
        run(ctx, self.op.write(&self.op_key(name), data.to_vec()))
            .map_err(|e| e.annotate(format!("failed to write file, {}", self.file_info(name))))?;
        if let Some(rec) = &self.access_rec {
            rec.rec_write(data.len());
        }
        Ok(())
    }

    fn read_file(&self, ctx: &Context, name: &str) -> Result<Vec<u8>> {
        let key = self.op_key(name);
        let data = run(ctx, reading_again(|| self.op.read(&key)))
            .map_err(|e| e.annotate(format!("failed to read file, {}", self.file_info(name))))?
            .to_vec();
        if let Some(rec) = &self.access_rec {
            rec.rec_read(data.len());
        }
        Ok(data)
    }

    fn file_exists(&self, ctx: &Context, name: &str) -> Result<bool> {
        self.record_api_calls(tidb_objstore_s3like::metrics::API_CALL_HEAD_OBJECTS, 1);
        run(ctx, self.op.exists(&self.op_key(name)))
    }

    fn delete_file(&self, ctx: &Context, name: &str) -> Result<()> {
        run(ctx, self.op.delete(&self.op_key(name)))
            .map_err(|e| e.annotate(format!("failed to delete file, {}", self.file_info(name))))
    }

    fn delete_files(&self, ctx: &Context, names: &[String]) -> Result<()> {
        // Go s3like batches `S3DeleteObjectsLimit` keys per DeleteObjects call.
        for batch in names.chunks(storeapi::S3_DELETE_OBJECTS_LIMIT) {
            // A marked key is only taken out of a request's URI, not out of
            // the batch's body.
            let (marked, keys): (Vec<String>, Vec<String>) =
                batch.iter().map(|n| self.op_key(n)).partition(|key| is_protected(key));
            for key in marked {
                run(ctx, self.op.delete(&key))?;
            }
            run(ctx, self.op.delete_iter(keys))?;
        }
        Ok(())
    }

    fn open(&self, ctx: &Context, path: &str, o: Option<&ReaderOption>) -> Result<Box<dyn Reader>> {
        let key = self.op_key(path);
        let size = run(ctx, self.op.stat(&key))
            .map_err(|e| e.annotate(format!("failed to open file, {}", self.file_info(path))))?
            .content_length() as i64;
        let start = o.and_then(|o| o.start_offset).unwrap_or(0);
        let end = o.and_then(|o| o.end_offset).filter(|e| *e != 0).unwrap_or(size);
        if start > size || (end > size && size > 0) || (start > 0 && start == size && end > start) {
            return Err(berrors::annotate(
                berrors::ERR_STORAGE_UNKNOWN,
                format!("open file '{path}' failed, expected range: [{start},{end}), got: <empty>"),
            ));
        }
        let body = ObjectBody { op: self.op.clone(), ctx: ctx.clone(), key, pos: start, end, stream: None, chunk: opendal::Buffer::new() };
        // Go's Azure reader has no use for the prefetch size.
        let prefetch_size = if self.flavor == Flavor::Azure { 0 } else { o.map_or(0, |o| o.prefetch_size) };
        Ok(Box::new(CloudReader {
            flavor: self.flavor,
            name: path.to_owned(),
            pos: start,
            size,
            prefetch_size,
            reader: body.prefetched(prefetch_size),
            body,
            access_rec: self.access_rec.clone(),
        }))
    }

    fn walk_dir(&self, ctx: &Context, opt: Option<&WalkOption>, f: &mut dyn FnMut(&str, i64) -> Result<()>) -> Result<()> {
        let default = WalkOption::default();
        let opt = opt.unwrap_or(&default);
        let (list_prefix, trim) = match self.flavor {
            Flavor::S3 | Flavor::Ks3 => (
                self.bucket_prefix.object_key(&storeapi::Prefix::new(&opt.sub_dir).object_key(&opt.obj_prefix)),
                self.bucket_prefix.prefix_str().to_owned(),
            ),
            Flavor::Gcs | Flavor::Azure => {
                let mut prefix = gopath::join(&[&self.raw_prefix, &opt.sub_dir]);
                if prefix == "." {
                    prefix.clear();
                }
                if !prefix.is_empty() && !prefix.ends_with('/') {
                    prefix.push('/');
                }
                prefix.push_str(&opt.obj_prefix);
                (prefix.trim_start_matches('/').to_owned(), self.raw_prefix.clone())
            }
        };
        let page = if opt.list_count > 0 { opt.list_count as usize } else { 1000 };
        let start_after = match self.flavor {
            Flavor::S3 if !opt.start_after.is_empty() => Some(self.op_key(&opt.start_after)),
            Flavor::Gcs if !opt.start_after.is_empty() => Some(self.key(&opt.start_after)),
            _ => None,
        };
        self.record_api_calls(tidb_objstore_s3like::metrics::API_CALL_LIST_OBJECTS, 1);
        let entries = run(ctx, async {
            let op_prefix = match self.flavor {
                Flavor::S3 | Flavor::Ks3 => protect_key(list_prefix.clone()),
                Flavor::Gcs | Flavor::Azure => list_prefix.clone(),
            };
            let mut builder = self.op.list_with(&op_prefix).recursive(true).limit(page);
            if let Some(after) = &start_after {
                builder = builder.start_after(after);
            }
            builder.await
        })?;
        // `opendal` asked for the pages after the first one itself.
        self.record_api_calls(
            tidb_objstore_s3like::metrics::API_CALL_LIST_OBJECTS,
            entries.len().div_ceil(page).saturating_sub(1),
        );
        let mut keys: Vec<(String, i64)> = entries
            .into_iter()
            .filter(|e| !e.metadata().is_dir() || e.path().ends_with('/'))
            .map(|e| (e.path().to_owned(), e.metadata().content_length() as i64))
            .filter(|(path, _)| path.starts_with(&list_prefix))
            .collect();
        keys.sort();
        for (key, size) in keys {
            check_ctx(ctx)?;
            let trimmed = key.strip_prefix(&trim).unwrap_or(&key);
            let trimmed = trimmed.strip_prefix('/').unwrap_or(trimmed);
            if matches!(self.flavor, Flavor::S3 | Flavor::Ks3) && size <= 0 && trimmed.ends_with('/') {
                continue;
            }
            if self.flavor != Flavor::Azure && !opt.start_after.is_empty() && trimmed <= opt.start_after.as_str() {
                continue;
            }
            f(trimmed, size)?;
        }
        Ok(())
    }

    fn uri(&self) -> String {
        match self.flavor {
            // Go `OSSStore.URI` (773fbc3b160): oss://<bucket>/<prefix>.
            Flavor::S3 if matches!(self.client, CloudClient::Oss(_)) => {
                format!("oss://{}/{}", self.bucket, self.bucket_prefix.prefix_str())
            }
            Flavor::S3 => format!("s3://{}/{}", self.bucket, self.bucket_prefix.prefix_str()),
            // Go `KS3Storage.URI`.
            Flavor::Ks3 => format!("ks3://{}/{}", self.bucket, self.bucket_prefix.prefix_str()),
            Flavor::Gcs => format!("gcs://{}/{}", self.bucket, self.raw_prefix),
            Flavor::Azure => format!("azure://{}/{}", self.bucket, self.raw_prefix),
        }
    }

    fn create(&self, ctx: &Context, path: &str, option: Option<&WriterOption>) -> Result<Box<dyn Writer>> {
        let part_size = option.map_or(0, |o| o.part_size);
        let concurrency = option.map_or(1, |o| o.concurrency.max(1));
        let default_chunk = if self.flavor == Flavor::Azure { AZBLOB_CHUNK_SIZE } else { tidb_objstore_s3like::WRITE_BUFFER_SIZE };
        let mut chunk = if part_size > 0 { part_size as usize } else { default_chunk };
        // Go `GCSStorage.Create`: a concurrent upload goes through
        // `GCSWriter` under a buffered writer of at least GCS's 5 MB minimum
        // part, one part per write.
        let gcs_parts = self.flavor == Flavor::Gcs && concurrency > 1;
        if gcs_parts {
            chunk = chunk.max(GCS_MINIMUM_CHUNK_SIZE);
        }
        // Go's S3 writers (`s3store`, not `ossstore` or KS3) and
        // `GCSWriter` refuse the part past `MaxUploadParts`.
        let s3_parts = self.flavor == Flavor::S3 && matches!(self.client, CloudClient::S3(_));
        let max_parts = (s3_parts || gcs_parts).then_some(crate::storeapi::MAX_UPLOAD_PARTS);
        let key = self.op_key(path);
        let writer = run(ctx, self.op.writer_with(&key).chunk(chunk).concurrent(concurrency).into_future_writer())
            .map_err(|e| e.annotate(format!("failed to create file, {}", self.file_info(path))))?;
        let inner = Box::new(CloudWriter { writer: Some(writer), err: None, ctx: ctx.clone(), max_parts, parts: 0 });
        if matches!(self.flavor, Flavor::S3 | Flavor::Ks3) || gcs_parts {
            // Go's GCS buffered writer records no access (`nil`).
            let access_rec = if gcs_parts { None } else { self.access_rec.clone() };
            Ok(Box::new(BufferedWriter::new(
                inner,
                chunk,
                crate::compressedio::CompressType::NoCompression,
                access_rec,
            )))
        } else {
            Ok(inner)
        }
    }

    /// Go `s3like.Storage.Rename`, `KS3Storage.Rename`, `GCSStorage.Rename`
    /// and `AzureBlobStorage.Rename`: read, write, delete.
    fn rename(&self, ctx: &Context, old: &str, new: &str) -> Result<()> {
        let content = self.read_file(ctx, old)?;
        self.write_file(ctx, new, &content)?;
        self.delete_file(ctx, old)
    }

    fn presign_file(&self, ctx: &Context, file_name: &str, expire: Duration) -> Result<String> {
        if self.flavor == Flavor::Azure {
            // Go `AzureBlobStorage.PresignFile`.
            return Err(Error::other("AzureBlobStorage backend does not support PresignFile"));
        }
        if expire.is_zero() {
            return Err(Error::other("presign expiration must be positive"));
        }
        if self.flavor == Flavor::Ks3 {
            // Go `KS3Storage.PresignFile`.
            return Err(Error::other("KS3 backend does not support PresignFile"));
        }
        if let CloudClient::Oss(client) = &self.client {
            check_ctx(ctx)?;
            return client.presign_object(&self.key(file_name), expire);
        }
        run(ctx, self.op.presign_read(&self.op_key(file_name), expire)).map(|req| req.uri().to_string())
    }

    /// Go `OSSStore.Close`; the other storages close nothing.
    fn close(&self) {
        if let CloudClient::Oss(client) = &self.client {
            client.close();
        }
    }

    fn features(&self) -> storeapi::Features {
        match self.flavor {
            Flavor::S3 => storeapi::FEATURE_STRONG_CONSISTENCY | storeapi::FEATURE_SUPPORTS_START_AFTER,
            // Go `KS3Storage` is no `FeatureProvider`.
            Flavor::Ks3 => 0,
            // Go `GCSStorage.Features` / `AzureBlobStorage.Features`.
            Flavor::Gcs => storeapi::FEATURE_STRONG_CONSISTENCY | storeapi::FEATURE_SUPPORTS_START_AFTER,
            Flavor::Azure => storeapi::FEATURE_STRONG_CONSISTENCY,
        }
    }

    /// Go's S3, GCS and Azure storages are `Copier`s.
    fn as_copier(&self) -> Option<&dyn storeapi::Copier> {
        Some(self)
    }

    fn as_any(&self) -> Option<&dyn std::any::Any> {
        Some(self)
    }
}

impl storeapi::Copier for CloudStorage {
    /// Go `s3like.Storage.CopyFrom` (a server-side `CopyObject` from another
    /// S3 storage), `GCSStorage.CopyFrom` (the rewrite API) and
    /// `AzureBlobStorage.CopyFrom` (`StartCopyFromURL`, waited on), each
    /// from a storage of its own kind in any bucket or container.
    fn copy_from(&self, ctx: &Context, e: &dyn Storage, spec: &storeapi::CopySpec) -> Result<()> {
        let source = e.as_any().and_then(|a| a.downcast_ref::<CloudStorage>()).filter(|s| s.flavor == self.flavor);
        let Some(source) = source else {
            return Err(berrors::annotate(
                berrors::ERR_STORAGE_INVALID_CONFIG,
                match self.flavor {
                    Flavor::S3 => format!("CopyFrom is only supported by S3 storage, get {}", e.uri()),
                    Flavor::Ks3 => format!("S3Storage.CopyFrom supports S3 storage only, get {}", e.uri()),
                    Flavor::Gcs => format!("GCSStorage.CopyFrom supports only GCSStorage, get {}", e.uri()),
                    Flavor::Azure => format!("AzureBlobStorage.CopyFrom supports *AzureBlobStorage only, got {}", e.uri()),
                },
            ));
        };
        let (from, to) = (source.key(&spec.from), self.key(&spec.to));
        let copy = async {
            match (&self.client, &source.client) {
                // Go `KS3Storage.CopyFrom`: the source's client sends the
                // copy. KS3 refuses one onto an existing object, which S3
                // replaces, so that object goes first.
                (CloudClient::S3(client), CloudClient::S3(source_client)) if self.flavor == Flavor::Ks3 => {
                    let client = crate::s3client::S3Client {
                        signer: crate::s3_transport::Signer {
                            credentials: source_client.signer.credentials.clone(),
                            ..client.signer.clone()
                        },
                        ..client.clone()
                    };
                    loop {
                        let Err((code, error)) = client.copy_object(&source.bucket, &from, &to).await else {
                            return Ok(());
                        };
                        if !crate::ks3::maybe_object_already_exists(&code) {
                            return Err(error
                                .annotate(format!("failed to copy object, bucket={} from={from} to={to}", self.bucket)));
                        }
                        self.op.delete(&protect_key(to.clone())).await.map_err(|e| {
                            native_error(&e).annotate("during deleting an exist object for making place for copy".to_owned())
                        })?;
                    }
                }
                (CloudClient::Oss(client), _) => client
                    .copy_object(&source.bucket, &from, &to)
                    .await
                    .map_err(|e| e.annotate(format!("failed to copy object, bucket={} from={from} to={to}", self.bucket))),
                (CloudClient::S3(client), _) => client
                    .copy_object(&source.bucket_prefix.bucket, &from, &to)
                    .await
                    .map_err(|(_, e)| e.annotate(format!("failed to copy object, bucket={} from={from} to={to}", self.bucket))),
                (CloudClient::Gcs(client), _) => client
                    .rewrite(&source.bucket, &from, &self.bucket, &to)
                    .await
                    .map_err(|e| e.annotate(format!("failed to copy {}/{from} to {}/{to}", source.bucket, self.bucket))),
                (CloudClient::Azure(client), CloudClient::Azure(source_client)) => {
                    let url = crate::azclient::url_of_object_by_endpoint(&source_client.endpoint, &source.bucket, &from)
                        .map_err(|e| e.annotate(format!("failed to get url of object {}", spec.from)))?;
                    client.copy_from_url(&url, &to).await
                }
                (CloudClient::Azure(_), _) => Err(Error::other("an Azure storage's source is not Azure")),
            }
        };
        check_ctx(ctx)?;
        RUNTIME.go_block_on(async {
            tokio::select! {
                result = copy => result,
                () = async { while check_ctx(ctx).is_ok() { tokio::time::sleep(Duration::from_millis(20)).await } } => check_ctx(ctx),
            }
        })
    }
}

/// Helper so `writer_with(..)` builders resolve to a writer future.
pub(crate) trait IntoFutureWriter {
    fn into_future_writer(self) -> impl std::future::Future<Output = opendal::Result<opendal::Writer>>;
}

impl<F: std::future::IntoFuture<Output = opendal::Result<opendal::Writer>>> IntoFutureWriter for F {
    fn into_future_writer(self) -> impl std::future::Future<Output = opendal::Result<opendal::Writer>> {
        self.into_future()
    }
}

/// Go `s3like.maxErrorRetries`: how often a response that broke off while its
/// body was read is asked for again.
const MAX_ERROR_RETRIES: usize = 3;

/// Reads whole ranges again after a broken body: Go `doReadFile` and
/// `s3ObjectReader.Read`'s reopening at its position. A request that failed
/// has had its retries in the transport and is not temporary.
async fn reading_again<F>(mut read: impl FnMut() -> F) -> opendal::Result<opendal::Buffer>
where
    F: IntoFuture<Output = opendal::Result<opendal::Buffer>>,
{
    let mut retry_cnt = 0;
    loop {
        match read().into_future().await {
            Err(error) if error.is_temporary() && retry_cnt < MAX_ERROR_RETRIES => retry_cnt += 1,
            result => return result,
        }
    }
}

/// The response body of `[pos, end)` of an object, which is asked for by the
/// first read and again, from `pos`, after it broke off.
struct ObjectBody {
    op: opendal::Operator,
    ctx: Context,
    key: String,
    pos: i64,
    end: i64,
    stream: Option<opendal::BufferStream>,
    chunk: opendal::Buffer,
}

impl ObjectBody {
    /// The same object's `[pos, end)`, not yet asked for.
    fn at(&self, pos: i64, end: i64) -> Self {
        Self {
            op: self.op.clone(),
            ctx: self.ctx.clone(),
            key: self.key.clone(),
            pos,
            end,
            stream: None,
            chunk: opendal::Buffer::new(),
        }
    }

    /// Go `s3ObjectReader.setReader`: `prefetch.NewReader` over the body when
    /// `prefetch_size > 0`.
    fn prefetched(&self, prefetch_size: usize) -> Option<tidb_prefetch::PrefetchReader> {
        let body = self.at(self.pos, self.end);
        (prefetch_size > 0 && self.pos < self.end)
            .then(|| tidb_prefetch::new_reader(body, self.end - self.pos, prefetch_size, || Ok(())))
    }

    /// The next piece of the body; an empty one at its end. A body that broke
    /// off is asked for again from `pos`, as Go `azblobObjectReader.reopenReader`
    /// and `s3ObjectReader.Read` do.
    async fn next(&mut self) -> opendal::Result<opendal::Buffer> {
        let mut retry_cnt = 0;
        loop {
            let read = async {
                let stream = match &mut self.stream {
                    Some(stream) => stream,
                    none => none.insert(self.op.reader(&self.key).await?.into_stream(self.pos as u64..self.end as u64).await?),
                };
                stream.try_next().await
            };
            match read.await {
                Err(error) if error.is_temporary() && retry_cnt < MAX_ERROR_RETRIES => {
                    retry_cnt += 1;
                    self.stream = None;
                }
                result => return result.map(Option::unwrap_or_default),
            }
        }
    }
}

impl Read for ObjectBody {
    fn read(&mut self, p: &mut [u8]) -> io::Result<usize> {
        if self.pos >= self.end || p.is_empty() {
            return Ok(0);
        }
        if self.chunk.is_empty() {
            let ctx = self.ctx.clone();
            self.chunk = run(&ctx, self.next()).map_err(io::Error::from)?;
        }
        let n = self.chunk.read(p)?;
        self.pos += n as i64;
        Ok(n)
    }
}

/// Go `s3like.maxSkipOffsetByRead`: a seek ahead by no more than this reads
/// and drops the bytes between.
const MAX_SKIP_OFFSET_BY_READ: i64 = 1 << 16;

/// Go `s3ObjectReader`, `gcsObjectReader` and `azblobObjectReader`.
struct CloudReader {
    flavor: Flavor,
    name: String,
    pos: i64,
    size: i64,
    prefetch_size: usize,
    body: ObjectBody,
    /// Reads `body`'s range ahead; `None` reads `body` itself.
    reader: Option<tidb_prefetch::PrefetchReader>,
    access_rec: Option<std::sync::Arc<tidb_objstore_recording::AccessStats>>,
}

impl Read for CloudReader {
    fn read(&mut self, p: &mut [u8]) -> io::Result<usize> {
        let n = match &mut self.reader {
            Some(reader) => reader.read(p)?,
            None => self.body.read(p)?,
        };
        self.pos += n as i64;
        if let Some(rec) = &self.access_rec {
            rec.rec_read(n);
        }
        Ok(n)
    }
}

impl Seek for CloudReader {
    /// Go's `Seek` of the three readers: a new position is read from there to
    /// the object's end.
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        let refuse = |kind, message: String| Err(io::Error::other(berrors::annotate(kind, message)));
        let s3 = matches!(self.flavor, Flavor::S3 | Flavor::Ks3);
        let target = match pos {
            SeekFrom::Start(o) => o as i64,
            SeekFrom::Current(o) => self.pos + o,
            SeekFrom::End(o) if o > 0 && !s3 => {
                return refuse(berrors::ERR_INVALID_ARGUMENT, format!("Seek: offset '{o}' should be negative."));
            }
            SeekFrom::End(o) => self.size + o,
        };
        match self.flavor {
            Flavor::S3 | Flavor::Ks3 if target < 0 => {
                let message = format!("Seek in '{}': invalid offset to seek '{target}'.", self.name);
                return refuse(berrors::ERR_STORAGE_UNKNOWN, message);
            }
            Flavor::Gcs if target < 0 => {
                let offset = match pos {
                    SeekFrom::Start(_) => target,
                    SeekFrom::Current(o) | SeekFrom::End(o) => o,
                };
                let message = format!(
                    "Seek: offset '{offset}' out of range. current pos is '{}'. total size is '{}'",
                    self.pos, self.size
                );
                return refuse(berrors::ERR_INVALID_ARGUMENT, message);
            }
            Flavor::Azure if target < 0 || target > self.size => {
                let message = format!("Seek: offset is {target}, but length of content is only {}", self.size);
                return refuse(berrors::ERR_INVALID_ARGUMENT, message);
            }
            _ => {}
        }
        if target == self.pos {
            return Ok(target as u64);
        }
        if s3 && target > self.pos && target < self.size && target - self.pos <= MAX_SKIP_OFFSET_BY_READ {
            let skip = (target - self.pos) as u64;
            if io::copy(&mut self.by_ref().take(skip), &mut io::sink())? < skip {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            return Ok(target as u64);
        }
        self.pos = if s3 { target.min(self.size) } else { target };
        self.body = self.body.at(self.pos, self.size);
        self.reader = self.body.prefetched(self.prefetch_size);
        Ok(self.pos as u64)
    }
}

impl Reader for CloudReader {
    fn get_file_size(&self) -> Result<i64> {
        Ok(self.size)
    }
}

/// An `opendal` multipart writer as Go's `objectio.Writer` (Go
/// `GCSWriter` for GCS, the upload manager's writer for S3).
pub(crate) struct CloudWriter {
    pub(crate) writer: Option<opendal::Writer>,
    /// Go `GCSWriter.err`: the first failed write, returned again by later
    /// writes and by `Close`.
    pub(crate) err: Option<Error>,
    pub(crate) ctx: Context,
    /// Go `storeapi.MaxUploadParts` where the Go writer uploads each write
    /// as one part (`s3store.multipartWriter`, `GCSWriter`, under their
    /// part-sized buffered writer); `None` where Go leaves the limit to the
    /// service.
    pub(crate) max_parts: Option<usize>,
    /// The parts written so far.
    pub(crate) parts: usize,
}

impl Writer for CloudWriter {
    fn write(&mut self, ctx: &Context, p: &[u8]) -> Result<usize> {
        if let Some(err) = &self.err {
            return Err(err.clone());
        }
        // Go `multipartWriter.Write` / `GCSWriter.Write` (4fc95de7828): a
        // part past the limit is refused before it is uploaded.
        if self.max_parts.is_some_and(|max| self.parts + 1 > max) {
            let err = Error::other(crate::storeapi::ERR_EXCEED_MAX_UPLOAD_PARTS);
            self.err = Some(err.clone());
            return Err(err);
        }
        let w = self.writer.as_mut().ok_or_else(|| Error::other("writer closed"))?;
        if let Err(err) = run(ctx, w.write(p.to_vec())) {
            self.err = Some(err.clone());
            return Err(err);
        }
        self.parts += 1;
        Ok(p.len())
    }

    /// Go `GCSWriter.Close` (7f48017da68): staged parts are billed until the
    /// upload is aborted, so any error aborts it.
    fn close(&mut self, ctx: &Context) -> Result<()> {
        let Some(mut w) = self.writer.take() else {
            return Ok(());
        };
        let _ = &self.ctx;
        let result = match self.err.take() {
            Some(err) => Err(err),
            None => run(ctx, w.close()).map(drop).map_err(|e| e.annotate("failed to finalize multipart upload")),
        };
        // Go's `cancel` sends its DELETE without the writer's context.
        result.map_err(|err| match run(&Context::background(), w.abort()) {
            Ok(()) => err,
            Err(c) => err.annotate(format!("failed to cancel multipart upload: {}", c.message())),
        })
    }

    fn into_unbuffered(self: Box<Self>) -> Box<dyn Writer> {
        self
    }
}

/// Go `s3store.NewS3Storage`, and `s3store.NewKS3Storage` for the KS3 SDK
/// provider; `storage::new` sends the OSS provider to
/// `ossstore::new_oss_storage`. As in Go, the detected region and, when
/// asked for, the bucket's Object Lock state are written into `backend`,
/// which is what TiKV is sent.
pub fn new_s3_storage(ctx: &Context, backend: &mut S3, opts: &Options) -> Result<CloudStorage> {
    let s3 = &backend.clone();
    // `url.Parse` only checks syntax; SDK endpoint errors and retry logs can
    // expose the full URL, so a malformed one is refused before any request.
    let ks3 = s3.provider == tidb_objstore_s3like::KS3_SDK_PROVIDER;
    // The KS3 SDK cannot resolve KS3 endpoints from a region alone.
    if ks3 && s3.endpoint.is_empty() {
        return Err(berrors::annotate(berrors::ERR_STORAGE_INVALID_CONFIG, "KS3 endpoint is required"));
    }
    if tidb_go_url::parse(&s3.endpoint).is_err() {
        let message = if ks3 { "invalid KS3 endpoint URL" } else { "invalid S3 endpoint URL" };
        return Err(berrors::annotate(berrors::ERR_STORAGE_INVALID_CONFIG, message));
    }
    check_ctx(ctx)?;
    if s3.bucket.is_empty() {
        return Err(berrors::annotate(berrors::ERR_STORAGE_INVALID_CONFIG, "bucket name is empty"));
    }
    if ks3 && s3.region.is_empty() {
        return Err(Error::other("ks3 region is empty"));
    }
    if ks3 && !s3.role_arn.is_empty() {
        return Err(Error::other(format!("ks3 does not support role arn, arn: {}", s3.role_arn)));
    }
    let region = if s3.region.is_empty() { "us-east-1" } else { &s3.region };
    let http = crate::s3client::http_client()?;
    let credentials = crate::s3client::credentials(s3, region, opts, &http, ks3)?;
    let endpoint = crate::s3client::configured_endpoint(s3, opts);
    let mut signer = crate::s3_transport::Signer {
        ctx: tidb_aws_sdk::signing_context(http.clone()),
        credentials: credentials.clone(),
        region: region.to_owned(),
        bucket: s3.bucket.clone(),
        path_style: s3.force_path_style,
        ks3,
        access_rec: opts.access_recording.clone(),
    };
    let build = |signer: crate::s3_transport::Signer| -> Result<opendal::Operator> {
        let _guard = tidb_goruntime::proc::enter(RUNTIME.handle());
        // The transport adds Go's canned ACL and signs (SigV4, or KS3's V2).
        let transport = crate::s3_transport::Transport {
            sender: opendal_http_transport_reqwest::ReqwestTransport::new(http.clone()),
            acl: s3.acl.clone(),
            sse_kms_encryption_context: s3.sse_kms_encryption_context.clone(),
            signer,
        };
        let mut builder =
            opendal::services::S3::default().bucket(&s3.bucket).region(&transport.signer.region);
        if ks3 {
            builder = builder.disable_list_objects_v2();
        }
        if let Some(endpoint) = &endpoint {
            builder = builder.endpoint(endpoint);
        }
        if !s3.force_path_style {
            builder = builder.enable_virtual_host_style();
        }
        match &credentials {
            None => builder = builder.skip_signature().disable_config_load().disable_ec2_metadata(),
            Some(loader) => builder = builder.credential_provider(Arc::clone(loader)),
        }
        if !s3.storage_class.is_empty() {
            builder = builder.default_storage_class(&s3.storage_class);
        }
        if !s3.sse.is_empty() {
            builder = builder.server_side_encryption(&s3.sse);
        }
        if !s3.sse_kms_key_id.is_empty() {
            builder = builder.server_side_encryption_aws_kms_key_id(&s3.sse_kms_key_id);
        }
        Ok(opendal::Operator::new(builder)
            .map_err(|e| native_error(&e))?
            .with_context(opendal::OperationContext::new().with_http_transport(opendal::HttpTransporter::new(transport))))
    };
    let mut s3_client = crate::s3client::S3Client {
        http: http.clone(),
        signer: signer.clone(),
        endpoint: crate::s3client::bucket_endpoint(s3, region, endpoint.as_deref()),
        sse: s3.sse.clone(),
        sse_kms_key_id: s3.sse_kms_key_id.clone(),
        sse_kms_encryption_context: s3.sse_kms_encryption_context.clone(),
    };
    // Go: only the official S3 detects the bucket's region
    // (`manager.GetBucketRegion`, a HEAD of the bucket signed with the
    // storage's credentials); other providers keep the configured one. GCS's
    // S3-compatible endpoints may refuse the HEAD.
    if !ks3 && (s3.provider.is_empty() || s3.provider == "aws") && !is_gcs_s3_compatible(s3) {
        let detected = run_client(ctx, s3_client.get_bucket_region())
            .map_err(|e| e.annotate(format!("failed to get region of bucket {}", s3.bucket)))?;
        if !s3.region.is_empty() && s3.region != detected {
            return Err(Error::other(format!(
                "s3 bucket and region are not matched, bucket={}, input region={}, real region={detected}",
                s3.bucket, s3.region
            )));
        }
        s3_client.endpoint = crate::s3client::bucket_endpoint(s3, &detected, endpoint.as_deref());
        signer.region.clone_from(&detected);
        s3_client.signer = signer.clone();
        backend.region = detected;
    }
    let op = build(signer)?;
    let storage = CloudStorage {
        op,
        flavor: if ks3 { Flavor::Ks3 } else { Flavor::S3 },
        bucket: s3.bucket.clone(),
        raw_prefix: s3.prefix.clone(),
        bucket_prefix: BucketPrefix::new(&s3.bucket, &s3.prefix),
        access_rec: opts.access_recording.clone(),
        client: CloudClient::S3(s3_client),
    };
    check_permissions(ctx, &storage, &opts.check_permissions)?;
    if let (CloudClient::S3(client), true, false) = (&storage.client, opts.check_s3_object_lock_options, ks3) {
        backend.object_lock_enabled = run_client(ctx, async { Ok(client.is_object_lock_enabled().await) })?;
    }
    Ok(storage)
}

/// Go `gcsProvider`.
const GCS_PROVIDER: &str = "gcs";
/// Go `gcsEndpoint`.
const GCS_ENDPOINT: &str = "storage.googleapis.com";

/// Go `isGCSS3Compatible`.
pub(crate) fn is_gcs_s3_compatible(s3: &S3) -> bool {
    if s3.provider.eq_ignore_ascii_case(GCS_PROVIDER) {
        return true;
    }
    let Ok(url) = reqwest::Url::parse(&s3.endpoint) else {
        return false;
    };
    let host = url.host_str().unwrap_or_default().to_ascii_lowercase();
    host == GCS_ENDPOINT || host.strip_suffix(GCS_ENDPOINT).is_some_and(|rest| rest.ends_with('.'))
}

/// Runs a client's request on the storage runtime, stopping when `ctx` is
/// done.
pub(crate) fn run_client<T>(ctx: &Context, future: impl std::future::Future<Output = Result<T>>) -> Result<T> {
    RUNTIME.go_block_on(ctx.under(future))?
}

/// Go `NewGCSStorage`.
pub fn new_gcs_storage(ctx: &Context, gcs: &Gcs, opts: &Options) -> Result<CloudStorage> {
    // `url.Parse` only checks syntax; the error is not kept, since it quotes
    // the credential-bearing URL.
    if tidb_go_url::parse(&gcs.endpoint).is_err() {
        return Err(berrors::annotate(berrors::ERR_STORAGE_INVALID_CONFIG, "invalid GCS endpoint URL"));
    }
    check_ctx(ctx)?;
    let mut builder = opendal::services::Gcs::default().bucket(&gcs.bucket);
    if !gcs.endpoint.is_empty() {
        builder = builder.endpoint(&gcs.endpoint);
    }
    let http = crate::s3client::http_client()?;
    let token = crate::gcsclient::token_loader(&gcs.credentials_blob, opts.no_credentials, &http)?;
    match &token {
        Some(loader) => builder = builder.credential_provider(Arc::clone(loader)),
        None => builder = builder.skip_signature().disable_vm_metadata().disable_config_load(),
    }
    let gcs_client = crate::gcsclient::GcsClient {
        ctx: tidb_aws_sdk::signing_context(http.clone()),
        http: http.clone(),
        token,
        endpoint: if gcs.endpoint.is_empty() { "https://storage.googleapis.com".to_owned() } else { gcs.endpoint.clone() },
        access_rec: opts.access_recording.clone(),
    };
    if !gcs.predefined_acl.is_empty() {
        builder = builder.predefined_acl(&gcs.predefined_acl);
    }
    if !gcs.storage_class.is_empty() {
        builder = builder.default_storage_class(&gcs.storage_class);
    }
    let op = {
        let _guard = tidb_goruntime::proc::enter(RUNTIME.handle());
        opendal::Operator::new(builder)
            .map_err(|e| native_error(&e))?
            .with_context(opendal::OperationContext::new().with_http_transport(opendal::HttpTransporter::new(
                crate::gcsclient::Transport {
                    sender: opendal_http_transport_reqwest::ReqwestTransport::new(http),
                    access_rec: opts.access_recording.clone(),
                },
            )))
    };
    let storage = CloudStorage {
        op,
        flavor: Flavor::Gcs,
        bucket: gcs.bucket.clone(),
        raw_prefix: gcs.prefix.clone(),
        bucket_prefix: BucketPrefix::new(&gcs.bucket, &gcs.prefix),
        access_rec: opts.access_recording.clone(),
        client: CloudClient::Gcs(gcs_client),
    };
    check_permissions(ctx, &storage, &opts.check_permissions)?;
    Ok(storage)
}

/// Go `newAzureBlobStorage`: `getAzureServiceClientBuilder`'s credential
/// (an explicit SAS, an explicit shared key, the environment's service
/// principal, `AZURE_STORAGE_KEY`, else `DefaultAzureCredential`), the
/// container's `GetProperties`, and the access tier and encryption checks.
pub fn new_azure_blob_storage(ctx: &Context, az: &AzureBlobStorage, opts: &Options) -> Result<CloudStorage> {
    check_ctx(ctx)?;
    if az.bucket.is_empty() {
        return Err(Error::other("bucket(container) cannot be empty to access azure blob storage"));
    }
    let explicit_sas = !az.account_name.is_empty() && !az.access_sig.is_empty();
    let explicit_key = !az.account_name.is_empty() && !az.shared_key.is_empty();
    let account = if az.account_name.is_empty() {
        std::env::var("AZURE_STORAGE_ACCOUNT").unwrap_or_default()
    } else {
        az.account_name.clone()
    };
    if account.is_empty() {
        return Err(Error::other("account name cannot be empty to access azure blob storage"));
    }
    // Go: an explicit SAS without an endpoint goes into the service URL; a
    // custom endpoint is used as given, its query being the SAS.
    let endpoint = if !az.endpoint.is_empty() {
        az.endpoint.clone()
    } else if explicit_sas {
        format!("https://{account}.blob.core.windows.net/?{}", az.access_sig.trim_start_matches('?'))
    } else {
        format!("https://{account}.blob.core.windows.net")
    };
    let mut config = tidb_azure_sdk::AzureConfig::default().from_env();
    config.account_name = Some(account.clone());
    config.account_key = None;
    config.sas_token = None;
    let credentials = if opts.no_credentials {
        None
    } else if explicit_sas {
        config.sas_token = Some(
            reqwest::Url::parse(&endpoint).ok().and_then(|url| url.query().map(str::to_owned)).unwrap_or_default(),
        );
        Some(tidb_azure_sdk::Credentials::new(config, false).map_err(Error::other)?)
    } else if explicit_key {
        config.account_key = Some(az.shared_key.clone());
        Some(tidb_azure_sdk::Credentials::new(config, false).map_err(|e| Error::other(format!("Failed to get azure sharedKey credential: {e}")))?)
    } else {
        // Go tries the service principal first and falls back when its
        // constructor rejects the configuration.
        let principal = [&config.client_id, &config.client_secret, &config.tenant_id]
            .iter()
            .all(|value| value.as_ref().is_some_and(|s| !s.is_empty()));
        let direct = principal.then(|| tidb_azure_sdk::Credentials::new(config.clone(), true).ok()).flatten();
        match direct {
            Some(credential) => Some(credential),
            None => match std::env::var("AZURE_STORAGE_KEY").ok().filter(|key| !key.is_empty()) {
                Some(key) => {
                    config.account_key = Some(key);
                    Some(tidb_azure_sdk::Credentials::new(config, false).map_err(|e| Error::other(format!("Failed to get azure sharedKey credential: {e}")))?)
                }
                None => Some(tidb_azure_sdk::Credentials::new(config, false).map_err(Error::other)?),
            },
        }
    }
    .map(Arc::new);
    // Go `newAzureBlobStorageWithClientBuilder`: the service URL must parse;
    // neither the parser's nor the SDK's error is kept, both quote the URL.
    if tidb_go_url::parse(&endpoint).is_err() {
        return Err(berrors::annotate(berrors::ERR_STORAGE_INVALID_CONFIG, "invalid Azure endpoint URL"));
    }
    // The SAS is sent as the endpoint's query; the data endpoint drops it
    // and the signer appends it once.
    let mut data_endpoint = reqwest::Url::parse(&endpoint).map_err(|_| Error::other("invalid Azure endpoint"))?;
    if explicit_sas {
        data_endpoint.set_query(None);
    }
    let azure_client = crate::azclient::AzureClient {
        http: crate::s3client::http_client()?,
        endpoint: data_endpoint.as_str().trim_end_matches('/').to_owned(),
        container: az.bucket.clone(),
        signer: tidb_azure_sdk::Signer(credentials),
    };
    if azure_client.signer.0.is_some() {
        run_client(ctx, azure_client.get_container_properties())?;
    }
    let has_key = az.encryption_key.is_some();
    if (!az.encryption_scope.is_empty() || has_key) && !az.storage_class.is_empty() {
        return Err(Error::other(
            "Set Blob Tier cannot be used with customer-provided key/scope. Please don't supply the access-tier when use encryption-key or encryption-scope.",
        ));
    }
    if !az.encryption_scope.is_empty() && has_key {
        return Err(Error::other(
            "Undefined input: There are both encryption-scope and customer provided key. Please select only one to encrypt blobs.",
        ));
    }
    let tier = match az.storage_class.as_str() {
        "Archive" | "archive" => "Archive",
        "Cool" | "cool" => "Cool",
        "Hot" | "hot" => "Hot",
        other => other,
    };
    let op = {
        let _guard = tidb_goruntime::proc::enter(RUNTIME.handle());
        // The transport authenticates every request; `opendal` signs none
        // and consults no ambient credential chain.
        let mut builder = opendal::services::Azblob::default()
            .skip_signature()
            .container(&az.bucket)
        .endpoint(&azure_client.endpoint)
        .account_name(&account);
        if let Some(key) = &az.encryption_key {
            builder = builder
                .encryption_algorithm("AES256")
                .encryption_key(&key.encryption_key)
                .encryption_key_sha256(&key.encryption_key_sha256);
        }
        let transport = crate::azclient::Transport {
            client: tidb_azure_sdk::Transport {
                sender: opendal_http_transport_reqwest::ReqwestTransport::new(azure_client.http.clone()),
                signer: azure_client.signer.clone(),
            },
            tier: tier.to_owned(),
            scope: az.encryption_scope.clone(),
        };
        opendal::Operator::new(builder)
            .map_err(|e| native_error(&e))?
            .with_context(opendal::OperationContext::new().with_http_transport(opendal::HttpTransporter::new(transport)))
    };
    let storage = CloudStorage {
        op,
        flavor: Flavor::Azure,
        bucket: az.bucket.clone(),
        raw_prefix: az.prefix.clone(),
        bucket_prefix: BucketPrefix::new(&az.bucket, &az.prefix),
        access_rec: opts.access_recording.clone(),
        client: CloudClient::Azure(azure_client),
    };
    check_permissions(ctx, &storage, &opts.check_permissions)?;
    Ok(storage)
}

/// The error code of a service's XML refusal, empty when it names none.
pub(crate) fn service_error_code(body: &[u8]) -> String {
    #[derive(serde::Deserialize)]
    struct ServiceError {
        #[serde(rename = "Code")]
        code: String,
    }
    quick_xml::de::from_reader::<_, ServiceError>(body).map(|e| e.code).unwrap_or_default()
}

/// Go `s3like.CheckPermissions` over `s3Client` and OSS's client (and KS3's
/// `permissionCheckFnKS3`), as the storages' constructors run it: each
/// permission one request whose status decides, in the caller's order. Go's
/// GCS and Azure storages check nothing.
pub(crate) fn check_permissions(ctx: &Context, storage: &CloudStorage, perms: &[storeapi::Permission]) -> Result<()> {
    for perm in perms {
        check_permission(ctx, storage, *perm).map_err(|e| {
            let message = if storage.flavor == Flavor::Ks3 {
                format!("check permission {} failed due to {e}", perm.as_str())
            } else {
                format!("check permission failed due to permission {}: {e}", perm.as_str())
            };
            berrors::annotate(berrors::ERR_STORAGE_INVALID_PERMISSION, message)
        })?;
    }
    Ok(())
}

/// Go `CheckBucketExistence`, `CheckListObjects` (one key under the prefix),
/// `CheckGetObject` (a random key, `NoSuchKey` meaning the permission is
/// there) and `CheckPutAndDeleteObject`.
fn check_permission(ctx: &Context, storage: &CloudStorage, perm: storeapi::Permission) -> Result<()> {
    use storeapi::Permission as P;
    let key = storage.bucket_prefix.object_key(&format!("perm-check/{}", uuid::Uuid::new_v4()));
    if matches!(perm, P::PutObject | P::PutAndDeleteObject) {
        let key = protect_key(key);
        let put = run(ctx, storage.op.write(&key, b"check".to_vec())).map(|_| ());
        // Go deletes the probe even when the put failed.
        let delete = run(ctx, storage.op.delete(&key));
        return put.and(delete);
    }
    let prefix = storage.bucket_prefix.prefix_str();
    let (status, body) = match &storage.client {
        CloudClient::S3(client) => run_client(ctx, client.permission_request(perm, prefix, &key))?,
        CloudClient::Oss(client) => {
            run_client(ctx, crate::ossstore::permission_request(client, perm, prefix, &key))?
        }
        CloudClient::Gcs(_) | CloudClient::Azure(_) => return Ok(()),
    };
    if (200..300).contains(&status) {
        return Ok(());
    }
    let code = service_error_code(&body);
    if perm == P::GetObject && code == crate::s3client::NO_SUCH_KEY {
        return Ok(());
    }
    Err(Error::other(if code.is_empty() { format!("HTTP {status}") } else { format!("{code}: HTTP {status}") }))
}

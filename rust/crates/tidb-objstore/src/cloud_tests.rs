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

//! The requests an S3, GCS or Azure storage sends, seen by a local server.

use std::io::{BufRead, BufReader, Read, Write};
use std::sync::atomic::Ordering::SeqCst;
use std::sync::{Arc, Mutex};

use tidb_gocontext::Context;
use tidb_proto::backup::{storage_backend::Backend, StorageBackend, S3};

use crate::storeapi::{Options, Storage, WriterOption};

/// One request: its first line, its headers (lower-case names) and body.
#[derive(Clone, Debug, Default)]
struct Seen {
    line: String,
    headers: Vec<(String, String)>,
    body: String,
}

impl Seen {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers.iter().find(|(k, _)| k == name).map(|(_, v)| v.as_str())
    }
}

/// An answer: the status line, extra headers and the body; the content
/// length is `len` when the body is meant to break off.
struct Answer {
    status: &'static str,
    headers: String,
    body: String,
    len: Option<usize>,
}

fn answer(status: &'static str, headers: &str, body: &str) -> Answer {
    Answer { status, headers: headers.to_owned(), body: body.to_owned(), len: None }
}

/// A server that answers `reply(number, request)` and keeps what it saw.
fn serve(reply: impl Fn(usize, &Seen) -> Answer + Send + 'static) -> (String, Arc<Mutex<Vec<Seen>>>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = Arc::clone(&seen);
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { return };
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut request = Seen::default();
            if reader.read_line(&mut request.line).unwrap_or(0) == 0 {
                continue;
            }
            request.line = request.line.trim().trim_end_matches(" HTTP/1.1").to_owned();
            loop {
                let mut header = String::new();
                reader.read_line(&mut header).unwrap();
                let Some((k, v)) = header.trim().split_once(':') else { break };
                request.headers.push((k.to_lowercase(), v.trim().to_owned()));
            }
            let len = request.header("content-length").map_or(0, |v| v.parse().unwrap());
            let mut body = vec![0; len];
            reader.read_exact(&mut body).unwrap();
            request.body = String::from_utf8_lossy(&body).into_owned();
            let number = {
                let mut log = log.lock().unwrap();
                log.push(request.clone());
                log.len() - 1
            };
            let Answer { status, headers, body, len } = reply(number, &request);
            let len = len.unwrap_or(body.len());
            let _ = write!(
                stream,
                "HTTP/1.1 {status}\r\n{headers}Content-Length: {len}\r\nConnection: close\r\n\r\n{body}"
            );
        }
    });
    (format!("http://{addr}"), seen)
}

/// A path-style S3 backend of another provider than AWS, whose region is not
/// detected.
fn s3_backend(endpoint: &str) -> S3 {
    S3 {
        endpoint: endpoint.to_owned(),
        bucket: "b".into(),
        prefix: "p".into(),
        provider: "minio".into(),
        region: "us-east-1".into(),
        access_key: "ak".into(),
        secret_access_key: "sk".into(),
        force_path_style: true,
        ..S3::default()
    }
}

fn open(s3: S3, opts: &Options) -> (crate::error::Result<Arc<dyn Storage>>, S3) {
    let mut backend = StorageBackend { backend: Some(Backend::S3(s3)) };
    let storage = crate::new_with_backend(&Context::background(), &mut backend, Some(opts));
    match backend.backend {
        Some(Backend::S3(s3)) => (storage, s3),
        other => panic!("{other:?}"),
    }
}

/// Go `s3store.newRetryer`: a 503 is asked again, each attempt counted
/// (`RecordRequests` runs inside the SDK's attempts).
#[test]
fn s3_request_is_sent_again_after_503() {
    let (endpoint, seen) = serve(|n, _| match n {
        0 => answer("503 Service Unavailable", "", "<Error><Code>SlowDown</Code><Message>m</Message></Error>"),
        1 => answer("200 OK", "ETag: \"e\"\r\n", ""),
        _ => answer("200 OK", "", "data"),
    });
    let stats = Arc::new(tidb_objstore_recording::AccessStats::default());
    let opts = Options { access_recording: Some(Arc::clone(&stats)), ..Options::default() };
    let storage = open(s3_backend(&endpoint), &opts).0.unwrap();
    let ctx = Context::background();
    storage.write_file(&ctx, "f", b"data").unwrap();
    let lines = || seen.lock().unwrap().iter().map(|s| s.line.clone()).collect::<Vec<_>>();
    assert_eq!(lines(), ["PUT /b/p/f", "PUT /b/p/f"]);
    // The second is signed anew, a second or more later.
    let date = |n: usize| seen.lock().unwrap()[n].header("x-amz-date").unwrap().to_owned();
    assert!(date(0) < date(1), "{} {}", date(0), date(1));
    assert_eq!(storage.read_file(&ctx, "f").unwrap(), b"data");
    assert_eq!((stats.requests.get.load(SeqCst), stats.requests.put.load(SeqCst)), (1, 2));
}

/// Go `s3like.RecordAPICall` in `TestClientIsObjectExists`,
/// `TestClientListObjects` and `TestContentMD5OptionForS3Compatible`: each
/// call counts once, failed or not, and each page of a listing.
#[test]
fn s3_api_calls_are_counted() {
    use tidb_objstore_s3like::metrics as m;
    let (endpoint, _) = serve(|_, request| {
        if request.line.starts_with("PUT") {
            return answer("200 OK", "ETag: \"e\"\r\n", "");
        }
        if request.line.starts_with("HEAD") {
            let status = if request.line.ends_with("/gone") { "404 Not Found" } else { "403 Forbidden" };
            return answer(status, "", "");
        }
        let object = |key: &str| {
            format!("<Contents><Key>p/{key}</Key><Size>1</Size><LastModified>2026-01-01T00:00:00.000Z</LastModified><ETag>e</ETag></Contents>")
        };
        let body = if request.line.contains("continuation-token=") {
            format!("<IsTruncated>false</IsTruncated>{}", object("c"))
        } else {
            format!(
                "<IsTruncated>true</IsTruncated><NextContinuationToken>t</NextContinuationToken>{}{}",
                object("a"),
                object("b")
            )
        };
        answer("200 OK", "", &format!("<ListBucketResult>{body}</ListBucketResult>"))
    });
    let counted = || {
        [m::API_CALL_PUT_OBJECT, m::API_CALL_HEAD_OBJECTS, m::API_CALL_LIST_OBJECTS]
            .map(|api| m::S3_API_CALL_COUNTER.with_label_values(&[m::BACKEND_S3, api]).get())
    };
    let ctx = Context::background();
    let storage = open(s3_backend(&endpoint), &Options::default()).0.unwrap();
    let before = counted();
    storage.write_file(&ctx, "f", b"data").unwrap();
    assert!(!storage.file_exists(&ctx, "gone").unwrap());
    storage.file_exists(&ctx, "denied").unwrap_err();
    let mut names = Vec::new();
    let option = crate::storeapi::WalkOption { list_count: 2, ..Default::default() };
    storage
        .walk_dir(&ctx, Some(&option), &mut |name, _| {
            names.push(name.to_owned());
            Ok(())
        })
        .unwrap();
    assert_eq!(names, ["a", "b", "c"]);
    let after = counted();
    assert_eq!([0, 1, 2].map(|i| after[i] - before[i]), [1.0, 2.0, 2.0]);
}

/// Go `Storage.doReadFile` and `s3ObjectReader.Read`: a body that breaks off
/// is read again, the reader's from its position.
#[test]
fn broken_s3_body_is_read_again() {
    let (endpoint, seen) = serve(|n, request| {
        if request.line.starts_with("HEAD") {
            return Answer { len: Some(4), ..answer("200 OK", "", "") };
        }
        let (status, headers, body) = match request.header("range") {
            None => ("200 OK", "", "data"),
            Some("bytes=1-3") => ("206 Partial Content", "Content-Range: bytes 1-3/4\r\n", "ata"),
            Some(_) => ("206 Partial Content", "Content-Range: bytes 2-3/4\r\n", "ta"),
        };
        match n {
            0 | 3 => Answer { len: Some(body.len()), ..answer(status, headers, "a") },
            _ => answer(status, headers, body),
        }
    });
    let ctx = Context::background();
    let storage = open(s3_backend(&endpoint), &Options::default()).0.unwrap();
    assert_eq!(storage.read_file(&ctx, "f").unwrap(), b"data");
    let option = crate::storeapi::ReaderOption { start_offset: Some(1), ..Default::default() };
    let mut reader = storage.open(&ctx, "f", Some(&option)).unwrap();
    let mut rest = Vec::new();
    reader.read_to_end(&mut rest).unwrap();
    assert_eq!(rest, b"ata");
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 5, "{seen:?}");
    assert_eq!((seen[3].header("range"), seen[4].header("range")), (Some("bytes=1-3"), Some("bytes=2-3")));
}

/// Serves `data` as the object of every key, whole or by range.
fn serve_object(data: String) -> (String, Arc<Mutex<Vec<Seen>>>) {
    serve(move |_, request| {
        if request.line.starts_with("HEAD") {
            return Answer { len: Some(data.len()), ..answer("200 OK", "", "") };
        }
        let Some(range) = request.header("range") else { return answer("200 OK", "", &data) };
        let (start, end) = range.strip_prefix("bytes=").unwrap().split_once('-').unwrap();
        let (start, end) = (start.parse::<usize>().unwrap(), end.parse::<usize>().unwrap_or(data.len() - 1));
        let headers = format!("Content-Range: bytes {start}-{end}/{}\r\n", data.len());
        answer("206 Partial Content", &headers, &data[start..=end])
    })
}

/// Go `s3ObjectReader`: one request streams the whole range, a seek ahead by
/// up to 64 KiB reads on, and any other seek asks for the rest of the object.
#[test]
fn an_s3_object_is_streamed_by_one_request() {
    use std::io::{Seek, SeekFrom};
    let data: String = (0..700_000).map(|i| format!("{i:07}\n")).collect();
    let (endpoint, seen) = serve_object(data.clone());
    let ctx = Context::background();
    let storage = open(s3_backend(&endpoint), &Options::default()).0.unwrap();
    for prefetch_size in [0, 100_000] {
        seen.lock().unwrap().clear();
        let ranges = || -> Vec<String> {
            seen.lock().unwrap().iter().filter_map(|s| s.header("range").map(str::to_owned)).collect()
        };
        let option = crate::storeapi::ReaderOption { start_offset: Some(8), prefetch_size, ..Default::default() };
        let mut reader = storage.open(&ctx, "f", Some(&option)).unwrap();
        let mut rest = String::new();
        reader.read_to_string(&mut rest).unwrap();
        assert!(rest == data[8..], "prefetch {prefetch_size}");
        assert_eq!(ranges(), ["bytes=8-5599999"], "prefetch {prefetch_size}");

        let mut line = [0; 8];
        let mut line_at = |reader: &mut dyn crate::objectio::Reader, pos| {
            assert_eq!(reader.seek(SeekFrom::Start(pos)).unwrap(), pos);
            reader.read_exact(&mut line).unwrap();
            assert_eq!(std::str::from_utf8(&line).unwrap(), &data[pos as usize..][..8]);
        };
        line_at(&mut *reader, 80);
        line_at(&mut *reader, 88 + 65_536);
        assert_eq!(ranges().len(), 2, "prefetch {prefetch_size}");
        line_at(&mut *reader, 800_000);
        assert_eq!(ranges()[1..], ["bytes=80-5599999", "bytes=800000-5599999"], "prefetch {prefetch_size}");

        assert_eq!(reader.seek(SeekFrom::End(5)).unwrap(), data.len() as u64);
        assert_eq!(reader.read(&mut [0; 8]).unwrap(), 0);
        let error = reader.seek(SeekFrom::Current(-6_000_000)).unwrap_err().to_string();
        assert!(error.contains("Seek in 'f': invalid offset to seek '-400000'."), "{error}");
    }
}

/// Go `prefetch.NewReader`: with a prefetch size the object is read before
/// the caller asks for it.
#[test]
fn an_object_is_read_ahead() {
    let (endpoint, seen) = serve_object("0123456789".to_owned());
    let ctx = Context::background();
    let storage = open(s3_backend(&endpoint), &Options::default()).0.unwrap();
    let option = crate::storeapi::ReaderOption { prefetch_size: 4, ..Default::default() };
    let mut reader = storage.open(&ctx, "f", Some(&option)).unwrap();
    let start = std::time::Instant::now();
    while !seen.lock().unwrap().iter().any(|request| request.line.starts_with("GET")) {
        assert!(start.elapsed() < std::time::Duration::from_secs(10), "nothing is read ahead");
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    let mut all = String::new();
    reader.read_to_string(&mut all).unwrap();
    assert_eq!(all, "0123456789");
}

/// Go `s3Client.buildPutObjectInput` and `MultipartWriter`:
/// `SSEKMSEncryptionContext` goes with the object, not with its parts.
#[test]
fn s3_writes_carry_the_sse_kms_context() {
    let (endpoint, seen) = serve(|_, request| {
        if request.line.ends_with("?uploads") || request.line.ends_with("?uploads=") {
            return answer("200 OK", "", "<InitiateMultipartUploadResult><UploadId>u</UploadId></InitiateMultipartUploadResult>");
        }
        if request.line.starts_with("POST") {
            return answer("200 OK", "", "<CompleteMultipartUploadResult><ETag>e</ETag></CompleteMultipartUploadResult>");
        }
        answer("200 OK", "ETag: \"e\"\r\n", "")
    });
    let s3 = S3 {
        sse: "aws:kms".into(),
        sse_kms_key_id: "k".into(),
        sse_kms_encryption_context: "Y29udGV4dA==".into(),
        ..s3_backend(&endpoint)
    };
    let ctx = Context::background();
    let storage = open(s3, &Options::default()).0.unwrap();
    storage.write_file(&ctx, "f", b"data").unwrap();
    let part = 5 * 1024 * 1024;
    let mut writer = storage.create(&ctx, "g", Some(&WriterOption { part_size: part, ..Default::default() })).unwrap();
    writer.write(&ctx, &vec![b'x'; part as usize * 2 + 1]).unwrap();
    writer.close(&ctx).unwrap();
    for request in seen.lock().unwrap().iter() {
        let context = request.header("x-amz-server-side-encryption-context");
        let creates = request.line == "PUT /b/p/f" || request.line.starts_with("POST /b/p/g?uploads");
        assert_eq!(context, creates.then_some("Y29udGV4dA=="), "{}", request.line);
    }
    assert!(seen.lock().unwrap().iter().any(|s| s.line.contains("partNumber=")));
}

/// Go `NewS3Storage`: the detected region and the bucket's Object Lock state
/// (`IsObjectLockEnabled`) are in the backend that TiKV is sent.
#[test]
fn s3_backend_learns_region_and_object_lock() {
    let lock = "<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled></ObjectLockConfiguration>";
    let (endpoint, seen) = serve(move |_, request| {
        if request.line.starts_with("HEAD") {
            answer("200 OK", "x-amz-bucket-region: eu-west-1\r\n", "")
        } else {
            answer("200 OK", "", lock)
        }
    });
    let s3 = S3 { provider: String::new(), region: String::new(), ..s3_backend(&endpoint) };
    let opts = Options { check_s3_object_lock_options: true, ..Options::default() };
    let (storage, resolved) = open(s3.clone(), &opts);
    storage.unwrap();
    assert_eq!(resolved.region, "eu-west-1");
    assert!(resolved.object_lock_enabled);
    let lines: Vec<String> = seen.lock().unwrap().iter().map(|s| s.line.clone()).collect();
    assert_eq!(lines, ["HEAD /b", "GET /b?object-lock="]);
    assert!(seen.lock().unwrap()[1].header("authorization").unwrap().contains("/eu-west-1/s3/"));
    // Not asked for, not checked.
    let (_, resolved) = open(s3, &Options::default());
    assert!(!resolved.object_lock_enabled);
}

/// Go `isGCSS3Compatible`: such a storage sends no HeadBucket.
#[test]
fn gcs_s3_compatible_endpoints_skip_region_detection() {
    let (endpoint, seen) = serve(|_, _| answer("403 Forbidden", "", ""));
    let s3 = S3 { provider: "GCS".into(), ..s3_backend(&endpoint) };
    open(s3, &Options::default()).0.unwrap();
    assert!(seen.lock().unwrap().is_empty());
    let of = |provider: &str, endpoint: &str| {
        crate::cloud::is_gcs_s3_compatible(&S3 { provider: provider.into(), endpoint: endpoint.into(), ..S3::default() })
    };
    assert!(of("gcs", ""));
    assert!(of("", "https://storage.googleapis.com"));
    assert!(of("aws", "https://bucket.Storage.GoogleApis.com:443/"));
    assert!(!of("", ""));
    assert!(!of("", "https://notstorage.googleapis.com"));
    assert!(!of("", "https://storage.googleapis.com.example.com"));
}

/// The SDK's error text names the service's code and message, never the
/// request.
#[test]
fn s3_failure_names_the_services_code() {
    let body = "<Error><Code>AccessDenied</Code><Message>Access Denied</Message><Resource>/b/p/f</Resource></Error>";
    let (endpoint, _) = serve(move |_, request| {
        answer("403 Forbidden", "", if request.line.starts_with("HEAD") { "" } else { body })
    });
    let ctx = Context::background();
    let storage = open(s3_backend(&endpoint), &Options::default()).0.unwrap();
    let error = storage.read_file(&ctx, "f").unwrap_err().to_string();
    assert!(error.ends_with("api error AccessDenied: Access Denied"), "{error}");
    let s3 = S3 { provider: String::new(), ..s3_backend(&endpoint) };
    let Err(error) = open(s3, &Options::default()).0 else { panic!("a refused HeadBucket") };
    assert_eq!(error.to_string(), "failed to get region of bucket b: HeadBucket: api error Forbidden: HTTP 403");
}

/// A refused permission check names the service's code, for OSS as for S3.
#[test]
fn a_refused_oss_permission_names_the_services_code() {
    let (endpoint, _) = serve(|_, request| {
        if request.line.contains("location") {
            answer("200 OK", "", "<LocationConstraint>oss-cn-test</LocationConstraint>")
        } else {
            answer("403 Forbidden", "", "<Error><Code>AccessDenied</Code><Message>no</Message></Error>")
        }
    });
    let s3 = S3 { provider: "alibaba".into(), region: "cn-test".into(), ..s3_backend(&endpoint) };
    let opts = Options { check_permissions: vec![crate::storeapi::Permission::ListObjects], ..Options::default() };
    let Err(error) = open(s3, &opts).0 else { panic!("a refused permission check") };
    let error = error.to_string();
    assert!(error.contains("AccessDenied: HTTP 403"), "{error}");
}

/// Go sends `prefix + name` as it is (`storeapi.BucketPrefix.ObjectKey`).
#[test]
fn s3_keys_are_sent_as_they_are() {
    let (endpoint, seen) = serve(|_, request| {
        if request.line.starts_with("DELETE") {
            answer("204 No Content", "", "")
        } else {
            answer("200 OK", "ETag: \"e\"\r\n", "x")
        }
    });
    let ctx = Context::background();
    let storage = open(s3_backend(&endpoint), &Options::default()).0.unwrap();
    storage.read_file(&ctx, "a//b.csv").unwrap();
    storage.read_file(&ctx, "/c.csv").unwrap();
    storage.delete_files(&ctx, &["a//b.csv".to_owned()]).unwrap();
    assert_eq!(
        seen.lock().unwrap().iter().map(|s| s.line.clone()).collect::<Vec<_>>(),
        ["GET /b/p/a//b.csv", "GET /b/p//c.csv", "DELETE /b/p/a//b.csv"]
    );
    // The HTTP client would resolve these to another object.
    for name in ["a/./b.csv", "../b.csv"] {
        let error = storage.read_file(&ctx, name).unwrap_err().to_string();
        assert!(error.contains("path segment is not supported"), "{error}");
    }
    assert_eq!(seen.lock().unwrap().len(), 3);
}

/// Go `aws.NewCredentialsCache(assumeRoleProvider)`: one role is assumed for
/// many requests, and again once its credentials have expired.
#[test]
fn assumed_role_is_kept_until_it_expires() {
    #[derive(Debug)]
    struct Provider(std::sync::atomic::AtomicUsize, Option<std::time::Duration>);
    impl reqsign_core::ProvideCredential for Provider {
        type Credential = tidb_aws_sdk::AwsCredential;
        async fn provide_credential(
            &self,
            _: &reqsign_core::Context,
        ) -> reqsign_core::Result<Option<tidb_aws_sdk::AwsCredential>> {
            self.0.fetch_add(1, SeqCst);
            let now = reqsign_core::time::Timestamp::now();
            Ok(Some(tidb_aws_sdk::AwsCredential {
                access_key_id: "ak".into(),
                secret_access_key: "sk".into(),
                session_token: None,
                expires_in: Some(self.1.map_or(now, |left| now + left)),
            }))
        }
    }
    for (left, calls) in [(Some(std::time::Duration::from_secs(900)), 1), (None, 2)] {
        let provider = Arc::new(Provider(Default::default(), left));
        let cache = crate::s3client::CredentialsCache {
            provider: Arc::clone(&provider) as _,
            current: Default::default(),
        };
        let ctx = tidb_aws_sdk::signing_context(crate::s3client::http_client().unwrap());
        crate::cloud::RUNTIME.block_on(async {
            use reqsign_core::ProvideCredential as _;
            cache.provide_credential(&ctx).await.unwrap().unwrap();
            cache.provide_credential(&ctx).await.unwrap().unwrap();
        });
        assert_eq!(provider.0.load(SeqCst), calls);
    }
}

/// Every request asks for the service version of Go's SDK (azblob
/// `generated.ServiceVersion`), whichever client sends it.
#[test]
fn azure_requests_name_the_sdks_service_version() {
    let (endpoint, seen) = serve(|_, request| {
        let copied = "x-ms-copy-id: c\r\nx-ms-copy-status: success\r\n";
        match request.line.split(' ').next() {
            Some("PUT") if request.header("x-ms-copy-source").is_some() => answer("202 Accepted", copied, ""),
            Some("PUT") => answer("201 Created", "", ""),
            Some("HEAD") => answer("200 OK", copied, ""),
            _ => answer("200 OK", "", ""),
        }
    });
    let azure = tidb_proto::backup::AzureBlobStorage {
        endpoint,
        bucket: "c".into(),
        account_name: "acct".into(),
        shared_key: "a2V5".into(),
        ..Default::default()
    };
    let ctx = Context::background();
    let storage = crate::cloud::new_azure_blob_storage(&ctx, &azure, &Options::default()).unwrap();
    storage.write_file(&ctx, "f", b"data").unwrap();
    let spec = crate::storeapi::CopySpec { from: "f".into(), to: "g".into() };
    storage.as_copier().unwrap().copy_from(&ctx, &storage, &spec).unwrap();
    let seen = seen.lock().unwrap();
    let requests = seen.iter().map(|s| (s.line.as_str(), s.header("x-ms-version"))).collect::<Vec<_>>();
    let version = Some("2025-11-05");
    assert_eq!(
        requests,
        [("GET /c?restype=container", version), ("PUT /c/f", version), ("PUT /c/g", version), ("HEAD /c/g", version)]
    );
    assert!(seen.iter().all(|s| s.header("authorization").is_some_and(|v| v.starts_with("SharedKey acct:"))));
}

/// Go's `RecordRequests` is the last Finalize step: a request without
/// credentials never reaches it, on either of the storage's paths.
#[test]
fn an_unsigned_s3_request_is_not_counted() {
    #[derive(Debug)]
    struct Refused;
    impl reqsign_core::ProvideCredential for Refused {
        type Credential = tidb_aws_sdk::AwsCredential;
        async fn provide_credential(
            &self,
            _: &reqsign_core::Context,
        ) -> reqsign_core::Result<Option<tidb_aws_sdk::AwsCredential>> {
            Ok(None)
        }
    }
    let stats = Arc::new(tidb_objstore_recording::AccessStats::default());
    let http = crate::s3client::http_client().unwrap();
    let mut signer = crate::s3_transport::Signer {
        ctx: tidb_aws_sdk::signing_context(http),
        credentials: Some(Arc::new(Refused)),
        region: "r".into(),
        bucket: "b".into(),
        path_style: true,
        ks3: false,
        access_rec: Some(Arc::clone(&stats)),
    };
    let request = || http::Request::get("http://127.0.0.1:1/b/f").body(()).unwrap();
    crate::cloud::RUNTIME.block_on(async {
        assert_eq!(signer.sign(request()).await.unwrap_err(), "get identity: get credentials failed");
        assert_eq!(stats.requests.get.load(SeqCst), 0);
        signer.credentials = None;
        signer.sign(request()).await.unwrap();
        assert_eq!(stats.requests.get.load(SeqCst), 1);
    });
}

/// A read ends with its context: `read_to_end` and the import's reader read
/// again after `Interrupted`, so a cancelled read must not say that.
#[test]
fn a_cancelled_read_is_not_tried_again() {
    let (endpoint, _) = serve(|_, _| answer("200 OK", "", "abc"));
    let storage = open(s3_backend(&endpoint), &Options::default()).0.unwrap();
    let (ctx, cancel) = Context::with_cancel(&Context::background());
    let mut reader = storage.open(&ctx, "f", None).unwrap();
    cancel.cancel();
    let error = reader.read(&mut [0; 8]).unwrap_err();
    assert_eq!((error.kind(), error.to_string().as_str()), (std::io::ErrorKind::Other, "context canceled"));
}

//! Go `gcs_test.go`'s `TestGCSWriterAbortsOnError` (7f48017da68), against a
//! local server speaking GCS's XML multipart API.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering::SeqCst};
use std::sync::Arc;

use tidb_gocontext::Context;
use tidb_proto::backup::Gcs;

use crate::storeapi::{Options, Storage, WriterOption};

#[derive(Default)]
struct Faults {
    deletes: AtomicI32,
    fail_stage: AtomicBool,
    fail_finalize: AtomicBool,
    fail_delete: AtomicBool,
}

/// Answers initiate (`POST ?uploads`), stage (`PUT ?partNumber=`), finalize
/// (`POST ?uploadId=`) and abort (`DELETE ?uploadId=`).
fn serve(faults: Arc<Faults>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { return };
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut line = String::new();
            if reader.read_line(&mut line).unwrap_or(0) == 0 {
                continue;
            }
            let mut parts = line.split_whitespace();
            let method = parts.next().unwrap_or_default().to_owned();
            let target = parts.next().unwrap_or_default().to_owned();
            let mut len = 0usize;
            loop {
                let mut header = String::new();
                reader.read_line(&mut header).unwrap();
                if header.trim().is_empty() {
                    break;
                }
                if let Some((k, v)) = header.split_once(':') {
                    if k.eq_ignore_ascii_case("content-length") {
                        len = v.trim().parse().unwrap();
                    }
                }
            }
            let mut body = vec![0; len];
            reader.read_exact(&mut body).unwrap();
            let query = target.split_once('?').map_or("", |(_, q)| q);
            let has_upload_id = query.split('&').any(|kv| kv.starts_with("uploadId="));
            let (status, headers, body) = match method.as_str() {
                "DELETE" if has_upload_id => {
                    faults.deletes.fetch_add(1, SeqCst);
                    if faults.fail_delete.load(SeqCst) { ("500 Internal Server Error", "", "") } else { ("204 No Content", "", "") }
                }
                "POST" if query.contains("uploads") => (
                    "200 OK",
                    "",
                    "<InitiateMultipartUploadResult><UploadId>test-upload-id</UploadId></InitiateMultipartUploadResult>",
                ),
                "POST" if has_upload_id => {
                    if faults.fail_finalize.load(SeqCst) { ("500 Internal Server Error", "", "") } else { ("200 OK", "", "") }
                }
                "PUT" if has_upload_id => {
                    if faults.fail_stage.load(SeqCst) { ("403 Forbidden", "", "") } else { ("200 OK", "ETag: \"etag\"\r\n", "") }
                }
                _ => ("200 OK", "", ""),
            };
            let _ = write!(
                stream,
                "HTTP/1.1 {status}\r\n{headers}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
        }
    });
    format!("http://{addr}")
}

/// Writes three parts of GCS's 5 MiB minimum through a multipart writer and
/// closes it.
fn write_and_close(store: &dyn Storage) -> crate::error::Result<()> {
    const PART: usize = 5 << 20;
    let ctx = Context::background();
    let mut w = store.create(
        &ctx,
        "test-object",
        Some(&WriterOption {
            concurrency: 1,
            part_size: PART as i64,
        }),
    )?;
    let part = vec![7; PART];
    let written = (0..3).try_for_each(|_| w.write(&ctx, &part).map(drop));
    let closed = w.close(&ctx);
    written.and(closed)
}

#[test]
fn test_gcs_writer_aborts_on_error() {
    let faults = Arc::new(Faults::default());
    let endpoint = serve(Arc::clone(&faults));
    let gcs = Gcs {
        bucket: "test-bucket".into(),
        endpoint,
        ..Default::default()
    };
    let opts = Options {
        no_credentials: true,
        ..Default::default()
    };
    let store = crate::new_gcs_storage(&Context::background(), &gcs, &opts).unwrap();
    let reset = || {
        for f in [
            &faults.fail_stage,
            &faults.fail_finalize,
            &faults.fail_delete,
        ] {
            f.store(false, SeqCst);
        }
        faults.deletes.store(0, SeqCst);
    };

    // A completed upload is not aborted.
    write_and_close(&store).unwrap();
    assert_eq!(faults.deletes.load(SeqCst), 0);

    // worker error aborts the upload
    reset();
    faults.fail_stage.store(true, SeqCst);
    write_and_close(&store).unwrap_err();
    assert_eq!(faults.deletes.load(SeqCst), 1);

    // finalize error aborts the upload
    reset();
    faults.fail_finalize.store(true, SeqCst);
    let err = write_and_close(&store).unwrap_err();
    assert!(
        err.message()
            .contains("failed to finalize multipart upload"),
        "{err}"
    );
    assert!(!err.message().contains("failed to cancel"), "{err}");
    assert_eq!(faults.deletes.load(SeqCst), 1);

    // finalize and cancel both fail
    reset();
    faults.fail_finalize.store(true, SeqCst);
    faults.fail_delete.store(true, SeqCst);
    let err = write_and_close(&store).unwrap_err();
    assert!(
        err.message()
            .starts_with("failed to cancel multipart upload: "),
        "{err}"
    );
    assert!(
        err.message()
            .contains("failed to finalize multipart upload"),
        "{err}"
    );
    assert_eq!(faults.deletes.load(SeqCst), 1);
}

/// Go `GCSWriter.Write` / `s3store.multipartWriter.Write` (4fc95de7828): the
/// part past the limit is refused before it is uploaded and the error
/// sticks through `Close`.
#[test]
fn test_writer_refuses_the_part_past_the_limit() {
    use crate::cloud::IntoFutureWriter as _;
    use crate::objectio::Writer as _;
    let faults = Arc::new(Faults::default());
    let endpoint = serve(Arc::clone(&faults));
    let gcs = Gcs {
        bucket: "test-bucket".into(),
        endpoint,
        ..Default::default()
    };
    let opts = Options {
        no_credentials: true,
        ..Default::default()
    };
    let store = crate::new_gcs_storage(&Context::background(), &gcs, &opts).unwrap();
    let ctx = Context::background();
    let writer = crate::cloud::run(
        &ctx,
        store
            .op
            .writer_with("limited")
            .chunk(4)
            .into_future_writer(),
    )
    .unwrap();
    let mut w = crate::cloud::CloudWriter {
        writer: Some(writer),
        err: None,
        ctx: ctx.clone(),
        max_parts: Some(2),
        parts: 0,
    };
    assert_eq!(w.write(&ctx, b"abcd").unwrap(), 4);
    assert_eq!(w.write(&ctx, b"efgh").unwrap(), 4);
    let err = w.write(&ctx, b"ijkl").unwrap_err();
    assert_eq!(err.message(), crate::storeapi::ERR_EXCEED_MAX_UPLOAD_PARTS);
    assert_eq!(w.write(&ctx, b"mnop").unwrap_err(), err);
    assert_eq!(w.close(&ctx).unwrap_err(), err);
}

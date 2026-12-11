//! Go `azblob_test.go`'s `TestAzblobConcurrentUpload` (0b84b155df1) against
//! a local server speaking the Blob service's block API, which also shows
//! the block size a writer stages (Go `azblobChunkSize` when the writer
//! option names none).

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};

use tidb_gocontext::Context;

use crate::storeapi::WriterOption;

/// What the server saw: the staged blocks' sizes, whole-blob puts' sizes,
/// and the committed block lists.
#[derive(Default)]
struct Seen {
    blocks: Vec<usize>,
    blobs: Vec<usize>,
    commits: usize,
}

fn serve(seen: Arc<Mutex<Seen>>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { return };
            let seen = Arc::clone(&seen);
            std::thread::spawn(move || {
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut line = String::new();
                if reader.read_line(&mut line).unwrap_or(0) == 0 {
                    return;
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
                if method == "PUT" {
                    let mut seen = seen.lock().unwrap();
                    if query.contains("comp=blocklist") {
                        seen.commits += 1;
                    } else if query.contains("comp=block") {
                        seen.blocks.push(len);
                    } else {
                        seen.blobs.push(len);
                    }
                }
                let _ = write!(stream, "HTTP/1.1 201 Created\r\nETag: \"etag\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
            });
        }
    });
    format!("http://{addr}/devstoreaccount1")
}

fn write(option: Option<&WriterOption>, data: &[u8]) -> Seen {
    let seen = Arc::new(Mutex::new(Seen::default()));
    let endpoint = serve(Arc::clone(&seen));
    let ctx = Context::background();
    let uri = format!("azure://test/concurrent?account-name=devstoreaccount1&account-key=a2V5&endpoint={endpoint}");
    let storage = crate::new_from_url(&ctx, &uri).unwrap();
    let mut w = storage.create(&ctx, "concurrent.bin", option).unwrap();
    w.write(&ctx, data).unwrap();
    w.close(&ctx).unwrap();
    let taken = std::mem::take(&mut *seen.lock().unwrap());
    taken
}

#[test]
fn azblob_concurrent_upload() {
    const MIB: usize = 1 << 20;
    // Go `TestAzblobConcurrentUpload`: the writer option's part size and
    // concurrency stage 4 MiB blocks, committed once.
    let data = vec![7; 20 * MIB];
    let seen = write(
        Some(&WriterOption {
            concurrency: 4,
            part_size: 4 * MIB as i64,
        }),
        &data,
    );
    assert_eq!(
        (seen.blocks, seen.blobs, seen.commits),
        (vec![4 * MIB; 5], Vec::new(), 1)
    );
    // Without a part size, a 6 MiB object fits Go's 64 MiB `azblobChunkSize`
    // and goes up in one put.
    let seen = write(None, &vec![7; 6 * MIB]);
    assert_eq!(
        (seen.blocks, seen.blobs, seen.commits),
        (Vec::new(), vec![6 * MIB], 0)
    );
}

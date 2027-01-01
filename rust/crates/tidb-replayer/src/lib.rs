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

//! Go `pkg/util/replayer`.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

pub mod zip;

use std::io;
use std::path::Path;
use std::sync::Once;
use tidb_goruntime::sync::RwLock;
use std::time::{SystemTime, UNIX_EPOCH};

use base64::engine::general_purpose::URL_SAFE;
use base64::Engine as _;

/// Go `planReplayerDirName`: the directory plan-replayer files live in.
pub const PLAN_REPLAYER_DIR_NAME: &str = "replayer";

/// Go `PlanReplayerTaskKey`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct PlanReplayerTaskKey {
    /// Go `SQLDigest`.
    pub sql_digest: String,
    /// Go `PlanDigest`.
    pub plan_digest: String,
}

/// Native boundary for Go `objectio.Writer` with its captured context.
pub trait ObjectWriter {
    /// Go `Writer.Write(ctx, p)`.
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize>;

    /// Go `Writer.Close(ctx)`.
    fn close(&mut self) -> io::Result<()>;
}

/// Go interface ownership: a boxed native `objectio.Writer` retains Write/Close.
impl<T: ObjectWriter + ?Sized> ObjectWriter for Box<T> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        (**self).write(bytes)
    }
    fn close(&mut self) -> io::Result<()> {
        (**self).close()
    }
}

/// Native boundary for the `storeapi.Storage.Create` operation this package uses.
pub trait Storage {
    /// Writer returned by `Create`.
    type Writer: ObjectWriter;

    /// Creates one storage-relative file.
    fn create(&self, path: &Path) -> io::Result<Self::Writer>;
}

/// Go `storeapi.Storage.Create(ctx, path, nil)`: the storages this package's
/// callers hand it (`extstore.GetGlobalExtStorage`) are `objstore`'s.
impl Storage for dyn tidb_objstore::storeapi::Storage {
    type Writer = StorageWriter;

    fn create(&self, path: &Path) -> io::Result<Self::Writer> {
        let ctx = tidb_gocontext::Context::background();
        let writer = tidb_objstore::storeapi::Storage::create(self, &ctx, &path.to_string_lossy(), None)?;
        Ok(StorageWriter { writer, ctx })
    }
}

/// Go `objectio.Writer` with the context its `Write` / `Close` take.
pub struct StorageWriter {
    writer: Box<dyn tidb_objstore::objectio::Writer>,
    ctx: tidb_gocontext::Context,
}

impl ObjectWriter for StorageWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        Ok(self.writer.write(&self.ctx, bytes)?)
    }

    fn close(&mut self) -> io::Result<()> {
        Ok(self.writer.close(&self.ctx)?)
    }
}

/// Native equivalent of Go `io.WriteCloser`.
pub trait WriteCloser {
    /// Writes bytes.
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize>;

    /// Closes the writer.
    fn close(&mut self) -> io::Result<()>;
}

/// The archive's `zip.NewWriter(zf)`.
impl io::Write for Box<dyn WriteCloser + Send> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        (**self).write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

struct FileWriter<W> {
    writer: W,
}

impl<W: ObjectWriter> WriteCloser for FileWriter<W> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.writer.write(bytes)
    }

    fn close(&mut self) -> io::Result<()> {
        self.writer.close()
    }
}

/// Go `NewFileWriter`.
pub fn new_file_writer<W: ObjectWriter>(writer: W) -> impl WriteCloser {
    FileWriter { writer }
}

/// Go `GeneratePlanReplayerFile`.
pub fn generate_plan_replayer_file<S: Storage + ?Sized>(
    storage: &S,
    is_capture: bool,
    is_continues_capture: bool,
) -> io::Result<(impl WriteCloser, String)> {
    let file_name = generate_plan_replayer_file_name(is_capture, is_continues_capture)?;
    let path = Path::new(get_plan_replayer_dir_name()).join(&file_name);
    let writer = storage.create(&path)?;
    Ok((new_file_writer(writer), file_name))
}

/// The random key and the time in the name of a dump's file.
pub fn file_name_key_and_time() -> io::Result<(String, i64)> {
    let time = match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(duration) => duration.as_nanos() as i64,
        Err(error) => -(error.duration().as_nanos() as i64),
    };
    let mut bytes = [0_u8; 16];
    getrandom::fill(&mut bytes).map_err(|error| io::Error::other(error.to_string()))?;
    Ok((URL_SAFE.encode(bytes), time))
}

/// Go `GeneratePlanReplayerFileName`.
pub fn generate_plan_replayer_file_name(
    is_capture: bool,
    is_continues_capture: bool,
) -> io::Result<String> {
    let (key, mut time) = file_name_key_and_time()?;
    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/util/replayer/InjectPlanReplayerFileNameTimeField", |value| {
        time = value.int();
    });
    if is_capture || is_continues_capture {
        return Ok(format!("capture_normal_replayer_{key}_{time}.zip"));
    }
    Ok(format!("replayer_{key}_{time}.zip"))
}

/// Go `PlanReplayerPath`, protected for safe Rust mutation.
pub static PLAN_REPLAYER_PATH: RwLock<String> = RwLock::new(String::new());

/// Go `PlanReplayerPathOnce`.
pub static PLAN_REPLAYER_PATH_ONCE: Once = Once::new();

/// Go `GetPlanReplayerDirName`.
pub const fn get_plan_replayer_dir_name() -> &'static str {
    PLAN_REPLAYER_DIR_NAME
}

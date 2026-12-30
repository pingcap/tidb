//! The storage doubles of the tests.

use std::sync::Arc;

use tidb_gocontext::Context;
use tidb_objstore::error::Result;
use tidb_objstore::storeapi::{ReaderOption, Storage, WalkOption, WriterOption};

/// Go `countingStorage`, `writeRecordStorage`, `writeFailStorage` and
/// `lockCaptureStorage`: `inner`, whose writes and close a test observes.
pub(crate) struct HookedStorage {
    pub(crate) inner: Arc<dyn Storage>,
    /// Sees each write first and may refuse it.
    pub(crate) on_write: Box<dyn Fn(&str, &[u8]) -> Result<()> + Send + Sync>,
    pub(crate) on_close: Box<dyn Fn() + Send + Sync>,
}

impl Storage for HookedStorage {
    fn write_file(&self, ctx: &Context, name: &str, data: &[u8]) -> Result<()> {
        (self.on_write)(name, data)?;
        self.inner.write_file(ctx, name, data)
    }
    fn read_file(&self, ctx: &Context, name: &str) -> Result<Vec<u8>> {
        self.inner.read_file(ctx, name)
    }
    fn file_exists(&self, ctx: &Context, name: &str) -> Result<bool> {
        self.inner.file_exists(ctx, name)
    }
    fn delete_file(&self, ctx: &Context, name: &str) -> Result<()> {
        self.inner.delete_file(ctx, name)
    }
    fn open(
        &self,
        ctx: &Context,
        path: &str,
        option: Option<&ReaderOption>,
    ) -> Result<Box<dyn tidb_objstore::objectio::Reader>> {
        self.inner.open(ctx, path, option)
    }
    fn delete_files(&self, ctx: &Context, names: &[String]) -> Result<()> {
        self.inner.delete_files(ctx, names)
    }
    fn walk_dir(
        &self,
        ctx: &Context,
        opt: Option<&WalkOption>,
        f: &mut dyn FnMut(&str, i64) -> Result<()>,
    ) -> Result<()> {
        self.inner.walk_dir(ctx, opt, f)
    }
    fn uri(&self) -> String {
        self.inner.uri()
    }
    fn create(
        &self,
        ctx: &Context,
        path: &str,
        option: Option<&WriterOption>,
    ) -> Result<Box<dyn tidb_objstore::objectio::Writer>> {
        self.inner.create(ctx, path, option)
    }
    fn rename(&self, ctx: &Context, old_file_name: &str, new_file_name: &str) -> Result<()> {
        self.inner.rename(ctx, old_file_name, new_file_name)
    }
    fn presign_file(&self, ctx: &Context, file_name: &str, expire: std::time::Duration) -> Result<String> {
        self.inner.presign_file(ctx, file_name, expire)
    }
    fn close(&self) {
        (self.on_close)();
        self.inner.close();
    }
}

//! Go `os` error text, and `path/filepath`, as local storage reports them.

use std::io;

pub use tidb_goruntime::go_filepath::{base, clean, dir, join, rel};
pub use tidb_goruntime::go_syscall::errno_text;

/// Go `*fs.PathError.Error()`: `op path: errno`.
pub fn path_error(op: &str, path: &str, error: &io::Error) -> crate::Error {
    let kind = if error.kind() == io::ErrorKind::NotFound {
        crate::ErrorKind::NotFound
    } else {
        crate::ErrorKind::Other
    };
    crate::Error::new(kind, format!("{op} {path}: {}", errno_text(error)))
}

/// Go `*os.LinkError.Error()`: `op old new: errno`.
pub fn link_error(op: &str, old: &str, new: &str, error: &io::Error) -> crate::Error {
    crate::Error::other(format!("{op} {old} {new}: {}", errno_text(error)))
}

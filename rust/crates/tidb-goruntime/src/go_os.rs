// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.

//! Go's `os` package: the host's name, and the calls that take permission bits.

use std::io;
use std::path::Path;

fn dir_builder(perm: u32) -> std::fs::DirBuilder {
    let mut builder = std::fs::DirBuilder::new();
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, perm);
    #[cfg(not(unix))]
    let _ = perm;
    builder
}

/// Go `os.Hostname()`.
///
/// # Errors
/// The system has no name (Go: "empty hostname").
pub fn hostname() -> io::Result<String> {
    match rustix::system::uname().nodename().to_string_lossy() {
        name if name.is_empty() => Err(io::Error::other("empty hostname")),
        name => Ok(name.into_owned()),
    }
}

/// Go `os.Mkdir(path, perm)`.
///
/// # Errors
/// The system's.
pub fn mkdir(path: impl AsRef<Path>, perm: u32) -> io::Result<()> {
    dir_builder(perm).create(path)
}

/// Go `os.MkdirAll(path, perm)`: `path` and the parents it lacks, all with
/// `perm`; a directory that exists is left as it is.
///
/// # Errors
/// The system's.
pub fn mkdir_all(path: impl AsRef<Path>, perm: u32) -> io::Result<()> {
    dir_builder(perm).recursive(true).create(path)
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt as _;

    #[test]
    fn directories_get_the_permission_bits() {
        let root = std::env::temp_dir().join(format!("go_os_{}", std::process::id()));
        let leaf = root.join("a/b");
        mkdir_all(&leaf, 0o700).unwrap();
        mkdir_all(&leaf, 0o755).unwrap();
        for path in [&root, &root.join("a"), &leaf] {
            assert_eq!(std::fs::metadata(path).unwrap().permissions().mode() & 0o777, 0o700);
        }
        assert_eq!(mkdir(&leaf, 0o700).unwrap_err().kind(), io::ErrorKind::AlreadyExists);
        std::fs::remove_dir_all(&root).unwrap();
    }
}

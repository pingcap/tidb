// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
//! The error texts of Go's `syscall` package, and `os.ReadFile` answering them.

/// Go `syscall.Errno.Error()`: the operating system's description starting in
/// lower case, without the number Rust's `Display` adds.
#[must_use]
pub fn errno_text(error: &std::io::Error) -> String {
    use std::io::ErrorKind;
    match error.kind() {
        ErrorKind::NotFound => "no such file or directory".to_owned(),
        ErrorKind::PermissionDenied => "permission denied".to_owned(),
        ErrorKind::AlreadyExists => "file exists".to_owned(),
        ErrorKind::IsADirectory => "is a directory".to_owned(),
        ErrorKind::NotADirectory => "not a directory".to_owned(),
        _ => {
            let text = error.to_string();
            let text = text.split(" (os error").next().unwrap_or(&text);
            let mut chars = text.chars();
            chars.next().map(|first| first.to_lowercase().chain(chars).collect()).unwrap_or_default()
        }
    }
}

/// Go `os.ReadFile`, whose error names the step that failed and the path.
pub fn read_file(path: &str) -> Result<Vec<u8>, String> {
    let failed = |step: &str, error: &std::io::Error| format!("{step} {path}: {}", errno_text(error));
    let mut file = std::fs::File::open(path).map_err(|error| failed("open", &error))?;
    let mut data = Vec::new();
    std::io::Read::read_to_end(&mut file, &mut data).map_err(|error| failed("read", &error))?;
    Ok(data)
}

#[cfg(test)]
mod tests {
    #[test]
    fn read_file_names_the_failed_step() {
        assert_eq!(super::read_file("/nosuch"), Err("open /nosuch: no such file or directory".to_owned()));
        assert_eq!(super::read_file("/"), Err("read /: is a directory".to_owned()));
    }

    #[test]
    fn errno_text_reads_like_go() {
        for (errno, want) in [
            (2, "no such file or directory"),
            (13, "permission denied"),
            (17, "file exists"),
            (20, "not a directory"),
            (21, "is a directory"),
            (28, "no space left on device"),
        ] {
            assert_eq!(super::errno_text(&std::io::Error::from_raw_os_error(errno)), want);
        }
    }
}

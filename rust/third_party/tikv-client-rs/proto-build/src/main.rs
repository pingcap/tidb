
// Runs on jemalloc, as TiDB's binaries do.
#[global_allocator]
static GLOBAL_ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;
// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashSet,
    ffi::{OsStr, OsString},
    fs, io,
    path::Path,
    process::Command,
};

const GENERATED_DIR: &str = "kvproto/src/generated";
const DESCRIPTOR_FILE: &str = "file_descriptor_set.bin";
const PROTOC_VERSION: &str = "libprotoc 36.2";

fn main() -> Result<(), Box<dyn std::error::Error>> {
    verify_protoc_version()?;
    let staging = tempfile::Builder::new()
        .prefix(".generated-")
        .tempdir_in("kvproto/src")?;
    let mut protos = glob::glob("proto/*.proto")?.collect::<Result<Vec<_>, _>>()?;
    protos.sort();

    let mut prost = prost_build::Config::new();
    prost.enable_type_names();
    // Go's SharedBytes custom fields borrow the received message body. Bytes
    // retains that ownership across native and TiDB consumers without a copy.
    prost.bytes([
        // Go coprocessor workers share the encoded DAG across requests.
        ".coprocessor.Request.data",
        ".coprocessor.BatchRequest.data",
        // ToPBRanges shares task boundaries, including across request clones.
        ".coprocessor.KeyRange.start",
        ".coprocessor.KeyRange.end",
        ".coprocessor.Response.data",
        ".coprocessor.BatchResponse.data",
        ".coprocessor.StoreBatchTaskResponse.data",
        ".kvrpcpb.TiFlashSystemTableResponse.data",
        // Every request of a statement shares its trace id (Go `req.TraceId =
        // traceID`).
        ".kvrpcpb.Context.trace_id",
    ]);

    // client-go attaches a *Consumption only after resource-control
    // admission. Most request contexts have no penalty report.
    prost.boxed(".kvrpcpb.ResourceControlContext.penalty");

    // Go's generated messages hold these optional sub-messages as pointers.
    // Inline, a region error (576 bytes), a key error (824) and the execution
    // details (680) made every response that carries them over 2 KB -- a
    // `GetResponse` was 2,120 bytes and the BatchCommands response 2,256 --
    // and the client moves a response through every layer of a request.
    for path in [
        "region_error",
        "exec_details_v2",
        ".kvrpcpb.GetResponse.error",
        ".kvrpcpb.ScanResponse.error",
        ".kvrpcpb.TxnHeartBeatResponse.error",
        ".kvrpcpb.CheckTxnStatusResponse.error",
        ".kvrpcpb.CheckSecondaryLocksResponse.error",
        ".kvrpcpb.CommitResponse.error",
        ".kvrpcpb.CleanupResponse.error",
        ".kvrpcpb.BatchGetResponse.error",
        ".kvrpcpb.BatchRollbackResponse.error",
        ".kvrpcpb.ScanLockResponse.error",
        ".kvrpcpb.ResolveLockResponse.error",
        ".kvrpcpb.GCResponse.error",
        ".kvrpcpb.KvPair.error",
        ".kvrpcpb.BufferBatchGetResponse.error",
    ] {
        prost.boxed(path);
    }

    tonic_prost_build::configure()
        .emit_rerun_if_changed(false)
        .build_server(true)
        .server_mod_attribute(".", "#[allow(non_camel_case_types)]")
        .include_file("mod.rs")
        .out_dir(staging.path())
        .file_descriptor_set_path(staging.path().join(DESCRIPTOR_FILE))
        .compile_with_config(prost, &protos, &["proto/include".into(), "proto".into()])?;

    use_borrowed_key_range_encoder(staging.path())?;
    install_generated_output(staging.path(), Path::new(GENERATED_DIR))?;
    Ok(())
}

fn use_borrowed_key_range_encoder(staging: &Path) -> io::Result<()> {
    // The custom Message implementation matches this exact two-field wire
    // contract. A schema or generator change must be reconciled explicitly.
    // The derive line before it varies with the prost version (newer prost
    // adds `Eq, Hash`), so it is matched as one `::prost::Message` derive.
    const DERIVED_FIELDS: &str = r#"pub struct KeyRange {
    #[prost(bytes = "bytes", tag = "1")]
    pub start: ::prost::bytes::Bytes,
    #[prost(bytes = "bytes", tag = "2")]
    pub end: ::prost::bytes::Bytes,
}"#;
    const FIELDS: &str = r#"#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct KeyRange {
    pub start: ::prost::bytes::Bytes,
    pub end: ::prost::bytes::Bytes,
}"#;
    let invalid = || {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "expected the generated coprocessor KeyRange wire fields",
        )
    };
    let path = staging.join("coprocessor.rs");
    let generated = fs::read_to_string(&path)?;
    if generated.matches(DERIVED_FIELDS).count() != 1 {
        return Err(invalid());
    }
    let fields = generated.find(DERIVED_FIELDS).ok_or_else(invalid)?;
    let derive = generated[..fields].trim_end_matches('\n');
    let derive_start = derive.rfind('\n').map_or(0, |index| index + 1);
    let line = &derive[derive_start..];
    if !(line.starts_with("#[derive(") && line.ends_with("::prost::Message)]")) {
        return Err(invalid());
    }
    let mut output = String::with_capacity(generated.len());
    output.push_str(&generated[..derive_start]);
    output.push_str(FIELDS);
    output.push_str(&generated[fields + DERIVED_FIELDS.len()..]);
    fs::write(path, output)
}

fn verify_protoc_version() -> io::Result<()> {
    let output = Command::new("protoc").arg("--version").output()?;
    let actual = String::from_utf8_lossy(&output.stdout);
    if output.status.success() && protoc_version_is_supported(&actual) {
        return Ok(());
    }

    Err(io::Error::new(
        io::ErrorKind::InvalidInput,
        format!(
            "protocol generation requires {PROTOC_VERSION}; found {}",
            actual.trim()
        ),
    ))
}

fn protoc_version_is_supported(version: &str) -> bool {
    version.trim() == PROTOC_VERSION
}

fn install_generated_output(staging: &Path, destination: &Path) -> io::Result<()> {
    fs::create_dir_all(destination)?;

    let staged_files = fs::read_dir(staging)?
        .map(|entry| {
            let entry = entry?;
            if !entry.file_type()?.is_file() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("unexpected generated output: {}", entry.path().display()),
                ));
            }
            Ok((entry.file_name(), entry.path()))
        })
        .collect::<io::Result<Vec<_>>>()?;
    let expected = staged_files
        .iter()
        .map(|(name, _)| name.clone())
        .collect::<HashSet<OsString>>();

    for (name, source) in staged_files {
        fs::copy(source, destination.join(name))?;
    }

    for entry in fs::read_dir(destination)? {
        let entry = entry?;
        let name = entry.file_name();
        if entry.file_type()?.is_file() && is_generated_output(&name) && !expected.contains(&name) {
            fs::remove_file(entry.path())?;
        }
    }

    Ok(())
}

fn is_generated_output(name: &OsStr) -> bool {
    name == OsStr::new(DESCRIPTOR_FILE) || Path::new(name).extension() == Some(OsStr::new("rs"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn protoc_version_is_pinned_for_cross_platform_descriptors() {
        assert!(protoc_version_is_supported("libprotoc 36.2\n"));
        assert!(!protoc_version_is_supported("libprotoc 3.20.3\n"));
        assert!(!protoc_version_is_supported("libprotoc 35.1\n"));
        assert!(!protoc_version_is_supported("libprotoc 36.3\n"));
    }

    #[test]
    fn installation_replaces_expected_and_removes_stale_generated_files() {
        let root = tempfile::tempdir().unwrap();
        let staging = root.path().join("staging");
        let destination = root.path().join("generated");
        fs::create_dir_all(&staging).unwrap();
        fs::create_dir_all(&destination).unwrap();

        fs::write(staging.join("mod.rs"), "new mod").unwrap();
        fs::write(staging.join("message.rs"), "new message").unwrap();
        fs::write(staging.join(DESCRIPTOR_FILE), b"new descriptor").unwrap();
        fs::write(destination.join("message.rs"), "old message").unwrap();
        fs::write(destination.join("span.rs"), "stale message").unwrap();
        fs::write(destination.join(DESCRIPTOR_FILE), b"old descriptor").unwrap();
        fs::write(destination.join("README.md"), "keep me").unwrap();

        install_generated_output(&staging, &destination).unwrap();

        assert_eq!(
            fs::read_to_string(destination.join("mod.rs")).unwrap(),
            "new mod"
        );
        assert_eq!(
            fs::read_to_string(destination.join("message.rs")).unwrap(),
            "new message"
        );
        assert_eq!(
            fs::read(destination.join(DESCRIPTOR_FILE)).unwrap(),
            b"new descriptor"
        );
        assert!(!destination.join("span.rs").exists());
        assert_eq!(
            fs::read_to_string(destination.join("README.md")).unwrap(),
            "keep me"
        );
    }

    #[test]
    fn installation_creates_a_missing_destination() {
        let root = tempfile::tempdir().unwrap();
        let staging = root.path().join("staging");
        let destination = root.path().join("generated");
        fs::create_dir_all(&staging).unwrap();
        fs::write(staging.join("mod.rs"), "generated").unwrap();

        install_generated_output(&staging, &destination).unwrap();

        assert_eq!(
            fs::read_to_string(destination.join("mod.rs")).unwrap(),
            "generated"
        );
    }
}

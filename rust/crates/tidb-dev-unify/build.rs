//! Present so the build-host feature pins apply. It reruns only when it
//! changes: a build script that names no input makes cargo list the
//! package's files through git on every invocation (~5 s here).
fn main() {
    println!("cargo::rerun-if-changed=build.rs");
}

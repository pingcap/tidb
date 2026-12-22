# Patched crates.io packages

Each directory is a crates.io release, unchanged except where listed, wired in
through `[patch.crates-io]` in `rust/Cargo.toml` so the server links ONE version
of each crate. Drop a directory (and its patch line) once upstream releases the
same change.

A path dependency's warnings are not capped the way a registry one's are, so a
crate whose upstream code warns under the pinned toolchain carries
`[lints.rust] warnings = "allow"` in its `Cargo.toml` (dlv-list, fail,
ordered-multimap, pprof, ring).

| crate | release | change |
| --- | --- | --- |
| fail | 0.5.1 | rand 0.8 -> 0.10 (`rand::random_bool`) |
| crc-fast | 1.10.0 | digest 0.10 -> 0.11 (`DynDigest` is unchanged) |
| tonic | 0.14.6 | base64 0.22 -> 0.23 |
| aws-config | 1.13.0 | sha1 0.10 -> 0.11 (SSO token cache file name) |
| pprof | 0.15.0 | nix 0.26 -> 0.31; `addr_validate` reads/writes its pipe with plain libc calls, so the first check (fd -1) fails with EBADF as before instead of asserting in a signal handler |
| ring | 0.17.14 | getrandom 0.2 -> 0.4 (`getrandom::fill`) |
| typespec | 1.1.0 | base64 0.22 -> 0.23 |
| typespec_client_core | 1.1.0 | base64 0.22 -> 0.23 |
| dlv-list | 0.5.2 | `const-random` optional: only its no-`std` build seeds from it |
| ordered-multimap | 0.7.3 | hashbrown 0.14 -> 0.17 (its `raw-entry` feature) |

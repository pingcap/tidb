# gmssl-libs

Build output of the GmSSL static library linked by the cgo code in
`pkg/util/pkdb_smsoft` and `pkg/util/pkdb_smsoft/gmx509`. Everything here
except this README is generated and gitignored:

- `include/` — GmSSL headers, shared by all platforms
- `<goos>-<goarch>/libgmssl.a` — the static archive for that platform

If the Go build fails with `cannot find -lgmssl`, the archive for your
platform is missing. Build it with:

    go generate ./pkg/util/pkdb_smsoft/...    # or: make gmssl-build

That runs `gmssl-build.sh`, which compiles the `third_party/gmssl` submodule
(the script initializes it) with the host C compiler. `make gmssl-clean`
removes the outputs.

The script supports Linux and macOS with the host C compiler and archiver
(`cc` and `ar`; on macOS, install the Xcode Command Line Tools). Symbols that
conflict with OpenSSL are renamed at compile time, so `objcopy` is not required.

The script checks `getentropy` support by compiling and linking locally; it does
not execute the probe or make network requests for this check. It selects
`rand_unix.c` when available, otherwise `rand.c` (`/dev/urandom`).
Archives without matching `.random-source` and `.symbol-renames` markers are
rebuilt automatically.
After changing the GmSSL submodule or other build settings, run `make gmssl-clean`.

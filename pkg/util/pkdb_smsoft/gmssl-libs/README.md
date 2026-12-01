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

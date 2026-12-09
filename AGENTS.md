# AGENTS.md

## Rules Automated Checks Cannot Catch

- Correctness and minimal diffs first: avoid unrelated refactors, speculative APIs, or hand-editing generated outputs (`make gogenerate` / `make parser`).
- For bug fixes, add a deterministic regression test (verify fail before fix, pass after fix).
- Never log or wrap raw credentials/secrets in logs, errors, or metrics (use `objstore.RedactURL` / `objstore.BackendOptions.Redacted()`, and never wrap raw `url.Parse` errors containing userinfo/tokens).
- Never run `make bazel_lint_changed` unless explicitly requested.
- For repo-specific terminology questions, check the local codebase before answering from general knowledge.

## Executable Verification & Gates

- Unit tests (auto-handles failpoints): `./tools/check/failpoint-go-test.sh --auto pkg/<pkg> -run <TestName>` (`-tags=intest,deadlock` alone does NOT enable failpoints).
- Bazel metadata gate: `./tools/check/needs-bazel-prepare.sh <base-ref>` (e.g. `origin/master`; if exit 0, run `make bazel_prepare` and include `*.bazel`/`*.bzl` updates).
- Integration test recording (do NOT pass `-record`): `(cd tests/integrationtest && ./run-tests.sh -r <suite/name>)`.
- RealTiKV tests (cleanup-safe): `./tools/check/realtikv-go-test.sh tests/realtikvtest/<dir> -run <TestName>`.
- PR metadata check: `./tools/check/check-pr-metadata.sh --title "<title>" --body-file <file>`.
- Agent docs & arch invariant check: `./tools/check/check-agent-docs.sh` and `go test ./tools/check/archtest`.
- Formatting & import order (changed Go files): `gofmt -s -w -r 'interface{} -> any' <files>` and `go run github.com/daixiang0/gci write --skip-generated <files>`.
- Before delivery on code changes: format changed Go files (`gofmt` + `gci`), run targeted tests + `make lint` (skip RealTiKV for fmt/docs-only changes).

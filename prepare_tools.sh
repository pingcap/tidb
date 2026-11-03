#! /bin/bash
set -euo pipefail

# Gazelle comes from Bazel (//:gazelle / make bazel_prepare), not go install.
# Host binary only needed for CI coverage collection.
GOBIN=/go/bin go install github.com/hawkingrei/bazel_collect@v0.0.0-20251226032103-89393073f416

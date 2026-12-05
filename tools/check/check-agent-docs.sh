#!/usr/bin/env bash
# Copyright 2026 PingCAP, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Mechanically checks all agent-facing docs for:
# 1. Broken repo-relative path references
# 2. References to non-existent Makefile targets
# 3. Backtick-wrapped normative keywords (`MUST`, `SHOULD`, `MAY`, `MUST NOT`)
# 4. Broken symlinks under .claude/skills (if directory exists)

set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "${script_dir}/../.." && pwd)"
cd "${repo_root}"

python3 - <<'PY'
import os, re, sys

repo = os.getcwd()
errors = []

# Collect agent-facing docs that exist in this checkout
doc_files = []
for root_file in ("AGENTS.md", "CLAUDE.md", "PLANS.md"):
    if os.path.isfile(root_file):
        doc_files.append(root_file)
for dirpath, _, filenames in os.walk("."):
    if dirpath.startswith("./.git"):
        continue
    for fn in filenames:
        rel = os.path.normpath(os.path.join(dirpath, fn))
        if rel in doc_files:
            continue
        if (
            fn in ("AGENTS.md", "SKILL.md")
            or rel.startswith("docs/agents/") and fn.endswith(".md")
            or rel.startswith(".agents/skills/") and fn.endswith(".md")
        ):
            doc_files.append(rel)

# Check .claude/skills symlinks if present
if os.path.isdir(".claude/skills"):
    for name in sorted(os.listdir(".claude/skills")):
        p = os.path.join(".claude/skills", name)
        if os.path.islink(p) and not os.path.exists(p):
            errors.append(f"broken symlink: {p} -> {os.readlink(p)}")

# Collect valid Makefile targets
make_targets = set()
if os.path.isfile("Makefile"):
    with open("Makefile", encoding="utf-8", errors="ignore") as f:
        for line in f:
            m = re.match(r"^([A-Za-z0-9_.-]+)\s*:", line)
            if m:
                make_targets.add(m.group(1))

normative_re = re.compile(r"`(MUST(?: NOT)?|SHOULD|MAY)`")
path_re = re.compile(r"`((?:\.agents|\.claude|\.github|docs|pkg|tools|tests|br|dumpling|lightning|cmd)/[A-Za-z0-9_./-]+)`")
make_bt_re = re.compile(r"`make\s+([a-zA-Z0-9_-]+)(?:\s[^`]*)?`")
make_cmd_re = re.compile(r"^\s*make\s+([a-zA-Z0-9_-]+)\b")

for doc in sorted(doc_files):
    with open(doc, encoding="utf-8") as f:
        text = f.read()
    in_fence = False
    for lineno, line in enumerate(text.splitlines(), 1):
        stripped = line.strip()
        if stripped.startswith("```"):
            in_fence = not in_fence
            continue
        if not in_fence and normative_re.search(line):
            errors.append(f"{doc}:{lineno}: normative keyword wrapped in backticks")
        for m in path_re.finditer(line):
            ref = m.group(1).rstrip("/")
            if any(ch in ref for ch in ("*", "<", ">", "{", "}", "$")) or "..." in ref:
                continue
            if ref.startswith(("tools/bin/", "pkg/example/")):
                continue
            if not os.path.exists(ref):
                errors.append(f"{doc}:{lineno}: missing path reference '{ref}'")
        targets = [m.group(1) for m in make_bt_re.finditer(line)]
        if in_fence:
            m = make_cmd_re.match(line)
            if m:
                targets.append(m.group(1))
        for target in targets:
            if target.startswith("<"):
                continue
            if make_targets and target not in make_targets:
                errors.append(f"{doc}:{lineno}: unknown Makefile target 'make {target}'")

if errors:
    for e in errors:
        print("ERROR:", e, file=sys.stderr)
    sys.exit(1)
print(f"Agent docs check passed ({len(doc_files)} files).")
PY

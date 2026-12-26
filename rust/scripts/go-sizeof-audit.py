#!/usr/bin/env python3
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
"""Checks the Go struct sizes the Rust port writes down.

    python3 scripts/go-sizeof-audit.py GO_MASTER_TREE

Go charges a plan and its expressions by `unsafe.Sizeof`, and the plan cache
admits a plan by that sum, so the port holds each size as a constant. A field
Go adds changes the size without touching any code the port reads. This asks
the Go compiler for every size (nothing is written to the Go tree: the probe
file is an overlay) and exits 1 when a constant differs.
"""
import json
import pathlib
import re
import subprocess
import sys
import tempfile

PHYSICAL = "pkg/planner/core/operator/physicalop"
PHYSICAL_RS = "tidb-planner-core-operator-physicalop/src"
# (Go package, type, Rust file, constant)
SIZES = [
    ("pkg/expression", "Column", "tidb-expr/src/memory_usage.rs", "GO_EMPTY_COLUMN_SIZE"),
    ("pkg/expression", "Constant", "tidb-expr/src/memory_usage.rs", "GO_EMPTY_CONSTANT_SIZE"),
    ("pkg/expression", "ScalarFunction", "tidb-expr/src/memory_usage.rs", "GO_EMPTY_SCALAR_FUNCTION_SIZE"),
    ("pkg/expression", "baseBuiltinFunc", "tidb-expr/src/memory_usage.rs", "GO_EMPTY_BASE_BUILTIN_FUNC_SIZE"),
    ("pkg/expression", "localColumnPool", "tidb-expr/src/memory_usage.rs", "GO_EMPTY_LOCAL_COLUMN_POOL_SIZE"),
    ("pkg/expression", "Schema", "tidb-expr/src/memory_usage.rs", "GO_EMPTY_SCHEMA_SIZE"),
    ("pkg/meta/model", "ColumnInfo", f"{PHYSICAL_RS}/memory.rs", "GO_EMPTY_COLUMN_INFO_SIZE"),
    ("pkg/meta/model", "PartitionState", "tidb-model/src/partition.rs", "GO_PARTITION_STATE_SIZE"),
    ("pkg/parser/ast", "SelectLockInfo", f"{PHYSICAL_RS}/memory.rs", "GO_SELECT_LOCK_INFO_SIZE"),
    ("pkg/parser/types", "FieldType", "tidb-parser-types/src/field_type/memory.rs", "GO_EMPTY_FIELD_TYPE_SIZE"),
    ("pkg/planner/core/operator/baseimpl", "Plan", "tidb-planner-core-base/src/lib.rs", "PLAN_SIZE"),
    (PHYSICAL, "PhysicalTableScan", f"{PHYSICAL_RS}/memory.rs", "GO_EMPTY_PHYSICAL_TABLE_SCAN_SIZE"),
    (PHYSICAL, "PhysicalIndexScan", f"{PHYSICAL_RS}/memory.rs", "GO_EMPTY_PHYSICAL_INDEX_SCAN_SIZE"),
    (PHYSICAL, "PointGetPlan", f"{PHYSICAL_RS}/memory.rs", "GO_EMPTY_POINT_GET_PLAN_SIZE"),
    (PHYSICAL, "BatchPointGetPlan", f"{PHYSICAL_RS}/memory.rs", "GO_EMPTY_BATCH_POINT_GET_PLAN_SIZE"),
    (PHYSICAL, "PushedDownLimit", f"{PHYSICAL_RS}/memory.rs", "GO_PUSHED_DOWN_LIMIT_SIZE"),
    (PHYSICAL, "PhysPlanPartInfo", f"{PHYSICAL_RS}/part_info.rs", "GO_EMPTY_PARTITION_INFO_SIZE"),
    (PHYSICAL, "BasePhysicalJoin", f"{PHYSICAL_RS}/lib.rs", "GO_EMPTY_BASE_PHYSICAL_JOIN_SIZE"),
    (PHYSICAL, "ColWithCmpFuncManager", f"{PHYSICAL_RS}/lib.rs", "GO_EMPTY_COL_WITH_CMP_FUNC_MANAGER_SIZE"),
    ("pkg/planner/core/operator/logicalop", "CTEClass", "tidb-planner-core-operator-logicalop/src/cte.rs", "EMPTY_CTE_CLASS_SIZE"),
    ("pkg/planner/property", "PhysicalProperty", "tidb-planner-property/src/lib.rs", "EMPTY_PHYSICAL_PROPERTY_SIZE"),
    ("pkg/planner/property", "PartialOrderInfo", "tidb-planner-property/src/lib.rs", "EMPTY_PARTIAL_ORDER_INFO_SIZE"),
    ("pkg/util/ranger", "Range", "tidb-ranger/src/types.rs", "EMPTY_RANGE_SIZE"),
]


def go_sizes(tree, package, types):
    """The sizes the compiler reports for `types`, by a declaration it must refuse."""
    sources = [f for f in (tree / package).glob("*.go") if not f.name.endswith("_test.go")]
    name = re.search(r"^package (\w+)", sources[0].read_text(), re.M)[1]
    lines = [f"package {name}", 'import "unsafe"']
    lines += [f"var _ [unsafe.Sizeof({t}{{}})]struct{{}} = [0]struct{{}}{{}}" for t in types]
    with tempfile.TemporaryDirectory() as scratch:
        probe, overlay = pathlib.Path(scratch, "probe.go"), pathlib.Path(scratch, "overlay.json")
        probe.write_text("\n".join(lines) + "\n")
        overlay.write_text(json.dumps({"Replace": {str(tree / package / "zz_sizeof_probe.go"): str(probe)}}))
        # The parser is a module of its own.
        root = tree / "pkg/parser" if package.startswith("pkg/parser") else tree
        target = "./" + str((tree / package).relative_to(root))
        done = subprocess.run(["go", "build", "-gcflags=-e", "-overlay", str(overlay), target],
                              cwd=root, capture_output=True, text=True)
    found = {int(line): int(size) for line, size in
             re.findall(r":(\d+):\d+: cannot use .* as \[(\d+)\]struct\{\} value", done.stderr)}
    if sorted(found) != list(range(3, 3 + len(types))):
        sys.exit(f"go-sizeof-audit: {package}: the compiler did not report every size:\n{done.stderr[-1500:]}")
    return [found[line] for line in sorted(found)]


def main():
    tree = pathlib.Path(sys.argv[1]).resolve()
    crates = pathlib.Path(__file__).resolve().parent.parent / "crates"
    wrong = 0
    for package in dict.fromkeys(row[0] for row in SIZES):
        rows = [row for row in SIZES if row[0] == package]
        for (_, go_type, path, constant), size in zip(rows, go_sizes(tree, package, [row[1] for row in rows])):
            held = re.search(rf"\bconst {constant}: \w+ = (\d+);", (crates / path).read_text())
            if held is None or int(held[1]) != size:
                wrong += 1
                print(f"{path}: {constant} is {held and held[1]}, Go's {package}.{go_type} is {size}")
    print(f"go-sizeof-audit: {len(SIZES)} sizes, {wrong} differ from Go")
    sys.exit(wrong > 0)


if __name__ == "__main__":
    main()

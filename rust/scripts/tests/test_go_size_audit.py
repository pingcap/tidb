"""go-size-audit.py finds a package that is ported twice or half, and gives a
file to the Go package it ports."""
import importlib.util
import os
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
specification = importlib.util.spec_from_file_location("go_size_audit", os.path.join(HERE, "..", "go-size-audit.py"))
audit = importlib.util.module_from_spec(specification)
specification.loader.exec_module(audit)

GO = "package p\n" + "".join(f"func Do{n}Thing() int {{\n\ta := {n}\n\treturn a\n}}\n" for n in ("One", "Two", "Six"))
RUST = "".join(f"pub fn do_{n}_thing() -> i64 {{\n    let a = 1;\n    a\n}}\n" for n in ("one", "two", "six"))


class GoSizeAudit(unittest.TestCase):
    def found(self, go, rust):
        with tempfile.TemporaryDirectory() as folder:
            for root, files in (("go", go), ("crates", rust)):
                for name, text in files.items():
                    path = os.path.join(folder, root, name)
                    os.makedirs(os.path.dirname(path), exist_ok=True)
                    with open(path, "w", encoding="utf-8") as handle:
                        handle.write(text)
            packages, functions = audit.go_packages(os.path.join(folder, "go"))
            sources = audit.shape.product_sources(os.path.join(folder, "crates"))
            rust = audit.rust_packages(packages, functions, sources)
            return rust, {key: value[0] for key, value in audit.drift(packages, rust).items()}

    def test_a_package_ported_twice_is_big_and_one_half_ported_is_small(self):
        body = "let a = 1;\n" * 1000
        go = {"pkg/one/a.go": "package one\n" + "var a = 1\n" * 1000, "pkg/two/a.go": "package two\n" + "var a = 1\n" * 1000}
        rust = {"tidb-one/src/lib.rs": body, "tidb-one/src/copy.rs": body, "tidb-two/src/lib.rs": "let a = 1;\n" * 100}
        _, drift = self.found(go, rust)
        self.assertEqual(set(drift), {("big", "pkg/one"), ("small", "pkg/two")})

    def test_a_file_goes_to_the_package_its_docs_or_its_functions_name(self):
        go = {"pkg/one/a.go": "package one\n", "pkg/two/a.go": GO, "pkg/six/a.go": "package six\n"}
        rust = {
            "tidb-one/src/lib.rs": "pub mod a;\n",
            "tidb-one/src/a.rs": "//! Go `pkg/six/a.go`: with `pkg/two/a.go`.\n" + RUST,
            "tidb-one/src/a/child.rs": "const A: i64 = 1;\n",
            "tidb-one/src/b.rs": RUST,
            "tidb-gone/src/lib.rs": "const A: i64 = 1;\n",
        }
        packages, _ = self.found(go, rust)
        owners = {path: package for package, files in packages.items() for path in files}
        self.assertEqual(owners, {
            "tidb-one/src/lib.rs": "pkg/one",
            "tidb-one/src/a.rs": "pkg/six",
            "tidb-one/src/a/child.rs": "pkg/six",
            "tidb-one/src/b.rs": "pkg/two",
            "tidb-gone/src/lib.rs": "(tidb-gone)",
        })

    def test_comments_text_and_tests_do_not_count(self):
        go = {"pkg/one/a.go": "package one\n"}
        rust = {"tidb-one/src/lib.rs": "// a b c\nconst A: &str = \"d e f\";\n#[cfg(test)]\nmod tests {\n    fn b() {}\n}\n"}
        packages, _ = self.found(go, rust)
        self.assertEqual(audit.total(packages["pkg/one"]), (3, 1))


if __name__ == "__main__":
    unittest.main()

"""A planted unused dependency for unused-deps.py, and used ones it must leave alone."""
import importlib.util
import os
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
SPEC = importlib.util.spec_from_file_location("unused_deps", os.path.join(HERE, "..", "unused-deps.py"))
audit = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(audit)


class UnusedDeps(unittest.TestCase):
    def test_a_dependency_no_source_names(self):
        files = {
            "one/Cargo.toml": '[package]\nname = "one"\n\n[dependencies]\nused-one = "1"\nspare = "1"\npipe = { path = "../pipe" }\n'
                              'optional = { version = "1", optional = true }\n\n[dev-dependencies]\nother = "1"\n\n[features]\nmore = ["dep:optional"]\n',
            "one/src/lib.rs": "use used_one::Thing;\nuse operator::Pipe;\n",
            # Its library has a name of its own.
            "pipe/Cargo.toml": '[package]\nname = "pipe"\n\n[lib]\nname = "operator"\n\n[dependencies]\n',
        }
        with tempfile.TemporaryDirectory() as crates:
            for name, text in files.items():
                path = os.path.join(crates, name)
                os.makedirs(os.path.dirname(path), exist_ok=True)
                with open(path, "w", encoding="utf-8") as handle:
                    handle.write(text)
            self.assertEqual(list(audit.unused(crates)), [("one", "spare")])


if __name__ == "__main__":
    unittest.main()

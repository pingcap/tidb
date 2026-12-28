"""What `tia.py` reads as a file's imports."""

import importlib.util
import pathlib
import unittest

PATH = pathlib.Path(__file__).resolve().parents[1] / "tia.py"
SPEC = importlib.util.spec_from_file_location("tia", PATH)
tia = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(tia)

SELECTOR = next(v for v in vars(tia).values() if isinstance(v, type) and hasattr(v, "imports"))


class Imports(unittest.TestCase):
    def read(self, text):
        return SELECTOR.imports(text.split("\n"))

    def test_a_list_is_spelled_out(self):
        self.assertEqual(
            self.read("pub use a::{b, c::{self, d}};\nuse e::f as g;"),
            {("a::b", True), ("a::c", True), ("a::c::d", True), ("e::f as g", False)},
        )

    def test_a_comment_in_a_list_may_hold_a_semicolon(self):
        self.assertEqual(self.read("use a::{\n    // one; two }\n    b,\n};"), {("a::b", False)})

    def test_a_message_is_no_import(self):
        self.assertEqual(
            self.read('format!(\n    "low,\\\n     use min(1, {rows}) as the rate={rate}"\n);'), set()
        )


if __name__ == "__main__":
    unittest.main()

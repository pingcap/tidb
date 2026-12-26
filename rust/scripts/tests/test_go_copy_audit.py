"""One planted copy for each detector of go-copy-audit.py, and look-alikes it must leave alone."""
import importlib.util
import os
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
SPEC = importlib.util.spec_from_file_location("go_copy_audit", os.path.join(HERE, "..", "go-copy-audit.py"))
audit = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(audit)

COMPARE = """fn {name}(left: &[u8], right: &[u8]) -> Ordering {{
    let (left, right) = ({trim}(left), {trim}(right));
    let (mut at, mut to) = (0, 0);
    while at < left.len() && to < right.len() {{
        let one = match {decode}(&left[at..]) {{ Ok(one) => one, Err(()) => return {order}::Equal }};
        let two = match {decode}(&right[to..]) {{ Ok(two) => two, Err(()) => return {order}::Equal }};
        at += 1;
        to += 1;
        let ordering = {weigh}(one).cmp(&{weigh}(two));
        if !ordering.is_eq() {{
            return ordering;
        }}
    }}
    left.len().cmp(&right.len())
}}
"""
ADD = """fn add_rule(&mut self, rule: &Rule) -> Result<(), Error> {
    rule.valid()?;
    let rule = if self.sensitive { rule.clone() } else { rule.to_lower() };
    self.selector.insert(&rule.schema, &rule.table, rule.clone(), Mode::Insert)
        .map_err(|error| Error::annotate(error, rule.schema.clone()))
}
"""
# The same function with a statement added inside and another after it.
EDITED = ADD.replace("add_rule", "put_rule").replace(
    "    self.selector", "    let extra = observe(self.counter, 7);\n    self.selector").replace(
    "rule.schema.clone()))\n", "rule.schema.clone()))?;\n    finish(extra)\n")
HELPER = """fn {name}(value: &Option<String>) -> bool {{
    value.as_ref().map_or(true, |text| text.trim().is_empty())
}}
"""
RECORD = """pub struct {name} {{
    pub severity: {text},
    pub host_name: {text},
    pub process: {number},
    pub started: {number},
    pub payload: Vec<u8>,
}}
"""
TABLE = """{visible}const {name}: &[(&str, u32)] = &[
{rows}];
"""
ROWS = "".join(f'    ("{word}", {i}),\n' for i, word in enumerate("alter create drop index insert select show update".split()))


class GoCopyAudit(unittest.TestCase):
    def found(self, rust, go=None):
        with tempfile.TemporaryDirectory() as root:
            for base, sources in (("crates", rust), ("go/pkg", go or {})):
                for path, text in sources.items():
                    path = os.path.join(root, base, path)
                    os.makedirs(os.path.dirname(path), exist_ok=True)
                    with open(path, "w", encoding="utf-8") as handle:
                        handle.write(text)
            before, audit.CRATES = audit.CRATES, os.path.join(root, "crates")
            try:
                return set(audit.copies(os.path.join(root, "go")))
            finally:
                audit.CRATES = before

    def test_code_shared_by_two_crates(self):
        self.assertIn(("code", "a::add_rule b::other"), self.found(
            {"a/src/lib.rs": ADD, "b/src/lib.rs": ADD.replace("add_rule", "other").replace("rule", "entry")
             .replace("entry.valid", "rule.valid")}))

    def test_a_table_written_twice(self):
        self.assertIn(("code", "a::KEYWORDS b::WORDS"), self.found({
            "a/src/lib.rs": TABLE.format(visible="pub ", name="KEYWORDS", rows=ROWS),
            "b/src/lib.rs": TABLE.format(visible="", name="WORDS", rows=ROWS)}))

    def test_a_copy_with_its_helpers_and_types_renamed(self):
        one = COMPARE.format(name="compare", trim="trim", decode="decode", weigh="weight", order="Ordering")
        two = COMPARE.format(name="order", trim="cut_spaces", decode="next_rune", weigh="rank", order="Relation")
        self.assertIn(("same", "a::compare b::order"), self.found({"a/src/lib.rs": one, "b/src/lib.rs": two}))

    def test_a_copy_of_the_same_name_in_one_crate(self):
        one = COMPARE.format(name="compare", trim="trim", decode="decode", weigh="weight", order="Ordering")
        two = COMPARE.format(name="compare", trim="cut_spaces", decode="next_rune", weigh="rank", order="Relation")
        self.assertIn(("same", "a::compare@one.rs a::compare@two.rs"), self.found({"a/src/one.rs": one, "a/src/two.rs": two}))

    def test_an_edited_copy_in_one_crate(self):
        self.assertIn(("near", "a::add_rule a::put_rule"), self.found({"a/src/lib.rs": ADD + EDITED}))

    def test_a_tiny_helper_in_two_crates(self):
        self.assertIn(("tiny", "a::is_blank b::no_text"), self.found({
            "a/src/lib.rs": HELPER.format(name="is_blank"),
            "b/src/lib.rs": HELPER.format(name="no_text").replace("|text| text.", "|it| it.")}))

    def test_a_record_declared_twice(self):
        rust = {"a/src/lib.rs": RECORD.format(name="Pause", text="String", number="u64"),
                "b/src/lib.rs": RECORD.format(name="PauseInfo", text="Arc<str>", number="i64")}
        self.assertIn(("type", "a::Pause b::PauseInfo"), self.found(rust))
        # Go declares both of them in two packages.
        go = {f"{package}/x.go": f"package {package}\n\ntype Pause struct {{\n}}\n\ntype PauseInfo struct {{\n}}\n"
              for package in ("one", "two")}
        self.assertNotIn(("type", "a::Pause b::PauseInfo"), self.found(rust, go))

    def test_a_message_and_a_name_written_twice(self):
        rust = {f"{crate}/src/lib.rs": f'fn read_row_count(it: &Row) -> Result<u64, E> {{\n    it.count().ok_or_else(|| '
                f'E::{crate.upper()}("the row has no count of its own", it.id()))\n}}\n' for crate in "ab"}
        found = self.found(rust)
        self.assertIn(("name", "read_row_count"), found)
        self.assertIn(("text", "the row has no count of its own"), found)

    def test_a_standard_library_function_written_again(self):
        source = 'fn read(s: &str) -> Result<i64, String> {{\n    s.parse().map_err(|_| format!("strconv.Atoi: parsing {{s:?}}: bad"))\n}}\n'.format()
        self.assertEqual(self.found({"a/src/lib.rs": source}), {("std", "strconv errors a")})
        self.assertEqual(self.found({"tidb-go-strconv/src/lib.rs": source}), set())
        self.assertEqual(self.found({"a/src/lib.rs": "/// `strconv.Atoi: parsing` is Go's text.\nfn f() {}\n"}), set())

    def test_a_port_only_tests_call(self):
        go = {"x/x.go": "package x\n\nfunc PickName(a int) int {\n\treturn a\n}\n"}
        called = {**go, "y/y.go": "package y\n\nfunc run() {\n\tx.PickName(1)\n}\n"}
        port = "/// Go `PickName`: the first name.\npub fn {name}(a: u8) -> u8 {{\n    let b = a;\n    b\n}}\n"
        test = "#[cfg(test)]\nmod tests {\n    fn t() { super::pick_name(1); }\n}\n"
        rust = {"a/src/lib.rs": "pub use one::pick_name;\n" + port.format(name="pick_name") + test}
        self.assertEqual(self.found(rust, called), {("idle", "a::pick_name")})
        # A test in the module does not hide the product code after it.
        after = test.replace("    fn t", "    #[test]\n    fn t") + "fn run() { pick_name(1); }\n"
        self.assertEqual(self.found({"a/src/lib.rs": port.format(name="pick_name") + after}, called), set())
        loose = "#[test]\nfn t() { pick_name(1); }\n"
        self.assertEqual(self.found({"a/src/lib.rs": port.format(name="pick_name") + loose}, called), {("idle", "a::pick_name")})
        # Under another name, a comment that opens with Go's name tells it.
        self.assertEqual(self.found({"a/src/lib.rs": port.format(name="choose")}, called), {("idle", "a::choose")})
        # Go only tests it too.
        self.assertEqual(self.found(rust, go), set())
        # A caller in product code, or a trait whose caller is elsewhere.
        rust["b/src/lib.rs"] = "fn run() { a::pick_name(1); }\n"
        self.assertEqual(self.found(rust, called), set())
        rust = {"a/src/lib.rs": "impl Pick for It {\n" + port.format(name="pick_name") + "}\n"}
        self.assertEqual(self.found(rust, called), set())
        # One call of code the product uses is no second implementation.
        rust = {"a/src/lib.rs": port.format(name="pick_name_in") + "fn run() { pick_name_in(1); pick_name_in(2); }\n"
                + "/// Go `pickName`.\nfn pick_name(\n    a: i64,\n    b: i64,\n    c: i64,\n) -> i64 {\n    pick_name_in(\n        a,\n    )\n}\n"}
        self.assertEqual(self.found(rust, called), set())
        rust["a/src/lib.rs"] = rust["a/src/lib.rs"].replace("    pick_name_in(\n", "    let a = a + b;\n    pick_name_in(\n")
        self.assertEqual(self.found(rust, called), {("idle", "a::pick_name")})

    def test_different_code_is_no_copy(self):
        self.assertEqual(self.found({"a/src/lib.rs": ADD, "b/src/lib.rs": COMPARE.format(
            name="compare", trim="trim", decode="decode", weigh="weight", order="Ordering"),
            "c/src/lib.rs": HELPER.format(name="is_blank")}), set())

    def test_tests_do_not_count(self):
        self.assertEqual(self.found({"a/src/lib.rs": ADD, "b/src/lib.rs": f"#[cfg(test)]\nmod tests {{\n{ADD}}}\n"}), set())


if __name__ == "__main__":
    unittest.main()

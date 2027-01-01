"""One planted copy for each detector of go-copy-audit.py, and look-alikes it must leave alone."""
import importlib.util
import os
import re
import tempfile
import unittest
from unittest import mock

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
# One job in two hands: the loops, the variables and the order differ.
BACKOFF = """/// {doc}
pub fn {name}(&self, region: &Region) -> Result<Lease, StoreError> {{
    let state = self.lease_table.lookup_region(region.id())?;
    if state.expires_at() < self.oracle.physical_now() {{
        self.metrics.stale_lease_total.inc();
        return Err(StoreError::StaleLease(region.id()));
    }}
    Ok(state.renew_until(LEASE_SPAN_MILLIS))
}}
"""
BACKOFF_AGAIN = """/// {doc}
fn {name}(table: &LeaseTable, oracle: &Oracle, metrics: &Metrics, id: u64) -> Option<Lease> {{
    let Ok(held) = table.lookup_region(id) else {{ return None }};
    let now = oracle.physical_now();
    match held.expires_at() >= now {{
        true => Some(held.renew_until(LEASE_SPAN_MILLIS)),
        false => {{ metrics.stale_lease_total.inc(); None }}
    }}
}}
"""
GO_LEASES = """package x

func RenewLease(id int) int {
\treturn id
}

func DropLease(id int) int {
\treturn id
}
"""
# Half the words of LEFT, in functions that share nothing else.
LEFT = """fn {name}(it: &It) -> u64 {{
    let one = it.alpha_count() + it.beta_count();
    let two = one * it.gamma_count();
    it.report_delta(two);
    it.open_zeta();
    two
}}
"""
RIGHT = """fn {name}(it: &It) -> u64 {{
    if it.gamma_count() > 9 {{
        return it.beta_count();
    }}
    it.close_epsilon();
    it.send_eta();
    it.wait_theta();
    it.alpha_count()
}}
"""
# Other functions, so that a word of the planted ones is a rare one.
CROWD = {"crowd/src/lib.rs": "".join(
    f"fn job{i}(it: &It) {{\n    it.make{i}();\n    it.take{i}();\n}}\n" for i in range(300))}
# Part of a function, long enough to have a name of its own.
PIECE = """    let mut job = Job::queued({schema}, it.table);
    job.priority = it.priority.unwrap_or(LOWEST);
    job.owner = it.session.user_name().to_owned();
    job.deadline = it.clock.after(it.timeout);
    job.labels.extend(it.labels.iter().cloned());
"""
STAGES = "Queued Planned Running Paused Draining Finished".split()
ROWS = "".join(f'    ("{word}", {i}),\n' for i, word in enumerate("alter create drop index insert select show update".split()))


class GoCopyAudit(unittest.TestCase):
    def found(self, rust, go=None, client=None, client_go=None):
        """The copies; a planted function has no caller."""
        return {(kind, key) for kind, key in self.copies(rust, go, client, client_go) if kind != "dead"}

    def copies(self, rust, go=None, client=None, client_go=None):
        """`client_go` is client-go at the version go.mod names."""
        module = {"go.mod": "module x\n\nrequire (\n\tgithub.com/tikv/client-go/v2 v2.1.0\n)\n"} if client_go else {}
        with tempfile.TemporaryDirectory() as root:
            for base, sources in (("crates", rust), ("go/pkg", go or {}), ("tikv-client-rs", client or {}), ("go", module),
                                  ("mod/github.com/tikv/client-go/v2@v2.1.0", client_go or {})):
                for path, text in sources.items():
                    path = os.path.join(root, base, path)
                    os.makedirs(os.path.dirname(path), exist_ok=True)
                    with open(path, "w", encoding="utf-8") as handle:
                        handle.write(text)
            before = audit.CRATES, audit.CLIENT
            audit.CRATES, audit.CLIENT = os.path.join(root, "crates"), os.path.join(root, "tikv-client-rs")
            try:
                with mock.patch.dict(os.environ, GOMODCACHE=os.path.join(root, "mod")):
                    return audit.copies(os.path.join(root, "go"))
            finally:
                audit.CRATES, audit.CLIENT = before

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

    def test_a_copy_go_has_too(self):
        rust = {"a/src/lib.rs": "/// Go `addRule`.\n" + ADD + "/// Go `putRule`.\n" + EDITED}
        body = "func %s(rule *Rule) error {\n\tif err := rule.Valid(); err != nil {\n\t\treturn err\n\t}\n\treturn insert(rule)\n}\n"
        go = {"pkg/a/a.go": "package a\n" + body % "addRule" + body % "putRule"}
        self.assertEqual({kind for kind, _ in self.found(rust, go)} - {"idle"}, set())
        # Go's two do different work.
        go["pkg/a/a.go"] = "package a\n" + body % "addRule" + "func putRule(a int) int {\n\treturn a*2 + weigh(a)\n}\n"
        self.assertEqual({kind for kind, _ in self.found(rust, go)} - {"idle"}, {"near"})

    def test_an_edited_copy_in_one_crate(self):
        self.assertIn(("near", "a::add_rule a::put_rule"), self.found({"a/src/lib.rs": ADD + EDITED}))

    def test_the_client_compared_with_itself(self):
        client = {"src/lib.rs": "/// client-go `addRule`.\n" + ADD + "/// client-go `putRule`.\n" + EDITED}
        copy = "near", "tikv-client-rs::add_rule tikv-client-rs::put_rule"
        self.assertIn(copy, self.found({}, client=client))
        # client-go has both.
        body = "func %s(rule *Rule) error {\n\tif err := rule.Valid(); err != nil {\n\t\treturn err\n\t}\n\treturn insert(rule)\n}\n"
        theirs = {"rules/rules.go": "package rules\n" + body % "addRule" + body % "putRule"}
        self.assertNotIn(copy, self.found({}, client=client, client_go=theirs))
        # TiDB's functions of these names are not the client's.
        self.assertIn(copy, self.found({}, go=theirs, client=client))

    def test_a_tiny_helper_in_two_crates(self):
        self.assertIn(("tiny", "a::is_blank b::no_text"), self.found({
            "a/src/lib.rs": HELPER.format(name="is_blank"),
            "b/src/lib.rs": HELPER.format(name="no_text").replace("|text| text.", "|it| it.")}))

    def words(self, one, two, go=None, client=False):
        """The `words` findings of two functions in two crates among a crowd."""
        rust = {**CROWD, "a/src/lib.rs": one}
        twin = {"src/lib.rs" if client else "b/src/lib.rs": two}
        found = self.copies(rust if client else {**rust, **twin}, {"x/x.go": GO_LEASES if go is None else go}, twin if client else None)
        return {key: where for (kind, key), (_, where) in found.items() if kind == "words"}

    def test_a_copy_in_other_code(self):
        one = BACKOFF.format(doc="Renews.", name="renew")
        two = BACKOFF_AGAIN.format(doc="Keeps it alive.", name="keep_alive")
        self.assertIn("a::renew b::keep_alive", self.words(one, two))
        # The vendored client is compared too.
        self.assertIn("a::renew tikv-client-rs::keep_alive", self.words(one, two, client=True))
        # Ports of two Go functions, however alike.
        self.assertEqual(self.words(one.replace("Renews.", "Go `RenewLease`."), two.replace("Keeps it alive.", "Go `DropLease`.")), {})
        # A function and the one it calls.
        self.assertEqual(self.words(one.replace("let state", "keep_alive();\n    let state"), two), {})
        # Two parts of one file.
        self.assertEqual(self.words(one + two, ""), {})

    def test_half_the_words_and_one_name(self):
        named = LEFT.format(name="count_live"), RIGHT.format(name="count_live")
        self.assertEqual(set(self.words(*named)), {"a::count_live b::count_live"})
        # The same two bodies under two names agree on too little.
        self.assertEqual(self.words(LEFT.format(name="count_live"), RIGHT.format(name="weigh")), {})
        # Go has two functions of this name.
        go = "package x\n\nfunc CountLive() {\n}\n\nfunc (t *T) CountLive() {\n}\n"
        self.assertEqual(self.words(*named, go=go), {})

    def test_half_the_words_and_one_go_function(self):
        ports = [f"/// Go `RenewLease`.\n{body}" for body in (LEFT.format(name="count_live"), RIGHT.format(name="weigh"))]
        self.assertEqual(set(self.words(*ports)), {"a::count_live b::weigh"})

    def test_the_variants_of_one_enum_are_no_copy(self):
        kinds = [f"Datum::Kind{i}" for i in range(20)]
        one = "fn width(it: &It) -> u64 {\n    match it {\n" + "".join(f"        {kind} => {i},\n" for i, kind in enumerate(kinds)) + "    }\n}\n"
        two = "fn rank(it: &It) -> usize {\n    let all = [\n" + "".join(f"        {kind},\n" for kind in kinds) + "    ];\n    all.position(it)\n}\n"
        self.assertEqual(self.words(one, two), {})

    def test_the_words_of_the_enums_own_name_do_not_count(self):
        kinds = "Inner Outer Semi Anti".split()
        enum = lambda name, kinds: f"enum {name} {{\n" + "".join(f"    {kind},\n" for kind in kinds) + "}\n"
        one, two = enum("LogicalJoinType", kinds), enum("JoinType", [f"{kind}Join" for kind in kinds])
        self.assertIn(("enum", "JoinType LogicalJoinType"), self.found({"a/src/lib.rs": one, "b/src/lib.rs": two}))
        # Other words do.
        two = enum("Phase", [f"{kind}Join" for kind in kinds])
        self.assertNotIn("enum", {kind for kind, _ in self.found({"a/src/lib.rs": one, "b/src/lib.rs": two})})

    def test_an_enum_every_caller_answers_by_hand(self):
        cases = "Queued Planned Running Paused Draining Finished Failed Lost".split()
        enum = "enum Outcome {\n" + "".join(f"    {case},\n" for case in cases) + "}\n"
        answer = lambda name, step: f"fn {name}(it: &Outcome, job: &mut Job) {{\n    match it {{\n" + "".join(
            f"        Outcome::{case} => job.{step}{i}(),\n" for i, case in enumerate(cases)) + "    }\n}\n"
        callers = [answer(name, step) for name, step in (("add_index", "index"), ("modify", "column"), ("reorganize", "part"))]
        self.assertIn(("match", "a::Outcome"), self.found({"a/src/lib.rs": enum + "".join(callers)}))
        self.assertNotIn(("match", "a::Outcome"), self.found({"a/src/lib.rs": enum + "".join(callers[:2])}))
        # The enum's own methods answer for it.
        own = enum + "impl Outcome {\n" + "".join(callers) + "}\n"
        self.assertNotIn(("match", "a::Outcome"), self.found({"a/src/lib.rs": own}))

    def test_a_struct_filled_from_one_other_value(self):
        names = "ansi_quotes strict_mode ignore_space high_not_precedence pipes_as_concat".split()
        flags = "struct Flags {\n" + "".join(f"    {name}: bool,\n" for name in names) + "}\n"
        fill = lambda value: "fn flags_of(mode: Mode, given: &Given) -> Flags {\n    Flags {\n" + "".join(
            f"        {name}: {value.format(name)},\n" for name in names) + "    }\n}\n"
        self.assertIn(("fill", "a::Flags@flags_of"), self.found({"a/src/lib.rs": flags + fill("mode.has_{}_mode()")}))
        # Read from elsewhere, and a clone of the type itself.
        self.assertNotIn("fill", {kind for kind, _ in self.found({"a/src/lib.rs": flags + fill("given.option(mode, 3)")})})
        clone = "impl Flags {\n    fn copy(&self) -> Self {\n        Self {\n" + "".join(
            f"            {name}: self.{name},\n" for name in names) + "        }\n    }\n}\n"
        self.assertNotIn("fill", {kind for kind, _ in self.found({"a/src/lib.rs": flags + clone})})

    def test_one_go_function_ported_whole_in_two_places(self):
        go = {"x/x.go": "package x\n\nfunc Escape(name string, mode Mode) string {\n\treturn name\n}\n"}
        bytes_form = """/// {doc}
pub fn escape(name: &[u8], mode: Mode) -> Vec<u8> {{
    let quote = mode.quote();
    let mut out = vec![quote];
    out.extend(name.iter().flat_map(|byte| std::iter::repeat_n(*byte, 1 + usize::from(*byte == quote))));
    out
}}
"""
        text_form = """/// {doc}
pub fn quoted_name(name: &str, ansi: bool) -> String {{
    let mark = if ansi {{ '"' }} else {{ '`' }};
    let twice: String = [mark, mark].iter().collect();
    format!("{{mark}}{{}}{{mark}}", name.replace(mark, &twice))
}}
"""
        found = lambda one, two: {kind for kind, _ in self.found(
            {"a/src/lib.rs": bytes_form.format(doc=one), "b/src/lib.rs": text_form.format(doc=two)}, go)}
        self.assertIn("port", found("Go `x.Escape`.", "Go `Escape`: the name in quotes."))
        # A part of it.
        self.assertNotIn("port", found("Go `x.Escape`.", "Go `Escape`'s quote."))

    def test_a_list_kept_twice(self):
        table = TABLE.format(visible="", name="WORDS", rows=ROWS)
        arms = "fn code_of(word: &str) -> u32 {\n    match word {\n" + "".join(
            f'        "{word}" => {i},\n' for i, word in enumerate(reversed(re.findall(r'"(\w+)"', ROWS)))) + "        _ => 0,\n    }\n}\n"
        self.assertIn(("list", "a::WORDS b::code_of"), self.found({"a/src/lib.rs": table, "b/src/lib.rs": arms}))
        # Half of the texts, and two functions about the same texts.
        half = arms.replace('"alter"', '"lock"').replace('"create"', '"load"').replace('"drop"', '"flush"')
        self.assertNotIn("list", {kind for kind, _ in self.found({"a/src/lib.rs": table, "b/src/lib.rs": half})})
        other = "fn is_word(word: &str) -> bool {\n    matches!(word, " + " | ".join(re.findall(r'"\w+"', ROWS)) + ")\n}\n"
        self.assertNotIn("list", {kind for kind, _ in self.found({"a/src/lib.rs": arms, "b/src/lib.rs": other})})

    def test_a_new_copy_names_both_places_and_the_go_function(self):
        where = self.words(BACKOFF.format(doc="Go `RenewLease`.", name="renew"),
                           BACKOFF_AGAIN.format(doc="Keeps it alive.", name="keep_alive"))["a::renew b::keep_alive"]
        self.assertEqual(audit.describe("words", "a::renew b::keep_alive", 9, where, "none").split("\n"), [
            "words: a::renew b::keep_alive: 9, baseline none", "    a/src/lib.rs:2", "    b/src/lib.rs:2",
            "    Go: RenewLease (pkg/x/x.go)"])

    def types(self, one, two, go=None):
        crowd = "".join(f"struct Crowd{i} {{\n    a{i}: u8,\n    b{i}: u8,\n    c{i}: u8,\n}}\n" for i in range(300))
        found = self.found({"a/src/lib.rs": one, "b/src/lib.rs": two, "crowd/src/lib.rs": crowd}, go)
        return {key for kind, key in found if kind == "type"}

    def test_a_type_declared_twice_in_other_words(self):
        enum = lambda name, stages: f"enum {name} {{\n" + "".join(f"    {stage},\n" for stage in stages) + "}\n"
        self.assertEqual(self.types(enum("Stage", STAGES), enum("Phase", STAGES[::-1])), {"a::Stage b::Phase"})
        trait = "trait {} {{\n" + "".join(f"    fn {name}(&self) -> u8;\n" for name in "open read close seek flush".split()) + "}}\n"
        self.assertEqual(self.types(trait.format("Store"), trait.format("Pages")), {"a::Store b::Pages"})
        # One name: half the members do.
        near = STAGES[:4] + ["Lost", "Unknown"]
        self.assertEqual(self.types(enum("Stage", STAGES), enum("Stage", near)), {"a::Stage b::Stage"})
        self.assertEqual(self.types(enum("Stage", STAGES), enum("Phase", near)), set())
        # Go declares both.
        go = {"x/x.go": "package x\n\ntype Stage int\n\ntype Phase int\n"}
        self.assertEqual(self.types(enum("Stage", STAGES), enum("Phase", STAGES), go), set())

    def test_two_types_of_one_file(self):
        # The second has a field more.
        more = RECORD.format(name="PauseInfo", text="Arc<str>", number="i64").replace("    pub payload", "    pub attempts: u8,\n    pub payload")
        source = RECORD.format(name="Pause", text="String", number="u64") + more
        self.assertEqual(self.types(source, ""), {"a::Pause a::PauseInfo"})
        go = {"x/x.go": "package x\n\ntype Pause struct {\n}\n\ntype PauseInfo struct {\n}\n"}
        self.assertEqual(self.types(source, "", go), set())

    def test_a_record_declared_twice(self):
        rust = {"a/src/lib.rs": RECORD.format(name="Pause", text="String", number="u64"),
                "b/src/lib.rs": RECORD.format(name="PauseInfo", text="Arc<str>", number="i64")}
        self.assertIn(("type", "a::Pause b::PauseInfo"), self.found(rust))
        # Go declares both of them in two packages.
        go = {f"{package}/x.go": f"package {package}\n\ntype Pause struct {{\n}}\n\ntype PauseInfo struct {{\n}}\n"
              for package in ("one", "two")}
        self.assertNotIn(("type", "a::Pause b::PauseInfo"), self.found(rust, go))

    def test_a_struct_of_the_model_written_again(self):
        struct = lambda name, fields: f"pub struct {name} {{\n" + "".join(f"    pub {field}: u8,\n" for field in fields.split()) + "}\n"
        model = {"tidb-model/src/lib.rs": struct("ColumnInfo", "id name offset field_type comment state")}
        found = lambda name, fields, go=None: {key for kind, key in self.found({**model, "a/src/lib.rs": struct(name, fields)}, go)
                                               if kind == "mirror"}
        key = "a::DecodeColumn tidb-model::ColumnInfo"
        self.assertEqual(found("DecodeColumn", "id name field_type is_pk_handle"), {key})
        # Most of it is its own.
        self.assertEqual(found("DecodeColumn", "id name field_type seen kept width"), set())
        # Go declares it; but the model's own name is no excuse.
        go = {"x/x.go": "package x\n\ntype DecodeColumn struct {\n}\n\ntype ColumnInfo struct {\n}\n"}
        self.assertEqual(found("DecodeColumn", "id name field_type is_pk_handle", go), set())
        self.assertEqual(found("ColumnInfo", "id name field_type is_pk_handle", go), {"a::ColumnInfo tidb-model::ColumnInfo"})

    def test_a_message_and_a_name_written_twice(self):
        rust = {f"{crate}/src/lib.rs": f'fn read_row_count(it: &Row) -> Result<u64, E> {{\n    it.count().ok_or_else(|| '
                f'E::{crate.upper()}("the row has no count of its own", it.id()))\n}}\n' for crate in "ab"}
        found = self.found(rust)
        self.assertIn(("name", "read_row_count"), found)
        self.assertIn(("text", "the row has no count of its own"), found)

    def test_a_message_of_one_go_function_written_by_two(self):
        refusal = '    if it.busy() {{\n        return Err(refuse("the queue takes no more jobs", it));\n    }}\n    Ok({})\n'
        rust = {"a/src/lib.rs": "".join(f"fn {name}(it: &It) -> Out {{\n{refusal.format(name)}}}\n" for name in ("push", "steal"))}
        go = lambda times: {"x/x.go": "package x\n" + "".join(
            f'\nfunc F{which}() error {{\n\treturn errors.New("the queue takes no more jobs")\n}}\n' for which in range(times))}
        row = "again", "the queue takes no more jobs"
        self.assertIn(row, self.found(rust))
        self.assertIn(row, self.found(rust, go(1)))
        self.assertNotIn(row, self.found(rust, go(2)))
        # One text in two crates is `text`; a failpoint's path is no message.
        apart = {f"{crate}/src/lib.rs": f"fn {name}(it: &It) -> Out {{\n{refusal.format(name)}}}\n" for crate, name in (("a", "push"), ("b", "steal"))}
        self.assertEqual({kind for kind, key in self.found(apart) if key == row[1]}, {"text"})
        path = {"a/src/lib.rs": rust["a/src/lib.rs"].replace("the queue takes no more jobs", "github.com/pingcap/tidb/pkg/x/theQueueTakesNoMoreJobs")}
        self.assertNotIn("again", {kind for kind, _ in self.found(path)})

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
        after = test.replace("    fn t", "    #[test]\n    fn t") + "fn main() { pick_name(1); }\n"
        self.assertEqual(self.found({"a/src/lib.rs": port.format(name="pick_name") + after}, called), set())
        loose = "#[test]\nfn t() { pick_name(1); }\n"
        self.assertEqual(self.found({"a/src/lib.rs": port.format(name="pick_name") + loose}, called), {("idle", "a::pick_name")})
        # Under another name, a comment that opens with Go's name tells it.
        self.assertEqual(self.found({"a/src/lib.rs": port.format(name="choose")}, called), {("idle", "a::choose")})
        # Go only tests it too.
        self.assertEqual(self.found(rust, go), set())
        # A program that calls it, or a trait whose caller is elsewhere.
        rust["b/src/main.rs"] = "fn main() { a::pick_name(1); }\n"
        self.assertEqual(self.found(rust, called), set())
        rust = {"a/src/lib.rs": "pub struct It;\nimpl Pick for It {\n" + port.format(name="pick_name") + "}\n",
                "b/src/main.rs": "fn main() { a::run(a::It); }\n"}
        self.assertEqual(self.found(rust, called), set())

    def test_types_no_program_reaches(self):
        dead = lambda rust, go=None: {key for kind, key in self.copies(rust, go) if kind == "dead"}
        kept = "pub struct Kept { inner: Inner }\nstruct Inner { id: u64 }\n"
        rust = {"a/src/lib.rs": kept + "pub struct Spare { id: u64 }\nimpl Spare {}\n",
                "b/src/main.rs": "pub use a::Spare;\nfn main() { let kept: Option<a::Kept> = None; }\n"}
        # An import and its own `impl` are no use of it.
        self.assertEqual(dead(rust), {"a::Spare"})
        # Nor is it an excuse that Go declares the type: the live code holds its state elsewhere.
        self.assertEqual(dead(rust, {"x/x.go": "package x\n\ntype Spare[T any] struct {\n}\n"}), {"a::Spare"})
        rust["b/src/main.rs"] = "fn main() { let kept: Option<(a::Kept, a::Spare)> = None; }\n"
        self.assertEqual(dead(rust), set())
        # A trait that only its implementations name, and whose methods nothing calls.
        rust["a/src/lib.rs"] = kept + "pub trait Paged {\n    fn page(&self);\n}\nimpl<T: Copy> Paged for Kept<T> {\n    fn page(&self) {}\n}\n"
        rust["b/src/main.rs"] = "use a::Paged;\nfn main() { let kept: Option<a::Kept> = None; }\n"
        self.assertEqual(dead(rust), {"a::Paged"})
        rust["b/src/main.rs"] = "use a::Paged;\nfn main() { let kept: a::Kept = None; kept.page(); }\n"
        self.assertEqual(dead(rust), set())
        rust["b/src/main.rs"] = "fn main() { let kept: Option<(a::Kept, &dyn a::Paged)> = None; }\n"
        self.assertEqual(dead(rust), set())

    def test_a_variant_nothing_makes(self):
        unmade = lambda made, matched, go=None, head="": {key: size for (kind, key), (size, _) in self.copies(
            {"a/src/lib.rs": f"{head}pub enum Refusal {{\n    Busy,\n    Gone(u64),\n    Late {{ by: u64 }},\n}}\n"
             f"pub fn make(it: &It) -> Refusal {{\n    {made}\n}}\npub fn say(it: &Refusal) -> &str {{\n    {matched}\n}}\n",
             "b/src/main.rs": "fn main() { a::say(&a::make(1)); }\n"}, go).items() if kind == "unmade"}
        say = "match it { Refusal::Busy => A, Refusal::Gone(_) | Refusal::Late { .. } => B }"
        row = lambda size: {"a::Refusal": size}
        self.assertEqual(unmade("Refusal::Busy", say), row(2))
        # The tests of a value are patterns too.
        self.assertEqual(unmade("Refusal::Busy", "if let Refusal::Gone(it) = it { return A } matches!(it, Refusal::Late { by: 1 })"), row(2))
        # Values: of an arm, after a guard, in a call, in the last line of a block before another.
        self.assertEqual(unmade("if it.n == LIMIT {\n        return Err(Refusal::Gone(1));\n    }\n    match it { One => Refusal::Busy, _ if it.late() => Refusal::Late { by: 1 } }", say), {})
        self.assertEqual(unmade("let by = Some(Refusal::Late { by: 1 });\n    it.map(Refusal::Gone).unwrap_or(Refusal::Busy)", say), {})
        # Under another name.
        other = "use Refusal as Kind;\npub enum Kind { One }\n"
        self.assertEqual(unmade("[Kind::Busy, Kind::Gone(1), Kind::Late { by: 1 }]", say, head=other).get("a::Refusal"), None)
        # Go declares the constant; only a comment names the variant.
        go = {"x/x.go": "package x\n\nconst (\n\tRefusalGone = iota\n\tLate\n)\n"}
        self.assertEqual(unmade("Refusal::Busy // or Refusal::Late", say, go), {})

    def test_a_default_body_every_implementation_replaces(self):
        trait = "pub trait Store {\n    fn get(&self, key: [u8; 4]) -> u64;\n    fn wait(&self) -> u64 {\n        0\n    }\n}\n"
        full = "impl Store for {} {{\n    fn get(&self, key: [u8; 4]) -> u64 {{ self.0 }}\n    fn wait(&self) -> u64 {{ self.1 }}\n}}\n"
        short = "impl a::Store for {} {{\n    fn get(&self, key: [u8; 4]) -> u64 {{ self.0 }}\n}}\n"
        spare = lambda rust: {key: size for (kind, key), (size, _) in self.copies(rust).items() if kind == "spare"}
        self.assertEqual(spare({"a/src/lib.rs": trait + full.format("Live")}), {"a::Store": 1})
        # One takes it, here in a test's own file.
        self.assertEqual(spare({"a/src/lib.rs": trait + full.format("Live"), "b/tests/all.rs": short.format("Fake")}), {})
        renamed = "use a::Store as Holder;\n" + short.format("Fake").replace("a::Store", "Holder")
        self.assertEqual(spare({"a/src/lib.rs": trait + full.format("Live"), "b/tests/all.rs": renamed}), {})
        bounds = "impl<V: Of<u8>> a::Store<V> for Fake<V> {\n    fn get(&self, key: [u8; 4]) -> u64 { self.0 }\n}\n"
        self.assertEqual(spare({"a/src/lib.rs": trait + full.format("Live") + bounds}), {})
        # A method without a body, and a trait nothing implements.
        self.assertEqual(spare({"a/src/lib.rs": trait.replace(" {\n        0\n    }", ";") + full.format("Live")}), {})
        self.assertEqual(spare({"a/src/lib.rs": trait}), {})

    def test_test_code_written_in_two_files(self):
        double = lambda rust: {key for (kind, key), _ in self.copies(rust).items() if kind == "double"}
        helper = """fn {0}(session: &mut Session, sql: &str) -> Vec<String> {{
    let mut out = match session.run(sql).unwrap() {{
        StmtResult::Rows(rows) => rows.into_iter().map(|row| row.join("|")).collect::<Vec<_>>(),
        other => panic!("expected rows, got {{other:?}}"),
    }};
    out.{1}();
    out
}}
"""
        module = "#[cfg(test)]\nmod tests {{\n{0}}}\n"
        inside = "".join(f"    {line}\n" for line in helper.format("rows", "sort").splitlines())
        # Two files of one crate, an inline test module, a renamed and edited copy.
        self.assertEqual(double({"a/tests/one.rs": helper.format("rows", "sort"), "a/tests/two.rs": helper.format("rows", "sort")}),
                         {"a/one::rows a/two::rows"})
        self.assertEqual(double({"a/src/lib.rs": module.format(inside), "b/tests/all.rs": helper.format("lines_of", "dedup")}),
                         {"a/lib::rows b/all::lines_of"})
        # A mock is one copy, not one for each method.
        mock = lambda name: f"impl Store for {name} {{\n{inside}}}\n"
        self.assertEqual(double({"a/tests/one.rs": mock("Fake"), "b/tests/all.rs": mock("Empty")}), {"a/one::Store_for_Fake b/all::Store_for_Empty"})
        self.assertEqual(double({"a/src/lib.rs": mock("Real"), "b/src/lib.rs": mock("Other")}), set())
        # An array in the signature.
        salt = "pub fn {0}(reader: &mut Reader) -> [u8; 20] {{\n" + "".join(f"    let part{at} = reader.take({at}, HANDSHAKE_{at});\n" for at in range(9)) + "    join()\n}}\n"
        self.assertEqual(double({"a/tests/one.rs": salt.format("salt"), "b/tests/all.rs": salt.format("salt_of")}), {"a/one::salt b/all::salt_of"})
        # Product code is the other kinds' matter; one file alone, and a different body.
        self.assertEqual(double({"a/src/lib.rs": inside, "b/tests/all.rs": helper.format("rows", "sort")}), set())
        self.assertEqual(double({"a/tests/one.rs": helper.format("rows", "sort") + helper.format("sorted", "sort")}), set())
        self.assertEqual(double({"a/tests/one.rs": helper.format("rows", "sort"), "a/tests/two.rs": ADD}), set())

    def test_a_test_that_does_by_hand_what_a_helper_does(self):
        by_hand = lambda rust: {key for kind, key in self.found(rust) if kind == "hand"}
        wait = "fn {0}(done: &Flag) {{\n    let deadline = Instant::now() + SOON;\n    while !done.load() {1}\n}}\n"
        for loop in ('{ assert!(std::time::Instant::now() < deadline, "{} left", done.left()); proc::sleep(TICK); }',
                     "&& Instant::now() < deadline { std::thread::yield_now(); }"):
            self.assertEqual(by_hand({"a/tests/one.rs": wait.format("finished", loop)}), {"eventually a/one::finished"})
            self.assertEqual(by_hand({"tidb-goruntime/tests/one.rs": wait.format("finished", loop)}), set())
            # The product's wait has its own rules.
            self.assertEqual(by_hand({"a/src/lib.rs": wait.format("finished", loop)}), set())
        # A loop that does more than wait.
        self.assertEqual(by_hand({"a/tests/one.rs": wait.format("finished", "{ assert!(Instant::now() < deadline); done.nudge(); sleep(TICK); }")}), set())

    def test_an_implementation_that_only_forwards(self):
        relay = lambda rust: {key: size for (kind, key), (size, _) in self.copies(rust).items() if kind == "relay"}
        method = "    fn {0}(&self, at: u64) -> u64 {{\n        {1}\n    }}\n"
        block = lambda *calls: "impl a::Store for Outer<'_> {\n" + "".join(method.format(*call) for call in calls) + "}\n"
        calls = [("get", "self.inner.get(at)"), ("put", "self.inner.put(at)"), ("wait", "Store::wait(&self.inner, at)")]
        own = [("name", "self.0 + at"), ("size", "self.1 * at")]
        self.assertEqual(relay({"a/src/lib.rs": block(*calls)}), {"a::Outer/Store": 3})
        self.assertEqual(relay({"a/src/lib.rs": block(*calls, *own)}), {"a::Outer/Store": 3})
        # The method hands itself to the function of its name; one that calls another function is its own.
        self.assertEqual(relay({"a/src/lib.rs": block(*((name, f"executor::{name}(self, at)") for name, _ in calls))}), {"a::Outer/Store": 3})
        self.assertEqual(relay({"a/src/lib.rs": block(*calls[:2], ("wait", "executor::sleep(self, at)"))}), {})
        # A Go interface: the block hands its methods to the type's own.
        self.assertEqual({key for kind, key in self.copies({"a/src/lib.rs": block(*((name, f"self.{name}(at)") for name, _ in calls))},
                          {"pkg/a/a.go": "package a\ntype Store interface {\n}\n"}) if kind == "relay"}, set())
        # Half of the block is its own, two methods are few, and one calls another method.
        self.assertEqual(relay({"a/src/lib.rs": block(*calls, *own, ("last", "at"))}), {})
        self.assertEqual(relay({"a/src/lib.rs": block(*calls[:2])}), {})
        self.assertEqual(relay({"a/src/lib.rs": block(*calls[:2], ("wait", "self.inner.get(at)"))}), {})
        # Two values, and the borrowed form of a type.
        self.assertEqual(relay({"a/src/lib.rs": block(*calls[:2], ("wait", "self.other.wait(at)"))}), {})
        self.assertEqual(relay({"a/src/lib.rs": block(*((name, f"(**self).{name}(at)") for name, _ in calls))}), {})

    def test_a_trait_default_hides_a_value(self):
        hidden = lambda rust: {key: (size, where) for (kind, key), (size, where) in self.copies(rust).items() if kind == "hidden"}
        trait = "pub trait Columns {\n    fn location(&self) -> Zone;\n    fn params(&self) -> usize {\n        0\n    }\n" \
                "    fn clock(&self) -> usize {\n        self.params()\n    }\n}\n"
        given = "impl Columns for Context<'_> {{\n    fn location(&self) -> Zone {{\n        self.zone\n    }}\n{0}}}\n"
        params = "    fn params(&self) -> usize {\n        self.params\n    }\n"
        field = "pub struct Context<'a> {\n    pub params: usize,\n    clock: usize,\n}\n"
        method = "pub struct Context<'a>(usize);\nimpl<'a> Context<'a> {\n    pub fn get_params(&self) -> usize {\n        self.0\n    }\n}\n"
        # A field or a method of the default's name; `clock` answers with `self`.
        for held in (field, method):
            self.assertEqual(hidden({"a/src/lib.rs": trait, "b/src/lib.rs": held + given.format("")}),
                             {"b::Context/Columns": (1, f"b/src/lib.rs:{5 if held is field else 7} params")})
            self.assertEqual(hidden({"a/src/lib.rs": trait, "b/src/lib.rs": held + given.format(params)}), {})
        # A type that has no such value, and a namesake in another crate.
        self.assertEqual(hidden({"a/src/lib.rs": trait, "b/src/lib.rs": "pub struct Context(usize);\n" + given.format(""), "c/src/lib.rs": field}), {})

    def test_a_trait_only_a_fake_shares(self):
        def seam(rust, go={}):
            return {key: (size, where) for (kind, key), (size, where) in self.copies(rust, go).items() if kind == "seam"}
        trait = "pub trait StatsDeps {\n    fn now(&self) -> u64;\n    fn rows(&self) -> u64;\n}\n"
        real = "impl<S> StatsDeps\n    for Cluster<S>\nwhere\n    S: Send,\n{\n    fn now(&self) -> u64 {\n        self.now\n    }\n}\n"
        fake = "#[cfg(test)]\nmod tests {\n    impl StatsDeps for Fake {\n        fn now(&self) -> u64 {\n            1\n        }\n    }\n}\n"
        self.assertEqual(seam({"a/src/lib.rs": trait + fake, "b/src/lib.rs": real}), {"a::StatsDeps": (2, "a/src/lib.rs:1 fakes: 1")})
        # No fake, two product types, or a Go interface.
        self.assertEqual(seam({"a/src/lib.rs": trait, "b/src/lib.rs": real}), {})
        self.assertEqual(seam({"a/src/lib.rs": trait + fake, "b/src/lib.rs": real + real.replace("Cluster", "Local")}), {})
        self.assertEqual(seam({"a/src/lib.rs": trait + fake, "b/src/lib.rs": real}, {"pkg/a/a.go": "package a\ntype statsDeps interface {\n}\n"}), {})

    def test_a_constructor_spelled_out(self):
        def longhand(rust):
            return {key: size for (kind, key), (size, _) in self.copies(rust, {}).items() if kind == "longhand"}
        field = ("pub struct Field {\n    key: String,\n}\nimpl Field {\n    pub fn new(key: &str, value: Value) -> Field {\n        make(key, value)\n    }\n"
                 "    pub fn int(key: &str, value: i64) -> Field {\n        Field::new(key, Value::I64(value))\n    }\n}\n")
        call = "fn log_{0}(id: i64) {{\n    write(&[log::Field::new(\"id\", log::Value::I64(id + {0})), other(id)]);\n}}\n"
        calls = "".join(map(call.format, range(3)))
        self.assertEqual(longhand({"a/src/lib.rs": field, "b/src/lib.rs": calls}), {"a::Field::int": 3})
        # Two calls, a value without a constructor, or another type of that name.
        self.assertEqual(longhand({"a/src/lib.rs": field, "b/src/lib.rs": "".join(map(call.format, range(2)))}), {})
        self.assertEqual(longhand({"a/src/lib.rs": field, "b/src/lib.rs": calls.replace("I64(id", "Array(id")}), {})
        self.assertEqual(longhand({"a/src/lib.rs": field, "b/src/lib.rs": "pub struct Field(u8);\n" + calls}), {})

    def test_a_trait_of_one_type(self):
        def lone(rust, go={}):
            return {key: (size, where) for (kind, key), (size, where) in self.copies(rust, go).items() if kind == "lone"}
        trait = "pub trait StatsWriter {\n    fn save(&self, id: i64);\n    fn clear(&self);\n}\n"
        given = "impl StatsWriter for {0} {{\n    fn save(&self, id: i64) {{\n        self.0.put(id)\n    }}\n}}\n"
        one = "pub struct HandleWriter(Pool);\n" + given.format("HandleWriter")
        self.assertEqual(lone({"a/src/lib.rs": trait + one}), {"a::StatsWriter": (2, "a/src/lib.rs:1 HandleWriter")})
        # A type of a crate above, a second type, methods for a type of another crate, a type parameter, or a Go interface.
        generic = one.replace("HandleWriter(", "HandleWriter<W>(").replace("impl StatsWriter for HandleWriter", "impl<'a, W: Writer> StatsWriter for HandleWriter<W>")
        self.assertEqual(lone({"a/src/lib.rs": trait + generic}), {})
        lifetime = one.replace("HandleWriter(", "HandleWriter<'a>(").replace("impl StatsWriter for HandleWriter", "impl<'a> StatsWriter for HandleWriter<'a>")
        self.assertEqual(lone({"a/src/lib.rs": trait + lifetime}), {"a::StatsWriter": (2, "a/src/lib.rs:1 HandleWriter")})
        self.assertEqual(lone({"a/src/lib.rs": trait, "b/src/lib.rs": one}), {})
        self.assertEqual(lone({"a/src/lib.rs": trait + one + one.replace("HandleWriter", "FileWriter")}), {})
        self.assertEqual(lone({"a/src/lib.rs": trait + given.format("Vec<i64>")}), {})
        self.assertEqual(lone({"a/src/lib.rs": trait + one}, {"pkg/a/a.go": "package a\ntype StatsWriter interface {\n}\n"}), {})

    def test_files_about_generated_columns_are_product_code(self):
        rust = {"a/src/generated_column.rs": COMPARE.format(name="compare", trim="trim", decode="decode", weigh="weigh", order="Ordering"),
                "a/src/lib.rs": "mod generated_column;\n"}
        twice = {**rust, "b/src/lib.rs": rust["a/src/generated_column.rs"].replace("fn compare", "fn order")}
        self.assertIn(("same", "a::compare b::order"), self.found(twice))
        # What a tool wrote is no one's copy.
        made = {("b/src/order_generated.rs" if path == "b/src/lib.rs" else path): text for path, text in twice.items()}
        self.assertNotIn(("same", "a::compare b::order"), self.found(made))

    def test_code_no_program_reaches(self):
        body = "(it: &It) -> u64 {{\n        {call}(it);\n        it.count()\n    }}\n"
        function = lambda name, call: f"pub fn {name}" + body.format(call=call)
        dead = lambda rust: {key for kind, key in self.copies(rust) if kind == "dead"}
        lib = function("first", "open") + function("second", "third") + function("third", "close")
        rust = {"a/src/lib.rs": lib, "b/src/main.rs": "fn main() { a::first(1); }\n"}
        # `third` is part of its caller, which has none.
        self.assertEqual(dead(rust), {"a::second"})
        # Of two that call each other, one stands for both.
        rust["a/src/lib.rs"] = function("first", "open") + function("second", "third") + function("third", "second")
        self.assertEqual(dead(rust), {"a::second"})
        rust["a/src/lib.rs"] = lib
        rust["b/src/main.rs"] = "use a::second as run;\nfn main() { a::first(1); run(2); }\n"
        self.assertEqual(dead(rust), set())
        # Its namesake in a crate that `b` does not name.
        rust["c/src/lib.rs"] = function("second", "open")
        self.assertEqual(dead(rust), {"c::second"})
        # A method is reached if its type is too.
        rust["c/src/lib.rs"] = "pub struct Heap;\nimpl Heap {\n    " + function("second", "open") + "}\n"
        self.assertEqual(dead(rust), {"c::second"})
        rust["b/src/main.rs"] += "type Kept = c::Heap;\n"
        self.assertEqual(dead(rust), set())
        # A call on a value is no call of a free function.
        rust["c/src/lib.rs"] = function("second", "open")
        rust["b/src/main.rs"] = "use c::Heap;\nfn main() { a::first(1).second(); }\n"
        self.assertEqual(dead(rust), {"a::second", "c::second"})
        # A method in a macro has a type the text does not name.
        rust["c/src/lib.rs"] = "macro_rules! m { () => {\n    pub fn second(\n        mut self) -> u64 {\n        self.open();\n        1\n    }\n} }\n"
        self.assertNotIn("c::second", dead(rust))
        # The namesake in the caller's own file is the one it means.
        rust = {"b/src/main.rs": "fn main() { a::run(); }\n"}
        rust["a/src/lib.rs"] = "pub fn run() { second(1); }\n" + function("second", "open")
        rust["a/src/other.rs"] = function("second", "close")
        self.assertEqual({key for kind, key in self.copies(rust) if kind == "dead" and "other" in self.copies(rust)[kind, key][1]},
                         {"a::second"})
        rust["a/src/lib.rs"] = "pub fn run() { other::second(1); }\n" + function("second", "open")
        self.assertEqual(dead(rust), set())
        # But not under the other name its file imports the namesake with.
        rust["a/src/lib.rs"] = "use other::second as shared;\npub fn run() { second(1); }\n" + function("second", "shared")
        self.assertEqual(dead(rust), set())
        rust["a/src/lib.rs"] = "pub fn run() { other::second(1); }\n" + function("second", "open")
        # Of two types of one name, a path means the one that is elsewhere.
        named = {"c/src/lib.rs": "pub struct Meter;\nimpl Meter {\n    " + function("second", "open") + "}\n",
                 "b/src/main.rs": "trait Meter { fn read(&self); }\nfn main() { c::Meter::second(1); }\n"}
        self.assertEqual(dead(named), set())
        named["b/src/main.rs"] = "struct Meter;\nfn main() { Meter::second(1); let _ = c::LIMIT; }\n"
        self.assertEqual(dead(named), {"c::second"})
        # A file for tests.
        rust["a/src/more.rs"] = "#![cfg(test)]\n" + function("fourth", "close")
        self.assertEqual(dead(rust), set())
        # A trait from elsewhere that has the name of one here.
        rust = {"c/src/lib.rs": "pub trait Visitor { fn visit(&self); }\npub struct It;\nimpl other::Visitor for It {\n    "
                + function("second", "open") + "}\n", "b/src/main.rs": "fn main() { let it: &dyn c::Visitor = &c::It; }\n"}
        self.assertEqual(dead(rust), set())
        # Support for tests has only tests to call it.
        rust = {"c/src/lib.rs": function("mock_row", "open"), "b/src/main.rs": "fn main() {}\n"}
        self.assertEqual(dead(rust), set())

    def test_code_behind_the_name_of_live_code(self):
        # What a `use` line says about where each of its names is.
        self.assertEqual(sorted(audit.imported_from("use a::{one::Heap, two::{Pile, Row as R}, three::add};")),
                         [("Heap", "one"), ("Pile", "two"), ("Row", "two"), ("add", "three")])
        dead = lambda rust: {(key, os.path.basename(where.split(":")[0])) for (kind, key), (_, where) in self.copies(rust).items() if kind == "dead"}
        heap = "pub struct Heap {\n    pages: u64,\n}\n"
        rust = {"a/src/one.rs": heap, "a/src/two.rs": heap.replace("pages", "slots"),
                "b/src/main.rs": "use a::two::Heap;\nfn main() { let heap: Option<Heap> = None; }\n"}
        self.assertEqual(dead(rust), {("a::Heap", "one.rs")})
        function = "pub fn second(it: &It) -> u64 {{\n    {}(it);\n    it.count()\n}}\n"
        rust = {"a/src/one.rs": function.format("open"), "a/src/two.rs": function.format("close"),
                "b/src/main.rs": "use a::{one::second, Heap};\nfn main() { second(1); }\n"}
        self.assertEqual(dead(rust), {("a::second", "two.rs")})
        # A name from the crate's root says nothing about the module.
        rust["b/src/main.rs"] = "use a::second;\nfn main() { second(1); }\n"
        self.assertEqual(dead(rust), set())

    def test_two_names_that_say_the_same(self):
        has = "fn {}(expr: &Expr) -> bool {{\n    let mut found = false;\n    {}\n    found\n}}\n"
        main = "fn main() { one(); a::NAMES; b::NAMES; has_agg(1); contains_aggregate_function(1); int_as_real(1); real_as_int(1); }\n"
        rust = {"a/src/lib.rs": "pub " + has.format("has_agg", "expr.walk(&mut found);"),
                "b/src/lib.rs": "pub " + has.format("contains_aggregate_function", "for it in expr { found |= it.agg; }"),
                "c/src/main.rs": main}
        twin = {("twin", "a::has_agg b::contains_aggregate_function")}
        kinds = lambda rust, go=None: {found for found in self.found(rust, go) if found[0] == "twin"}
        self.assertEqual(kinds(rust), twin)
        # Go has both.
        go = {"x/x.go": "package x\n\nfunc hasAgg() {\n}\n\nfunc containsAggregate() {\n}\n"}
        self.assertEqual(kinds(rust, go), set())
        # One calls the other; the other way round; another answer.
        for one, two in ((("has_agg", "contains_aggregate_function(expr);"), None),
                         (("int_as_real", "expr.a();"), ("real_as_int", "expr.b();"))):
            changed = {**rust, "a/src/lib.rs": "pub " + has.format(*one)}
            if two:
                changed["b/src/lib.rs"] = "pub " + has.format(*two)
            self.assertEqual(kinds(changed), set())
        rust["b/src/lib.rs"] = rust["b/src/lib.rs"].replace("-> bool", "-> Vec<u64>")
        self.assertEqual(kinds(rust), set())

    def test_a_piece_repeated_in_one_crate(self):
        piece = PIECE.format(schema="it.schema")
        own = lambda word: "".join(f"    it.{word}{i}({i}, it.{word}_of{i}.len());\n" for i in range(9))
        rust = {"a/src/lib.rs": f"fn open(it: &It) -> Job {{\n{own('open')}{piece}    job.seal()\n}}\n"
                                f"fn close(it: &It, end: u64) -> bool {{\n{piece}{own('shut')}    job.finish(end)\n}}\n"}
        found = {key for kind, key in self.found(rust) if kind == "part"}
        self.assertEqual(found, {"a::close a::open"})
        # Go repeats it as well.
        words = "".join(f"\tjob.Set{i}(it.Get{i}())\n" for i in range(9))
        go = {"x/x.go": f"package x\n\nfunc OpenJob(it int) int {{\n{words}\treturn 1\n}}\n\n"
                        f"func CloseJob(it int) int {{\n{words}\treturn 2\n}}\n"}
        rust = {"a/src/lib.rs": rust["a/src/lib.rs"].replace("fn open(", "/// Go `OpenJob`.\nfn open_job(")
                .replace("fn close(", "/// Go `CloseJob`.\nfn close_job(")}
        self.assertEqual({key for kind, key in self.found(rust, go) if kind == "part"}, set())
        apart = {"x/x.go": go["x/x.go"].split("func CloseJob")[0] + "func CloseJob(it int) int {\n\treturn 2\n}\n"}
        self.assertEqual({key for kind, key in self.found(rust, apart) if kind == "part"}, {"a::close_job a::open_job"})

    def test_a_statement_written_as_text_and_as_bytes(self):
        words = ("CREATE", "TABLE", "IF NOT", "LIKE", "AS OF", "ENGINE", "COMMENT", "CHARSET")
        write = lambda call, b: "".join(f"    if it.has_{i} {{\n        out.{call}({b}\" {word} \");\n    }}\n" for i, word in enumerate(words))
        rust = {"a/src/lib.rs": f"fn restore(it: &It, out: &mut String) {{\n    it.open(1);\n{write('push_str', '')}}}\n"
                                f"fn restore_bytes(it: &It, out: &mut Vec<u8>) {{\n    it.seal();\n    it.shut(2, 3);\n{write('extend_from_slice', 'b')}}}\n"}
        self.assertIn(("near", "a::restore a::restore_bytes"), self.found(rust))
        self.assertTrue(audit.NO_REASON.search("text and bytes: a character set's bytes cannot go through a String"))

    def test_a_piece_repeated_everywhere(self):
        def kinds(count):
            rust = {"a/src/lib.rs": "".join(
                f"fn step{i}(it: &It) -> u64 {{\n    it.only{i}();\n    let zone = Zone::of(Session::here(Flags::strict(Depth::most(Some(Limit::none(Clock::now()))))));\n"
                f"    zone.left{i}()\n}}\n" for i in range(count))}
            return {kind for kind, _ in self.found(rust)}
        self.assertIn("idiom", kinds(audit.IDIOM + 1))
        self.assertNotIn("idiom", kinds(audit.IDIOM - 1))

    def test_a_helper_written_by_hand(self):
        by_hand = (
            ("a", "defer", "impl Drop for Guard { fn drop(&mut self) { if let Some(run) = self.0.take() { run(); } } }"),
            ("a", "Context::check", "it.ctx.err().map_or(Ok(()), |error| Err(error.into()))"),
            ("tidb-ast", "restore_list", "for (i, one) in all.iter().enumerate() { if i > 0 { out.push_str(\", \"); } one.restore(out); }"),
            ("tidb-parser", "parse_comma_list", "while self.is_op(\",\") { self.advance(); all.push(self.parse_one()?); }"),
            ("tidb-parser", "parse_string_literal", "if token.kind != TokenKind::Str { return Err(self.refuse(token)); }"),
            ("a", "find_column_info", "table.columns.iter_deref().find(|it| it.read().name.lowercase() == wanted)"),
            ("a", "find_index_by_name", "table.indices.iter().find(|it| it.name.lowercase() == wanted)"),
            ("a", "find_index_by_id", "table.indices.iter().find(|it| it.id == wanted)"),
            ("a", "root_cause", "while let Some(next) = error.source() { error = next; }"),
            ("a", "error_chain", "std::iter::successors(Some(error), |it| it.source())"),
            ("a", "schema_and_name", "match path { [name] => (current_db, name), [schema, name] => (schema, name), _ => never() }"),
            ("a", "selected_database", "if session.current_db().is_empty() { return Err(coded(ERR_NO_DB)); }"),
            ("a", "column_2_exprs", "columns.iter().cloned().map(Expression::Column).collect()"),
            ("a", "SqlWarn::of_error", "SqlWarn::from_error(level, error.code, error.message, error.identity)"),
            ("a", "specific_access_denied", "tidb_plannererrors::ERR_SPECIFIC_ACCESS_DENIED.gen_with_stack_by_args(&[name])"),
            ("a", "static_type_or_bigint", "it.static_type().cloned().unwrap_or_else(|| FieldType::new(FieldTypeCode::LongLong))"),
            ("a", "unsupported_ddl", "MysqlError::from_terror(&tidb_dbterror::ERR_GENERAL_UNSUPPORTED_DDL.gen_with_stack(text))"),
            ("a", "Datum::get_string", "match row.get(0) { Some(Datum::String(it)) => String::from_utf8_lossy(it.bytes()).into_owned(), _ => none() }"),
            ("a", "Datum::to_bytes_ref", "match it { Datum::Int(it) => it.to_string(), Datum::UInt(it) => it.to_string(), _ => none() }"),
            ("a", "Datum::int_bits", "match row.first() { Some(Datum::Int(it)) => Some(*it), Some(Datum::UInt(it)) => Some(*it as i64), _ => None }"),
            ("a", "SqlArg", "match self { Self::Text(it) => tidb_sqlescape::SqlArg::string(it.as_bytes()), Self::Id(it) => tidb_sqlescape::SqlArg::Signed(*it) }"),
            ("tidb-model", "impl_go_json_merge_object!", "while let Some(key) = map.next_key::<String>()? { read(key, map)?; }"),
            ("a", "PooledSession", "let sess_ctx = pool.get()?; let out = read(&sess_ctx); pool.put(sess_ctx); out"),
            ("a", "with_truncate_level", "flags.with_ignore_truncate_err(level == Level::Ignore).with_truncate_as_warning(level == Level::Warn)"),
        )
        self.assertEqual([helper for _, helper, _ in by_hand], [helper for helper, *_ in audit.HAND])
        for crate, helper, code in by_hand:
            body = f"fn work(it: &It) {{\n    {code}\n}}\n"
            with self.subTest(helper):
                self.assertIn(("hand", f"{helper} {crate}::work@own.rs"), self.found({f"{crate}/src/own.rs": body}))
                home = next(home for name, home, *_ in audit.HAND if name == helper)
                home += "it.rs" if home.endswith("/") else ""
                self.assertNotIn("hand", {kind for kind, _ in self.found({home: body})})

    def test_a_guard_that_only_calls_its_closure(self):
        guard = "struct Guard<F: Fn()>(F);\nimpl<F: Fn()> Drop for Guard<F> {\n    fn drop(&mut self) {\n        (self.0)();\n%s    }\n}\n"
        self.assertIn(("hand", "defer a::drop@lib.rs"), self.found({"a/src/lib.rs": guard % ""}))
        # A guard that does more is a type of its own.
        self.assertNotIn("hand", {kind for kind, _ in self.found({"a/src/lib.rs": guard % "        self.wake();\n"})})

    def test_a_wait_group_of_our_own(self):
        source = "struct TaskWaitGroup {\n    left: Mutex<usize>,\n}\n"
        self.assertIn(("std", "sync.WaitGroup a"), self.found({"a/src/lib.rs": source}))
        self.assertEqual(self.found({"tidb-goruntime/src/wait.rs": source}), set())

    def test_a_go_pointer_of_our_own(self):
        source = "pub struct SharedSettings<T>(Arc<RwLock<T>>);\n"
        self.assertIn(("std", "a Go pointer a"), self.found({"a/src/lib.rs": source}))
        self.assertEqual(self.found({"tidb-model/src/go_runtime.rs": source}), set())

    def test_a_type_with_the_same_name_and_members(self):
        rust = {f"{crate}/src/lib.rs": "pub struct ParsedRow {\n    pub id: i64,\n    pub row: Vec<Datum>,\n    pub length: usize,\n}\n"
                for crate in "ab"}
        self.assertIn("type", {kind for kind, _ in self.found(rust)})
        go = {f"{package}/x.go": f"package {package}\n\ntype ParsedRow struct {{\n}}\n" for package in ("one", "two")}
        self.assertNotIn("type", {kind for kind, _ in self.found(rust, go)})

    def test_a_protobuf_message_written_again(self):
        struct = lambda name, fields: f"pub struct {name} {{\n" + "".join(f"    pub {field}: u64,\n" for field in fields.split()) + "}\n"
        client = {"kvproto/src/generated/kvrpcpb.rs": struct("WaitForEntry", "txn wait_for_txn key tag")}
        found = lambda name, fields, go=None: {key for kind, key in self.found({"a/src/lib.rs": struct(name, fields)}, go, client)
                                               if kind == "proto"}
        key = "a::LockWait WaitForEntry"
        self.assertEqual(found("LockWait", "txn wait_for_txn key tag"), {key})
        self.assertEqual(found("LockWait", "txn wait_for_txn key tag seen"), {key})
        # Most of it is its own, or Go has the type too.
        self.assertEqual(found("LockWait", "txn key seen kept width"), set())
        go = {"a/x.go": "package a\n\ntype LockWait struct {\n}\n"}
        self.assertEqual(found("LockWait", "txn wait_for_txn key tag", go), set())

    def test_a_go_type_with_two_owners(self):
        rust = {"a/src/lib.rs": "pub trait WarnAppender {\n    fn append(&self);\n}\npub struct State {\n    n: u64,\n}\n",
                "b/src/lib.rs": "pub struct WarnAppender {\n    level: u8,\n}\nstruct State {\n    m: u8,\n}\n"}
        types = "package p\n\ntype WarnAppender interface {\n}\n\ntype State struct {\n}\n"
        owned = lambda go: {key for kind, key in self.found(rust, go) if kind == "owner"}
        self.assertEqual(owned({"x/x.go": types}), {"warnappender"})
        # Go has two as well, or none.
        self.assertEqual(owned({"x/x.go": types, "y/y.go": types}), set())
        self.assertEqual(owned({}), set())

    def test_an_enum_turned_into_its_copy(self):
        one = "pub enum Lane {\n    Fast,\n    Slow,\n    Parked,\n}\n"
        two = "pub enum Track {\n    Fast,\n    Slow,\n    Parked,\n}\n"
        turn = "fn {}(lane: a::Lane) -> Track {{\n    match lane {{\n        Lane::Fast => Track::Fast,\n        Lane::Slow => Track::Slow,\n        Lane::Parked => Track::Parked,\n    }}\n}}\n"
        rust = {"a/src/lib.rs": one, "b/src/lib.rs": two + turn.format("track_of")}
        self.assertIn(("cast", "Lane Track"), self.found(rust))
        go = {"a/x.go": "package a\n\ntype Lane int\n\ntype Track int\n"}
        self.assertNotIn(("cast", "Lane Track"), self.found(rust, go))
        # Go converts once.
        rust["c/src/lib.rs"] = turn.format("lane_track")
        self.assertIn(("cast", "Lane Track"), self.found(rust, go))

    def test_the_values_of_one_go_type_declared_twice(self):
        # No function turns one into the other, and one is a number with constants.
        one = "pub enum Lane {\n    Fast,\n    Slow,\n    HalfParked,\n}\n"
        two = "pub struct Track(u8);\n\nimpl Track {\n    pub const FAST: Self = Self(0);\n    pub const SLOW: Self = Self(1);\n    pub const HALF_PARKED: Self = Self(2);\n}\n"
        self.assertIn(("enum", "Lane Track"), self.found({"a/src/lib.rs": one, "b/src/lib.rs": two}))
        go = {"a/x.go": "package a\n\ntype Lane int\n\ntype Track int\n"}
        self.assertNotIn(("enum", "Lane Track"), self.found({"a/src/lib.rs": one, "b/src/lib.rs": two}, go))
        other = one.replace("Fast", "Left").replace("Slow", "Right")
        self.assertNotIn("enum", {kind for kind, _ in self.found({"a/src/lib.rs": one, "b/src/lib.rs": other.replace("Lane", "Side")})})

    def test_a_table_of_names_written_twice(self):
        one = "fn lane_text(lane: Lane) -> &'static str {\n    match lane {\n        Lane::Fast => \"FAST\",\n        Lane::Slow(_) => \"SLOW\",\n        Lane::Parked => \"PARKED\",\n    }\n}\n"
        two = "fn write(out: &mut String, lane: &Lane) {\n    out.push_str(match lane {\n        Lane::Fast => \"fast\",\n        Lane::Parked => \"parked\",\n        Lane::Slow(by) => {\n            \"slow\"\n        }\n    });\n}\n"
        self.assertIn(("rows", "a::lane_text b::write"), self.found({"a/src/lib.rs": one, "b/src/lib.rs": two}))
        inverse = "fn lane_of(text: &str) -> Option<Lane> {\n    Some(match text {\n        \"fast\" => Lane::Fast,\n        \"slow\" => Lane::Slow(0),\n        \"parked\" => Lane::Parked,\n        _ => return None,\n    })\n}\n"
        self.assertNotIn("rows", {kind for kind, _ in self.found({"a/src/lib.rs": one, "b/src/lib.rs": inverse})})
        # The arguments of a call pair nothing.
        calls = "fn log{}(&self) {{\n    self.field(Fast, \"fast\");\n    self.field(Slow, \"slow\");\n    self.field(Parked, \"parked\");\n}}\n"
        self.assertNotIn("rows", {kind for kind, _ in self.found({"a/src/lib.rs": calls.format(1), "b/src/lib.rs": calls.format(2)})})

    def test_different_code_is_no_copy(self):
        self.assertEqual(self.found({"a/src/lib.rs": ADD, "b/src/lib.rs": COMPARE.format(
            name="compare", trim="trim", decode="decode", weigh="weight", order="Ordering"),
            "c/src/lib.rs": HELPER.format(name="is_blank")}), set())

    def test_tests_do_not_count(self):
        self.assertEqual(self.found({"a/src/lib.rs": ADD, "b/src/lib.rs": f"#[cfg(test)]\nmod tests {{\n{ADD}}}\n"}), set())


if __name__ == "__main__":
    unittest.main()

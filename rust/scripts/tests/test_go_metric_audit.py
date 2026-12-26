"""go-metric-audit.py on a planted Go tree and Rust tree: what counts as recorded."""
import importlib.util
import os
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
SPEC = importlib.util.spec_from_file_location("go_metric_audit", os.path.join(HERE, "..", "go-metric-audit.py"))
audit = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(audit)

GO = {
    "pkg/metrics/x.go": """package metrics
var (
	Direct prometheus.Counter
	Family *prometheus.CounterVec
	Child prometheus.Counter
	Unused prometheus.Counter
	Helped prometheus.Counter
)
func InitX() {
	Direct = metricscommon.NewCounter(prometheus.CounterOpts{Namespace: "tidb", Subsystem: "s", Name: "direct"})
	Family = metricscommon.NewCounterVec(prometheus.CounterOpts{Namespace: "tidb", Subsystem: "s", Name: "family"}, []string{"l"})
	Child = Family.WithLabelValues("a")
	Unused = metricscommon.NewCounter(prometheus.CounterOpts{Namespace: "tidb", Subsystem: "s", Name: "unused"})
	Helped = metricscommon.NewCounter(prometheus.CounterOpts{Namespace: "tidb", Subsystem: "s", Name: "helped"})
	prometheus.MustRegister(Unused)
}
func CountHelped() {
	Helped.Inc()
}
""",
    "pkg/a/a.go": """package a
func f() {
	metrics.Direct.Inc()
	metrics.Child.Inc()
	metrics.CountHelped()
	// metrics.Unused.Inc()
}
""",
    "br/pkg/task/b.go": """package task
var only = prometheus.NewCounter(prometheus.CounterOpts{Namespace: "br", Name: "only"})
func g() { only.Inc() }
""",
}
DEFINE = """pub static {static}: LazyLock<Counter> = LazyLock::new(|| {{
    crate::register(Counter::new("{name}", "help"))
}});
"""


def write(root, files):
    for name, text in files.items():
        path = os.path.join(root, name)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w") as out:
            out.write(text)


class Audit(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)
        write(self.dir.name, GO)
        self.go = audit.go_families(self.dir.name)

    def rust(self, *files):
        crates = os.path.join(self.dir.name, "crates")
        write(crates, {f"c{i}/src/lib.rs": text for i, text in enumerate(files)})
        before, audit.CRATES = audit.CRATES, crates
        try:
            return audit.rust_recorded(self.go)
        finally:
            audit.CRATES = before

    def test_go_families_are_those_server_code_records(self):
        """Directly, through a child series or a helper; not in a comment, by registration or in br."""
        self.assertEqual(sorted(self.go), ["tidb_s_direct", "tidb_s_family", "tidb_s_helped"])

    def test_a_definition_is_not_a_record(self):
        definition = DEFINE.format(static="DIRECT", name="tidb_s_direct")
        shaping = "\npub fn init_dashboard_series() {\n    DIRECT.inc_by(0.0);\n}\n"
        testing = "\n#[cfg(test)]\nmod tests {\n    fn t() { DIRECT.inc(); }\n}\n"
        self.assertEqual(self.rust(definition + shaping + testing), ({"tidb_s_direct"}, set(), {}))

    def test_a_use_in_another_crate_is_a_record(self):
        definition = DEFINE.format(static="DIRECT", name="tidb_s_direct")
        self.assertEqual(self.rust(definition, "fn f() {\n    m::DIRECT.inc();\n}\n"), ({"tidb_s_direct"}, {"tidb_s_direct"}, {}))

    def test_a_derived_series_records_its_family(self):
        family = DEFINE.format(static="FAMILY", name="tidb_s_family")
        child = 'pub static CHILD: LazyLock<Counter> = LazyLock::new(|| FAMILY.with_label_values(&["a"]));\n'
        self.assertEqual(self.rust(family + child), ({"tidb_s_family"}, set(), {}))
        self.assertEqual(self.rust(family + child, "fn f() {\n    CHILD.inc();\n}\n"), ({"tidb_s_family"}, {"tidb_s_family"}, {}))

    def test_a_series_only_shown_at_startup_is_not_recorded(self):
        family = DEFINE.format(static="FAMILY", name="tidb_s_family") + DEFINE.format(static="DIRECT", name="tidb_s_direct")
        shown = ('fn init() {\n    LazyLock::force(&DIRECT);\n    registry.register(Box::new(DIRECT.clone()));\n'
                 '    let _ = FAMILY.with_label_values(&["a"]);\n}\n')
        self.assertEqual(self.rust(family, shown)[1], set())
        self.assertEqual(self.rust(family, shown + 'fn f() {\n    FAMILY.with_label_values(&["a"]).inc();\n}\n')[1], {"tidb_s_family"})

    def test_a_family_defined_twice_is_reported(self):
        one, two = (DEFINE.format(static=name, name="tidb_s_direct") for name in ("DIRECT", "AGAIN"))
        self.assertEqual(self.rust(one, two)[2], {"tidb_s_direct": ["c0/src/lib.rs:DIRECT", "c1/src/lib.rs:AGAIN"]})


if __name__ == "__main__":
    unittest.main()

#!/usr/bin/env python3
"""Every metric Go TiDB's server code records is recorded by Rust product code.

Usage: go-metric-audit.py GO_ROOT [--check | --update | --list]

A Go metric is a variable built by prometheus or metricscommon constructors
with a Namespace/Subsystem/Name. It is recorded when code outside the
definition, `init` and registration uses it, directly or through a variable
derived from it (`X = metrics.Family.WithLabelValues(...)`).

A Rust family is a static whose definition holds the same full name. It is
recorded when product code uses the static, or one derived from it, outside
the definitions, outside the `init_dashboard_series` /
`histogram_definitions` helpers that only shape the exposition, and in more
than a statement that registers it or creates one of its series.

`docs/parity/go-metric.tsv` lists the accepted gaps, each with its reason.
The list only shrinks: a new gap fails, and so does an entry that is gone. A
family that two Rust statics define fails too.
"""
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
CRATES = os.path.join(HERE, "..", "crates")
BASELINE = os.path.join(HERE, "..", "docs", "parity", "go-metric.tsv")

# What a tidb-server process runs; the br, lightning and dumpling commands do not.
SERVER = ("pkg/", "br/pkg/streamhelper/")
GO_SKIP = ("/testkit", "/mock", "/_", "/example/")
NEW = re.compile(
    r"\b(\w+)\s*(?:=|:=)\s*\*?(?:\w+\.)?New(?:Counter|Gauge|Histogram|Summary)(?:Vec|Func)?\(\s*"
    r"(?:\w+\.)?\w+Opts\{", re.S)


def read(path):
    with open(path, errors="replace") as file:
        return file.read()


def go_files(root):
    for base in ("pkg", "br", "lightning", "dumpling"):
        for d, _, names in os.walk(os.path.join(root, base)):
            rel = d[len(root):] + "/"
            if any(skip in rel for skip in GO_SKIP):
                continue
            for name in names:
                if name.endswith(".go") and not name.endswith("_test.go"):
                    path = os.path.join(d, name)
                    yield path[len(root) + 1:], read(path)


def strip_comments(text):
    text = re.sub(r"/\*.*?\*/", "", text, flags=re.S)
    return re.sub(r'(?m)(^|[^:"])//[^\n]*', r"\1", text)


def closing(text, start, pair="{}"):
    """The offset after the bracket that closes the one at `start`."""
    depth, i, quote = 0, start, None
    while i < len(text):
        c = text[i]
        if quote:
            if c == "\\" and quote == '"':
                i += 1
            elif c == quote:
                quote = None
        elif c in '"`' and pair != "rs":
            quote = c
        elif c == pair[0]:
            depth += 1
        elif c == pair[1]:
            depth -= 1
            if depth == 0:
                return i + 1
        i += 1
    return len(text)


def go_families(root):
    """{family name: (variable, subsystem, short name, [record sites], definitions)}"""
    files = {rel: strip_comments(text) for rel, text in go_files(root)}
    constants = {}
    for text in files.values():
        for name, value in re.findall(r'(?m)^\s*(?:const\s+)?(\w+)\s*(?:string\s*)?=\s*"([^"\n]*)"', text):
            constants.setdefault(name, value)
    families, blanked = {}, {}
    for rel, text in files.items():
        out = text
        for m in NEW.finditer(text):
            end = closing(text, m.end() - 1)
            opts = dict(re.findall(r'(\w+):\s*("[^"]*"|[\w.]+)', text[m.end():end]))
            def value(key):
                raw = opts.get(key, '""')
                return raw[1:-1] if raw.startswith('"') else constants.get(raw.split(".")[-1], "?")
            name = "_".join(p for p in (value("Namespace"), value("Subsystem"), value("Name")) if p)
            copies = families[name][4] + 1 if name in families else 1
            families[name] = [m[1], rel, value("Subsystem"), value("Name"), copies]
            out = out[:m.start()] + " " * (end - m.start()) + out[end:]
        blanked[rel] = out
    uses = {}
    for rel, text in blanked.items():
        # What only registers a metric does not record it.
        text = re.sub(r"\.(?:Must)?(?:Unr|R)egister\([^\n]*\)", "", text)
        text = re.sub(r"\b\w*[cC]ollector\{[^}]*\}", "", text)
        for m in re.finditer(r"\b[A-Za-z]\w{3,}\b", text):
            uses.setdefault(m[0], []).append((rel, m.start()))
        blanked[rel] = text
    result = {}
    for name, (var, rel, subsystem, short, copies) in families.items():
        if not rel.startswith(SERVER):
            continue
        sites = {site for site in record_sites(var, os.path.dirname(rel), blanked, uses, set())
                 if site.startswith(SERVER) and not site.startswith("pkg/metrics/")}
        if sites:
            result[name] = (var, subsystem, short, sorted(sites), copies)
    return result


def record_sites(var, package, files, uses, seen):
    """Where `var` is recorded, following variables derived from it."""
    if (var, package) in seen:
        return set()
    seen.add((var, package))
    sites = set()
    for rel, at in uses.get(var, ()):
        text = files[rel]
        qualified = text[at - 1:at] == "."
        if not qualified and os.path.dirname(rel) != package:
            continue
        line_start = text.rfind("\n", 0, at) + 1
        line = text[line_start:text.find("\n", at)]
        derived = re.match(r"\s*(?:var\s+)?(\w+)\s*(?:prometheus\.\w+\s*)?=\s*[\w.]*\b" + var + r"\b", line)
        if re.match(r"\s*(?:var\s+)?" + var + r"\s+[*\w.\[\]]+\s*$", line):
            continue
        if derived and derived[1] != var and derived[1][0].isupper() and re.search(r"With|Curry|\b" + var + r"\s*$", line):
            sites |= record_sites(derived[1], os.path.dirname(rel), files, uses, seen)
            continue
        # A helper of the metrics package records where it is called.
        if rel.startswith("pkg/metrics/"):
            function = None
            for function in re.finditer(r"(?m)^func (\w+)\(", text[:at]):
                pass
            if function and not re.match(r"[Ii]nit|Register|Toggle|Reset", function[1]):
                sites |= record_sites(function[1], os.path.dirname(rel), files, uses, seen)
            continue
        sites.add(f"{rel}:{text.count(chr(10), 0, at) + 1}")
    return sites


TEST_MODULE = re.compile(r"\n#\[cfg\(test\)\]\n(?:#\[[^\n]*\n)*(?:pub(?:\([^)]*\))? )?mod \w+ \{.*?\n\}(?=\n|$)", re.S)
STATIC = re.compile(r"(?m)^(?:pub(?:\([^)]*\))? )?static ([A-Z][A-Z0-9_]*)\s*:[^=]*=")
SHAPE_ONLY = re.compile(r"\nfn (?:init_dashboard_series|histogram_definitions|family_catalog)\b|"
                        r"\npub(?:\([^)]*\))? fn (?:init_dashboard_series|histogram_definitions|family_catalog)\b")


# Creating or registering a series shows it, at 0; it records nothing.
SHOWN_ONLY = re.compile(
    r"LazyLock::force\([^)]*\)|\bBox::new\([\w:&*]*\.clone\(\)\)|\bregister\([^;{}]*?\);|"
    r"\blet _ =\s*[\w:]+\s*\.with_label_values\([^;]*?\]\s*\)\s*;|"
    r"(?m:^)\s*[\w:]+\s*\.with_label_values\([^;]*?\]\s*\)\s*;")


def rust_recorded(go):
    """The families of `go` Rust defines, those it records, and those defined more often than Go does."""
    # A Rust definition spells the full name, or the Name beside a subsystem.
    spelled = {}
    for family, (_, subsystem, short, _, _) in go.items():
        spelled.setdefault(family, []).append((family, None))
        spelled.setdefault(short, []).append((family, subsystem))

    def families(body, whole):
        for literal in re.findall(r'"([a-z][a-z0-9_]+)"', body):
            for family, subsystem in spelled.get(literal, ()):
                if subsystem is None or subsystem in whole:
                    yield family

    texts, defined, places = {}, {}, {}
    for d, _, files in os.walk(CRATES):
        if "/tests" in d or "/benches" in d or "/examples" in d:
            continue
        for name in files:
            if not name.endswith(".rs") or name == "tests.rs" or name.startswith("tests_") or name.endswith("_tests.rs"):
                continue
            path = os.path.join(d, name)
            text = TEST_MODULE.sub("\n", read(path))
            texts[os.path.relpath(path, CRATES)] = re.sub(r"(?m)(^|\s)//[^\n]*", r"\1", text)
    parents = {}
    for rel, text in texts.items():
        while (m := SHAPE_ONLY.search(text)):
            text = text[:m.start()] + "\n" + text[closing(text, text.index("{", m.start()), "{}"):]
        statics = list(STATIC.finditer(text))
        out = text
        for m in statics:
            end = text.find(";\n", m.end())
            # A LazyLock body holds statements: the item ends at column 0.
            block = re.search(r"\n\}\);\n|;\n(?=\S|\n|\Z)", text[m.end():])
            end = m.end() + (block.end() if block else 0)
            body = text[m.end():end]
            for family in families(body, text):
                defined.setdefault(family, set()).add(m[1])
                if "Opts" in body or "::new(" in body:
                    places.setdefault(family, []).append(f"{rel}:{m[1]}")
            for word in re.findall(r"\b[A-Z][A-Z0-9_]{2,}\b", body):
                if word != m[1]:
                    parents.setdefault(word, set()).add(m[1])
            out = out[:m.start()] + " " * (end - m.start()) + out[end:]
        # A family built where it is recorded, without a static.
        for literal in re.findall(r"Opts::new\(\s*(\"[a-z0-9_]+\")", out):
            for family in families(literal, text):
                defined.setdefault(family, set())
        texts[rel] = out
    used = set()
    for text in texts.values():
        text = re.sub(r"(?m)^\s*(?:pub(?:\([^)]*\))? )?use [^;]*;", "", text)
        text = SHOWN_ONLY.sub("", text)
        used.update(re.findall(r"\b[A-Z][A-Z0-9_]{2,}\b", text))

    def live(static, seen):
        if static in used:
            return True
        seen.add(static)
        return any(live(child, seen) for child in parents.get(static, ()) if child not in seen)

    recorded = {name for name, statics in defined.items() if not statics or any(live(s, set()) for s in statics)}
    return set(defined), recorded, {name: at for name, at in places.items() if len(at) > go[name][4]}


def main():
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    root = os.path.abspath(sys.argv[1])
    mode = sys.argv[2] if len(sys.argv) > 2 else "--check"
    go = go_families(root)
    defined, recorded, twice = rust_recorded(go)
    gaps = {name: ("unrecorded" if name in defined else "undefined") for name in go if name not in recorded}
    baseline = {}
    if os.path.exists(BASELINE):
        for line in read(BASELINE).splitlines(True):
            if line.strip() and not line.startswith("#"):
                kind, name, reason = line.rstrip("\n").split("\t")
                baseline[name] = (kind, reason)
    if mode == "--list":
        for name in sorted(gaps):
            var, _, _, sites, _ = go[name]
            mark = "accepted" if name in baseline else "NEW"
            print(f"{mark}\t{gaps[name]}\t{name}\t{var}\t{len(sites)}\t{' '.join(sites[:3])}")
        print(f"{len(go)} recorded by Go, {len(gaps)} not by Rust")
        return
    new = sorted(set(gaps) - set(baseline))
    gone = sorted(set(baseline) - set(gaps))
    if mode == "--update":
        if new:
            sys.exit("the list only shrinks; record these metrics, or add them with a reason:\n" + "\n".join(new))
        with open(BASELINE, "w") as out:
            out.write("# Metrics Go records and Rust does not: kind, family, reason. Only shrinks.\n")
            for name in sorted(gaps):
                out.write(f"{gaps[name]}\t{name}\t{baseline[name][1]}\n")
        print(f"{len(gaps)} accepted gaps")
        return
    for name in new:
        var, _, _, sites, _ = go[name]
        print(f"{name} ({var}) is {gaps[name]} in Rust; Go records it at {sites[0]}")
    for name in gone:
        print(f"{name} is recorded now: run --update")
    for name, places in sorted(twice.items()):
        print(f"{name} is defined twice: {' '.join(places)}")
    if new or gone or twice:
        sys.exit(1)
    print(f"ok: {len(go)} metrics, {len(gaps)} accepted gaps")


if __name__ == "__main__":
    main()

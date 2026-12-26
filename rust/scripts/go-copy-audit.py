#!/usr/bin/env python3
"""Find one implementation written more than once.

    go-copy-audit.py GO_MASTER_TREE             fail on a new copy, or on a
                                                known one that grew
    go-copy-audit.py GO_MASTER_TREE --update    accept removed copies (refuses
                                                anything worse or new)
    go-copy-audit.py GO_MASTER_TREE --accept KIND KEY REASON
                                                accept one copy, with a reason
    go-copy-audit.py GO_MASTER_TREE --list [N]  the N worst of each kind
    go-copy-audit.py GO_MASTER_TREE --adopt     after the audit itself learned
                                                to find more: write everything
                                                it finds as the baseline

go-shape-audit.py finds a Go function ported twice under its own name. A copy
rarely keeps the name or cites Go, so this looks at the code itself:

code    two functions, or two constant tables, share a run of code: 40 tokens
        or more in two crates, 100 or more in one. Variable names do not
        count; the names of functions, fields and types, and the literals, do.
same    two functions of 30 tokens or more are the same code once every name,
        type and text is made equal: a copy whose helpers, types and messages
        were renamed. Method names, macros, numbers and keywords still count.
near    most of a small function (70% of 30 to 300 tokens) is found in another
        in runs of 12 tokens or more: a copy that was edited, or two small
        helpers in one crate.
tiny    the whole body of a function of 15 to 39 tokens is written again in
        another crate: helpers such as `null_default`.
type    two structs have the same five or more field names: one record
        declared twice. Go's own repeated type names are allowed.
name    more crates define a free function of this name (two words or more)
        than Go packages do: helpers such as `datum_u64`.
text    more crates contain this message (four words or more, or 40
        characters) than Go files do: a check, an error or a statement written
        again. Texts of `expect` and of assertions do not count.
std     a crate writes a function of Go's standard library again: an error text
        of `strconv`, `net/url`, `encoding/hex` and the like, or their digit
        tables, outside the crate that ports it (`STD`).
idle    the port of a Go function, by its name or by the first words of its
        comment ("Go `X`:"), that no product code mentions. Either another
        function does X's work on the live path, and the tests of the port say
        nothing about it, or X's caller was never ported. `--list` names the
        live functions that cite X. A function Go itself only tests is allowed.

scripts/tests/test_go_copy_audit.py plants a copy for each kind.

The fix is to call one of them: move it to the lowest crate both can use. Go's
own copies are the reason to `--accept` one. The baseline is
docs/parity/go-copy.tsv: kind, key, size, reason. It may only shrink.
"""
import collections
import importlib.util
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
SPEC = importlib.util.spec_from_file_location("go_shape_audit", os.path.join(HERE, "go-shape-audit.py"))
shape = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(shape)

ROOT = os.path.dirname(HERE)
CRATES = os.path.join(ROOT, "crates")
BASELINE = os.path.join(ROOT, "docs/parity/go-copy.tsv")
KINDS = ("code", "same", "near", "tiny", "type", "name", "text", "std", "idle")
RUN, RUN_IN_ONE_CRATE, RUN_NAMES = 40, 100, 8
# `same`: the smallest body, and how many method names, macros and numbers it needs.
SAME_FLOOR, SAME_MARKS = 30, 4
# `near`: the run, its names, the body sizes, the share of the smaller body and
# the names in all of it.
NEAR_RUN, NEAR_NAMES, NEAR_FLOOR, NEAR_CEILING, NEAR_SHARE = 12, 2, 30, 300, 0.7
NEAR_NAMES_IN_ALL = 9
# `tiny`: the smallest body and the different names in it.
TINY_FLOOR, TINY_NAMES = 15, 3
TYPE_FIELDS = 5
LONG_TEXT = 40
# A run found in more functions than this is a language idiom.
IDIOM = 12
# A table's row is mostly punctuation: a run of rows holds fewer names.
TABLE_NAMES = 4
NAME_FLOOR = 12
# `idle`: the smallest function; a shorter one is an accessor.
IDLE_LINES = 4
SLACK = 1.05

TOKEN = re.compile(
    r'//[^\n]*|/\*.*?\*/|(?P<text>b?r(?P<h>#*)".*?"(?P=h)|b?"(?:\\.|[^"\\])*")'
    r'|b?\'(?:\\(?:x[0-9a-fA-F]{2}|u\{[^}]*\}|.)|[^\'\\\n])\'|(?P<life>\'\w+)|\d[\w.]*'
    r'|(?P<word>(?:[A-Za-z_]\w*\s*::\s*)*[A-Za-z_]\w*!?)|\S', re.S)
KEYWORDS = set("fn let mut if else match for while loop return in as ref move async await unsafe break "
               "continue impl dyn where true false".split())
UNSEEN = {"expect", "expect_err", "unreachable!", "panic!", "todo!", "assert!", "assert_eq!", "assert_ne!",
          "debug_assert!", "debug_assert_eq!"}
PLACE = re.compile(r'\{[^{}]*\}|%[-+#.\d*]*[a-zA-Z]')
VARIABLE = "_"
# `std`: what gives a Go standard library function away, and the crate that ports it.
STD = (
    ("strconv errors", re.compile(r'strconv\.\w+: parsing'), "tidb-go-strconv"),
    ("strconv.ParseBool", re.compile(r'"1"\s*\|\s*"t"'), "tidb-go-strconv"),
    ("net/url errors", re.compile(r'invalid URL escape|invalid semicolon separator'), "tidb-go-url"),
    ("time.ParseDuration", re.compile(r'time: (?:invalid duration|missing unit|unknown unit)'), "tidb-config-configtypes"),
    ("encoding/hex", re.compile(r"encoding/hex: |b'a'\s*\.\.=\s*b'f'\s*=>"), "tidb-goruntime"),
    ("encoding/base64", re.compile(r'illegal base64 data|general_purpose::STANDARD\b'), "tidb-goruntime"),
    ("encoding/json null", re.compile(r'Option(?:::<\w+>)?::deserialize\(deserializer\)\??\.(?:unwrap_or_default|map\(Option::unwrap_or_default)'),
     "tidb-goruntime"),
    ("encoding/json scanner", re.compile(r'unexpected end of JSON input|invalid character .* looking for'), "tidb-model"),
)


def message(literal):
    """The longest fixed piece of a text, or None if it says too little."""
    text = literal[literal.index('"') + 1:literal.rindex('"')]
    text = re.sub(r'\\\n\s*', '', text)
    piece = max(PLACE.split(text), key=len).strip(" :,.'\"\t").replace('\\n', ' ')
    return piece if len(piece.split()) >= 4 and len(piece) >= 18 or len(piece) >= LONG_TEXT else None


def tokens(body):
    """The body's tokens with variables made equal, the same with every name,
    type and text made equal, and its messages."""
    found = [m for m in TOKEN.finditer(body) if not m.group(0).startswith(("//", "/*")) and not m.group("life")]
    out, plain, messages = [], [], set()
    for i, m in enumerate(found):
        token = bare = m.group(0)
        if m.group("text"):
            bare = '""'
            if not UNSEEN & {found[j].group(0) for j in range(max(i - 2, 0), i)}:
                messages.add(message(token))
        elif m.group("word"):
            path = re.split(r'\s*::\s*', token)
            following = found[i + 1].group(0) if i + 1 < len(found) else ''
            method = i and found[i - 1].group(0) == '.'
            if len(path) > 1:
                token = "::".join(path[-2:])
                bare = "f" if following == '(' else "T" if path[-1][0].isupper() else VARIABLE
            elif token in KEYWORDS or token.endswith('!') or method:
                pass
            elif token[0].isupper():
                bare = "T"
            elif following == '(':
                bare = "f"
            else:
                token = bare = VARIABLE
        out.append(token)
        plain.append(bare)
    return out, plain, messages - {None}


def go_side(tree):
    """Name -> packages and message -> files, of Go's product code."""
    packages, texts = collections.defaultdict(set), collections.defaultdict(set)
    for part in ("pkg", "br", "cmd", "lightning", "dumpling"):
        for path in shape.files(os.path.join(tree, part), ".go", {"testdata"}):
            if path.endswith("_test.go"):
                continue
            text = shape.read(path)
            for m in shape.GO_TOKEN.finditer(text):
                if m.group(0)[0] in '"`':
                    texts[message('"' + m.group(0)[1:-1] + '"')].add(path)
            for m in shape.GO_FN.finditer(shape.blank(text, shape.GO_TOKEN)):
                packages[m.group(1).lower()].add(os.path.dirname(path))
    return packages, texts


def shared_runs(functions, run=RUN, names=RUN_NAMES, in_all=0):
    """(function, function) -> tokens they share in runs of `run` or more,
    each with `names` different names and all with `in_all`."""
    RUN, RUN_NAMES = run, names
    ids = {}
    bodies = [[ids.setdefault(t, len(ids)) for t in body] for _, _, body in functions]
    naming = {i for t, i in ids.items() if t not in KEYWORDS and t != VARIABLE and (t[0].isalpha() or '"' in t)}
    modulus, base = (1 << 61) - 1, 1000003
    top = pow(base, RUN, modulus)
    places = collections.defaultdict(list)
    for which, body in enumerate(bodies):
        value = 0
        for i, token in enumerate(body):
            value = (value * base + token + 1) % modulus
            if i >= RUN:
                value = (value - (body[i - RUN] + 1) * top) % modulus
            if i >= RUN - 1:
                places[value].append((which, i - RUN + 1))
    shared = collections.defaultdict(set)
    for at in places.values():
        if not 2 <= len(at) <= IDIOM:
            continue
        which, start = at[0]
        if len(naming.intersection(bodies[which][start:start + RUN])) < RUN_NAMES:
            continue
        for i, (left, offset) in enumerate(at):
            for right, _ in at[i + 1:]:
                if left != right:
                    shared[left, right].update(range(offset, offset + RUN))
    return {(left, right): len(covered) for (left, right), covered in shared.items()
            if not in_all or len(naming.intersection(bodies[left][at] for at in covered)) >= in_all}


TABLE = re.compile(r'^[ \t]*(?:pub(?:\([^)]*\))?\s+)?(?:const|static)\s+(?:mut\s+)?(\w+)\s*:[^=;{]*=', re.M)
STRUCT = re.compile(r'^[ \t]*(?:pub(?:\([^)]*\))?\s+)?struct\s+(\w+)[^;{(]*\{', re.M)
FIELD = re.compile(r'^\s*(?:pub(?:\([^)]*\))?\s+)?(\w+)\s*:', re.M)
GO_TYPE = re.compile(r'^type\s+(\w+)\s+struct\b', re.M)


def product_sources():
    """(path, text, code) of product files; `code` has comments, literals and
    tests blanked."""
    sources, tests = [], []
    for path in shape.files(CRATES, ".rs", {"target", "tests", "benches", "generated", "examples"}):
        base = os.path.basename(path)
        if "test" in base or "generated" in base:
            continue
        text = shape.read(path)
        tests += shape.test_modules(text, path)
        sources.append((path, text))
    for path, text in sources:
        if not path.startswith(tuple(tests)):
            yield os.path.relpath(path, CRATES), text, shape.without_tests(shape.blank(text, shape.RUST_TOKEN))


def standard_library():
    """(function, crate) -> its places outside the crate that ports it."""
    places = collections.defaultdict(list)
    for path, text, code in product_sources():
        crate = path.split(os.sep)[0]
        lines, live = text.splitlines(), code.splitlines()
        for name, mark, home in STD:
            if crate == home or not mark.search(text):
                continue
            for number, line in enumerate(lines):
                if live[number].strip() and mark.search(line.split('// ')[0]):
                    places[name, crate].append(f"{path}:{number + 1}")
    return places


def tables_and_structs(inside_functions):
    """The constant tables outside functions as (name, place, tokens), and the
    structs as (name, place, field names)."""
    tables, structs = [], []
    for path, text, code in product_sources():
        crate = path.split(os.sep)[0]
        place = lambda start: f"{path}:{text.count(chr(10), 0, start) + 1}"
        for m in TABLE.finditer(code):
            if any(start < m.start() < end for start, end in inside_functions[path]):
                continue
            end, depth = m.end(), 0
            while end < len(code) and (depth or code[end] != ';'):
                depth += code[end] in "([{"
                depth -= code[end] in ")]}"
                end += 1
            body = tokens(text[m.end():end])[0]
            if len(body) >= RUN:
                tables.append((f"{crate}::{m.group(1)}", place(m.start()), body))
        for m in STRUCT.finditer(code):
            inside, depth, fields = code[m.end():shape.close(code, m.end() - 1) - 1], 0, []
            # Only the struct's own fields: a field's type may hold braces.
            for line in inside.split('\n'):
                if not depth and (field := FIELD.match(line)):
                    fields.append(field.group(1))
                depth += sum(line.count(c) for c in "([{<") - sum(line.count(c) for c in ")]}>")
            if len(fields) >= TYPE_FIELDS:
                structs.append((f"{crate}::{m.group(1)}", place(m.start()), tuple(sorted(fields))))
    return tables, structs


def go_types(tree):
    """Lowercase struct name -> the Go packages that declare it."""
    packages = collections.defaultdict(set)
    for part in ("pkg", "br", "cmd", "lightning", "dumpling"):
        for path in shape.files(os.path.join(tree, part), ".go", {"testdata"}):
            if not path.endswith("_test.go"):
                for m in GO_TYPE.finditer(shape.blank(shape.read(path), shape.GO_TOKEN)):
                    packages[m.group(1).lower()].add(os.path.dirname(path))
    return packages


TRAIT_IMPL = re.compile(r'^[ \t]*(?:unsafe\s+)?impl\b[^{};]*\bfor\b[^{};]*\{', re.M)
SERDE = re.compile(r'#\[(?:serde|cfg_attr)\([^\]]*\]')


def called_in_go(tree):
    """Lowercase names of the Go functions Go's product code mentions."""
    defined, mentions = collections.Counter(), collections.Counter()
    for part in ("pkg", "br", "cmd", "lightning", "dumpling"):
        for path in shape.files(os.path.join(tree, part), ".go", {"testdata", "tests"}):
            if not path.endswith("_test.go"):
                code = shape.blank(shape.read(path), shape.GO_TOKEN)
                defined.update(m.group(1) for m in shape.GO_FN.finditer(code))
                mentions.update(re.findall(r'[A-Za-z_]\w*', code))
    return {name.lower() for name, count in defined.items() if mentions[name] > count}


STATEMENT = re.compile(r';|\b(?:let|if|for|while|loop|match)\b')
CALL = re.compile(r'\b([a-z]\w*_\w+)(?:::<[^()]*>)?\(')


def forwards(code, start, end, mentions, defined):
    """Whether the function is one call of a function product code also uses:
    it holds no second implementation."""
    body = code[code.index('{', start) + 1:end - 1]
    return not STATEMENT.search(body) and any(
        name in defined and mentions[name] > 1 for name in CALL.findall(body))


def idle_ports(tree):
    """(function, place, code lines, live functions that cite the same Go
    function) of the ports no product code mentions, but for those that only
    forward to code it does."""
    go, mentions, inside = called_in_go(tree), collections.Counter(), {}
    for path, text, code in product_sources():
        inside[path] = [(m.start(), shape.close(code, m.end() - 1)) for m in TRAIT_IMPL.finditer(code)]
        body = re.sub(r'\buse\s+[^;]*;|\bfn\s+\w+', ' ', code)
        mentions.update(re.findall(r'\b[a-z_]\w*', body))
        for m in SERDE.finditer(text):
            mentions.update(re.findall(r'\w+', m.group(0)))
    ports, citing = [], collections.defaultdict(list)
    functions = list(shape.product_functions(CRATES))
    defined = {name for _, _, _, _, name, _, _ in functions}
    for path, text, code, start, name, _, end in functions:
        doc = shape.doc_start(text, start)
        claim = shape.CLAIM.match(text, doc)
        flat, claimed = name.replace('_', '').lower(), claim.group(1).lower() if claim else None
        lines = shape.code_lines(code, start, end)
        place = f"{path}:{text.count(chr(10), 0, start) + 1}"
        if mentions[name]:
            for cited in {flat, claimed} | {c.group(2).lower() for c in shape.CITE.finditer(text, doc, start)}:
                citing[cited].append(f"{place}:{name}")
        elif lines >= IDLE_LINES and name != "main" and "no_mangle" not in text[doc:start] \
                and not forwards(code, start, end, mentions, defined):
            source = claimed if claimed in go else flat if flat in go else None
            if source and not any(first < start < last for first, last in inside[path]):
                ports.append((f"{path.split(os.sep)[0]}::{name}", place, lines, source))
    return [(name, place, lines, citing[source]) for name, place, lines, source in ports]


def pair(one, two, here="", there=""):
    """The key of two copies; same-named ones of a crate add their files."""
    if one == two and here:
        one, two = (f"{name}@{os.path.basename(place.split(':')[0])}" for name, place in ((one, here), (two, there)))
    return " ".join(sorted((one, two)))


def copies(tree):
    """(kind, key) -> (size, where)."""
    spans = collections.defaultdict(list)
    functions, plains, names, texts = [], [], collections.defaultdict(dict), collections.defaultdict(dict)
    for path, text, code, start, name, brace, end in shape.product_functions(CRATES):
        body, plain, messages = tokens(text[brace:end])
        spans[path].append((brace, end))
        crate = path.split(os.sep)[0]
        place = f"{path}:{text.count(chr(10), 0, start) + 1}"
        functions.append((f"{crate}::{name}", place, body))
        plains.append(plain)
        if '_' in name and len(body) >= NAME_FLOOR and not code[code.rfind('\n', 0, start) + 1:start + 1][:1].isspace():
            names[name].setdefault(crate, place)
        for each in messages:
            texts[each].setdefault(crate, place)
    tables, structs = tables_and_structs(spans)
    packages, go_texts = go_side(tree)
    found = {}
    everything = functions + tables
    runs = shared_runs(everything)
    for (left, right), size in shared_runs(tables, RUN, TABLE_NAMES).items():
        if tables[left][0].split("::")[0] != tables[right][0].split("::")[0]:
            runs[len(functions) + left, len(functions) + right] = size
    for (left, right), size in runs.items():
        (one, here, _), (two, there, _) = everything[left], everything[right]
        if size < RUN_IN_ONE_CRATE and one.split("::")[0] == two.split("::")[0]:
            continue
        key = "code", pair(one, two)
        found[key] = max(found.get(key, (0, "")), (size, f"{here} {there}"))

    # The same code under other names.
    alike = collections.defaultdict(list)
    for which, plain in enumerate(plains):
        marks = {t for t in plain if t not in KEYWORDS and t not in (VARIABLE, "T", "f", '""') and (t[0].isalnum() or t[0] == '_')}
        if len(plain) >= SAME_FLOOR and len(marks) >= SAME_MARKS:
            alike[hash(tuple(plain))].append(which)
    for group in alike.values():
        if not 2 <= len(group) <= IDIOM:
            continue
        for i, left in enumerate(group):
            for right in group[i + 1:]:
                (one, here, body), (two, there, _) = functions[left], functions[right]
                if ("code", pair(one, two)) not in found:
                    key = "same", pair(one, two, here, there)
                    found[key] = max(found.get(key, (0, "")), (len(body), f"{here} {there}"))

    # A small helper written again in another crate.
    helpers = collections.defaultdict(list)
    for name, place, body in functions:
        if TINY_FLOOR <= len(body) < RUN:
            if len({t for t in body if t not in KEYWORDS and t != VARIABLE and (t[0].isalpha() or '"' in t)}) >= TINY_NAMES:
                helpers[tuple(body)].append((name, place))
    for body, group in helpers.items():
        if not 2 <= len(group) <= IDIOM:
            continue
        for i, (one, here) in enumerate(group):
            for two, there in group[i + 1:]:
                if one.split("::")[0] != two.split("::")[0] and ("same", pair(one, two)) not in found:
                    found["tiny", pair(one, two)] = len(body), f"{here} {there}"

    # Most of a small function, found in another.
    small = [f for f in functions if NEAR_FLOOR <= len(f[2]) <= NEAR_CEILING]
    for (left, right), size in shared_runs(small, NEAR_RUN, NEAR_NAMES, NEAR_NAMES_IN_ALL).items():
        (one, here, body), (two, there, other) = small[left], small[right]
        if one == two or size < NEAR_SHARE * min(len(body), len(other)):
            continue
        key = pair(one, two)
        if not any((kind, key) in found for kind in ("code", "same", "tiny")):
            found["near", key] = max(found.get(("near", key), (0, "")), (size, f"{here} {there}"))

    # One record declared twice.
    declared, records = go_types(tree), collections.defaultdict(list)
    for name, place, fields in structs:
        records[fields].append((name, place))
    for fields, group in records.items():
        if not 2 <= len(group) <= IDIOM:
            continue
        for i, (one, here) in enumerate(group):
            for two, there in group[i + 1:]:
                go_copies = min(len(declared.get(each.split("::")[1].lower(), ())) for each in (one, two))
                if one != two and go_copies < 2:
                    found["type", pair(one, two)] = len(fields), f"{here} {there}"

    for (name, crate), places in standard_library().items():
        found["std", f"{name} {crate}"] = len(places), " ".join(places)

    for name, place, lines, live in idle_ports(tree):
        where = f"{place} live: {' '.join(live[:3]) or 'none'}"
        found["idle", name] = max(found.get(("idle", name), (0, "")), (lines, where))

    for kind, seen, allowed in (
        ("name", names, lambda name: len(packages.get(name.replace('_', '').lower(), ()))),
        ("text", texts, lambda text: len(go_texts.get(text, ()))),
    ):
        for key, crates in seen.items():
            if len(crates) > max(allowed(key), 1):
                found[kind, key.replace('\t', ' ')] = len(crates), " ".join(sorted(crates.values()))
    return found


def load():
    if not os.path.exists(BASELINE):
        return {}
    rows = [line.split('\t') for line in shape.read(BASELINE).splitlines() if line and not line.startswith('#')]
    return {(row[0], row[1]): (int(row[2]), row[3] if len(row) > 3 else "") for row in rows}


def store(baseline):
    with open(BASELINE, "w", encoding="utf-8") as handle:
        handle.write("# go-copy-audit.py's known copies: kind, key, size, reason. It may only shrink.\n")
        for (kind, key), (size, reason) in sorted(baseline.items()):
            handle.write(f"{kind}\t{key}\t{size}\t{reason}".rstrip('\t') + '\n')


def main():
    if len(sys.argv) < 2 or sys.argv[1].startswith('--'):
        sys.exit(__doc__)
    tree, *rest = sys.argv[1:]
    option = rest[0] if rest else None
    found, baseline = copies(tree), load()
    if option == "--list":
        limit = int(rest[1]) if len(rest) > 1 else 20
        for kind in KINDS:
            rows = sorted(((size, key, where) for (k, key), (size, where) in found.items() if k == kind), reverse=True)
            print(f"== {kind}: {len(rows)}")
            for size, key, where in rows[:limit]:
                print(f"{size:6} {key}  ({where})")
        return
    if option == "--accept":
        if len(rest) != 4 or (rest[1], rest[2]) not in found or not rest[3].strip():
            sys.exit("go-copy-audit: --accept KIND KEY REASON, of a copy the audit reports")
        baseline[rest[1], rest[2]] = found[rest[1], rest[2]][0], rest[3].replace('\t', ' ')
        return store(baseline)
    if option == "--adopt":
        store({k: (size, baseline.get(k, (0, ""))[1]) for k, (size, _) in found.items()})
        return print(f"go-copy-audit: baseline written, {len(found)} entries, {sum(1 for k in found if k not in baseline)} new")
    first = not os.path.exists(BASELINE)
    worse = [(k, v) for k, v in sorted(found.items()) if v[0] > baseline.get(k, (0,))[0] * SLACK]
    if worse and not first:
        for (kind, key), (size, where) in worse:
            print(f"{kind}: {key}: {size}, baseline {baseline.get((kind, key), ('none',))[0]} ({where})")
        sys.exit("go-copy-audit: call the implementation that exists instead of writing it again; remove or call an idle port")
    if option == "--update":
        store({k: (min(size, baseline.get(k, (size,))[0]), baseline.get(k, (0, ""))[1]) for k, (size, _) in found.items()})
        print(f"go-copy-audit: baseline written, {len(found)} entries")
    elif first:
        sys.exit("go-copy-audit: no baseline; write it with --update")
    else:
        gone = sum(1 for k in baseline if k not in found)
        print(f"go-copy-audit: ok, {len(found)} known, {gone} gone since the baseline")


if __name__ == "__main__":
    main()

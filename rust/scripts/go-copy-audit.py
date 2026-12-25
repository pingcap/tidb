#!/usr/bin/env python3
"""Find one implementation written more than once.

    go-copy-audit.py GO_MASTER_TREE             fail on a new copy, or on a
                                                known one that grew
    go-copy-audit.py GO_MASTER_TREE --update    accept removed copies (refuses
                                                anything worse or new)
    go-copy-audit.py GO_MASTER_TREE --accept KIND KEY REASON
                                                accept one copy, with a reason
    go-copy-audit.py GO_MASTER_TREE --list [N]  the N worst of each kind

go-shape-audit.py finds a Go function ported twice under its own name. A copy
rarely keeps the name or cites Go, so this looks at the code itself:

code    two functions share a run of code: 40 tokens or more in two crates, 100
        or more in one. Variable names do not count; the names of functions,
        fields and types, and the literals, do.
name    more crates define a free function of this name (two words or more)
        than Go packages do: helpers such as `datum_u64`.
text    more crates contain this message (four words or more) than Go files do:
        a check or an error written again. Texts of `expect` and of assertions
        do not count.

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
KINDS = ("code", "name", "text")
RUN, RUN_IN_ONE_CRATE, RUN_NAMES = 40, 100, 8
# A run found in more functions than this is a language idiom.
IDIOM = 12
NAME_FLOOR = 12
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


def message(literal):
    """The longest fixed piece of a text, or None if it says too little."""
    text = literal[literal.index('"') + 1:literal.rindex('"')]
    text = re.sub(r'\\\n\s*', '', text)
    piece = max(PLACE.split(text), key=len).strip(" :,.'\"\t").replace('\\n', ' ')
    return piece if len(piece.split()) >= 4 and len(piece) >= 18 else None


def tokens(body):
    """The body's tokens with variables made equal, and its messages."""
    found = [m for m in TOKEN.finditer(body) if not m.group(0).startswith(("//", "/*")) and not m.group("life")]
    out, messages = [], set()
    for i, m in enumerate(found):
        token = m.group(0)
        if m.group("text"):
            if not UNSEEN & {found[j].group(0) for j in range(max(i - 2, 0), i)}:
                messages.add(message(token))
        elif m.group("word"):
            path = re.split(r'\s*::\s*', token)
            following = found[i + 1].group(0) if i + 1 < len(found) else ''
            if len(path) > 1:
                token = "::".join(path[-2:])
            elif not (token in KEYWORDS or token[0].isupper() or token.endswith('!') or following == '('
                      or i and found[i - 1].group(0) == '.'):
                token = VARIABLE
        out.append(token)
    return out, messages - {None}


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


def shared_runs(functions):
    """(function, function) -> tokens they share in runs of RUN or more."""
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
    return {pair: len(covered) for pair, covered in shared.items()}


def copies(tree):
    """(kind, key) -> (size, where)."""
    functions, names, texts = [], collections.defaultdict(dict), collections.defaultdict(dict)
    for path, text, code, start, name, brace, end in shape.product_functions(CRATES):
        body, messages = tokens(text[brace:end])
        crate = path.split(os.sep)[0]
        place = f"{path}:{text.count(chr(10), 0, start) + 1}"
        functions.append((f"{crate}::{name}", place, body))
        if '_' in name and len(body) >= NAME_FLOOR and not code[code.rfind('\n', 0, start) + 1:start + 1][:1].isspace():
            names[name].setdefault(crate, place)
        for each in messages:
            texts[each].setdefault(crate, place)
    packages, go_texts = go_side(tree)
    found = {}
    for (left, right), size in shared_runs(functions).items():
        (one, here, _), (two, there, _) = functions[left], functions[right]
        if size < RUN_IN_ONE_CRATE and one.split("::")[0] == two.split("::")[0]:
            continue
        key = "code", " ".join(sorted((one, two)))
        found[key] = max(found.get(key, (0, "")), (size, f"{here} {there}"))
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
    first = not os.path.exists(BASELINE)
    worse = [(k, v) for k, v in sorted(found.items()) if v[0] > baseline.get(k, (0,))[0] * SLACK]
    if worse and not first:
        for (kind, key), (size, where) in worse:
            print(f"{kind}: {key}: {size}, baseline {baseline.get((kind, key), ('none',))[0]} ({where})")
        sys.exit("go-copy-audit: call the implementation that exists instead of writing it again")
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

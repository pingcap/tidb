#!/usr/bin/env python3
"""Compare the Rust parser's answers with Go master's.

Usage: compare-parsers.py GO_MASTER_TREE [--seed N] [--random N] [--mutations N]

Both parsers answer the same statements (`parserdiff/main.go` and
`examples/parser_answers.rs`): the restored text or the error, and the
warnings. The statements are

- sentences made from Go's `parser.y`: every production, every production
  inside every other one, and random expansions of them,
- the string literals of the parser's own tests,
- the integration corpus and the parser topics with tokens dropped, doubled,
  swapped and replaced, and the same for the text of their hints.

Prints one example of each kind of difference and exits with 1 if there is any
beside the ones KNOWN lists.
"""
import argparse
import collections
import glob
import heapq
import os
import random
import re
import shutil
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
RUST = os.path.dirname(HERE)
SYNTAX = (
    "[parser:1064]You have an error in your SQL syntax; check the manual that corresponds to your "
    "TiDB version for the right syntax to use "
)

# Answers that differ on purpose: (what it is, statement, Go's answer, Rust's).
# An answer starts with A for accepted, S for a syntax error at a token, E for
# another error, R for a restore error of an accepted statement, X for a panic.
KNOWN = [
    ("Go cannot restore the statement it accepted", r"", r"^R ", r"^A "),
    ("Go's parser panics", r"", r"^X ", r""),
    # An LALR action that needs no lookahead runs before the next token is
    # seen, one that needs it after: two errors in one statement, either first.
    ("a second error in the statement, reported first by Go", r"", r"^[SE] ", r"^E "),
    ("a second error in the statement, reported first by Rust", r"", r"^E ", r"^S "),
    ("a U+FFFD in a name: Rust reads str, where invalid bytes are lost", "\ufffd", r"", r""),
    ("a NUL byte moves Go's column by one", "\0", r"^S ", r"^S "),
    ("unported: 558c417977, a parser on MATCH's column", r"(?i)fts_match_word\s*\(.*\bwith\b", r"", r""),
    ("unported: c767f6fd8c, storage class transitions", r"(?i)show\s+storage_class\s+transitions", r"", r"^S "),
    ("Go master's affinity table groups (7f17723035), newer than the pin", r"(?i)affinity\s+(table|group)|affinity_table_group", r"", r""),
    ("a misplaced hint: Go warns twice when it reads the hint ahead", r"/\*\+", r"^A .*(8066.*){2}", r"^A .*8066"),
    ("CALIBRATE's third option twice: Go compares an option with the first two", r"(?i)^calibrate", r"^A ", r"Dupliated"),
    ("SWITCH_GROUP without a name: Go cannot restore it", r"(?i)switch_group\s*\(\s*``", r"^A |^R ", r"^A "),
    ("CALL of a procedure named like a function with its own syntax: Go restores that syntax", r"(?i)^call [^(]*\b(weight_string|convert|extract|position|trim|adddate|subdate|date_add|date_sub)`?\s*\(", r"^[AR] ", r"^A "),
    ("a CTE named ``: Go drops the schema of every column without a table", r"(?i)^(batch|with|explain|trace|create|set|insert|replace)\b.*``\s*(\(|as)", r"^A ", r"^A "),
    ("a procedure variable's length above int64 beside a scale", r"(?i)create\s+procedure.*18446744073709551615", r"^A ", r"^A "),
    # The session warns instead (`decimal_literal_warnings`): the parser has no decimals.
    ("a decimal literal out of range: only Go's parser warns", r"\d{82}", r"^A .*Truncated incorrect DECIMAL", r"^A "),
]


def same_warnings(theirs, ours):
    """Whether two answers are one but for the order of their warnings."""
    theirs, ours = ([part.strip() for part in answer.split(" ## ")] for answer in (theirs, ours))
    return theirs[0] == ours[0] and sorted(theirs) == sorted(ours)


# ---- the two programs


def build_go(master, out):
    work = os.path.join(master, "zzparserdiff")
    shutil.copytree(os.path.join(HERE, "parserdiff"), work)
    try:
        subprocess.run(["go", "build", "-p", "12", "-o", out, "./zzparserdiff"], cwd=master, check=True)
    finally:
        shutil.rmtree(work)


def build_rust():
    build = ["cargo", "build", "--locked", "--profile", "gate", "-j12", "-p", "difftest", "--example", "parser_answers"]
    subprocess.run(build, cwd=RUST, check=True)
    target = os.environ.get("CARGO_TARGET_DIR", os.path.join(RUST, "target"))
    return os.path.join(target, "gate", "examples", "parser_answers")


def answers(program, statements):
    text = "".join(statement.encode().hex() + "\n" for statement in statements)
    done = subprocess.run([program], input=text.encode(), stdout=subprocess.PIPE, check=True)
    lines = done.stdout.decode().splitlines()
    assert len(lines) == len(statements), (program, len(lines), len(statements))
    return lines


def decode(statement, line):
    kind, *parts = line.split(" ")
    text = " ## ".join(bytes.fromhex(part).decode(errors="replace") for part in parts)
    # Go restores the WITH of a parenthesized query twice.
    previous = None
    while previous != text:
        previous, text = text, re.sub(r"(WITH (?:RECURSIVE )?`.*\)) \1(?= )", r"\1", text)
    text = text.replace(SYNTAX, "")
    near = re.fullmatch(r'line \d+ column \d+ near "(.*)" ', text, re.S)
    if kind == "E" and near and near[1].strip() in statement:
        kind = "S"
    return kind + " " + text


# ---- sentences of the grammar


def read_grammar(path):
    """Nonterminal -> alternatives, each a list of symbols; token -> spelling."""
    head, body = re.split(r"^%%$", open(path).read(), maxsplit=2, flags=re.M)[:2]
    spelling = dict(re.findall(r'^\t(\w+)\s+"([^"]+)"', head, re.M))
    symbol = re.compile(
        r"""\s+|//[^\n]*|/\*.*?\*/|"[^"]*"|'(?:\\.|[^'])'|%prec\s+(?:\w+|'.')|\w+|[:|{]""", re.S
    )
    code = re.compile(
        r"""//[^\n]*|/\*.*?\*/|"(?:\\.|[^"\\])*"|`[^`]*`|'(?:\\.|[^'\\])*'|[{}]|[^"'`/{}]+|/""", re.S
    )
    rules, at, current, last = {}, 0, None, None
    while at < len(body):
        token = symbol.match(body, at)[0]
        if token == "{":
            depth = 0
            while True:
                part = code.match(body, at)
                at = part.end()
                depth += {"{": 1, "}": -1}.get(part[0], 0)
                if depth == 0:
                    break
            continue
        at += len(token)
        if token.isspace() or token.startswith(("//", "/*", "%prec")):
            continue
        if token == ":":
            # The word before the colon begins this rule, not the one above.
            if current is not None:
                rules[current][-1].pop()
            current = last
            rules.setdefault(current, []).append([])
        elif token == "|":
            rules[current].append([])
        else:
            last = token
            if current is not None:
                rules[current][-1].append(token)
    return rules, spelling


SPELLINGS = {
    # Some of the names and strings the grammar's actions look at are here too.
    "identifier": ["a", "`b`", "x1"] * 4 + ["`a `", "``", "utf8mb4", "gbk", "utf8mb4_bin", "remain_logs", "`it's`", "`a``b`", "`a\\b`"],
    "stringLit": ["'s'", "'1'", '"d"', "''"] * 2
    + ["'y'", "'1h'", "'1d2h'", "'utf8mb4'", "'gbk'", "'utf8mb4_bin'", "'2024-01-02 03:04:05'", "'{\"a\": 1}'", "'+08:00'"]
    + ["'a\\\\b'", "'\\%'", "'it''s'", "'\\n'"],
    "intLit": ["1", "0", "7", "18446744073709551615"],
    "floatLit": ["1e2"],
    "decLit": ["1.5", "2."],
    "hexLit": ["x'31'", "0x32"] * 3 + ["0X1F", "x'1'", "0xff", "x''"],
    "bitLit": ["b'1'"] * 3 + ["b''", "0b11111111"],
    "singleAtIdentifier": ["@u", "@`v`"],
    "doubleAtIdentifier": ["@@v", "@@global.v", "@@session.x"],
    "underscoreCS": ["_utf8mb4", "_binary"],
    "invalid": ["\x01"],
    "not2": ["!"],
    "pipes": ["||"],
    "pipesAsOr": ["||"],
    "andand": ["&&"],
    "andnot": ["&^"],
    "asof": ["AS OF"],
    "memberof": ["MEMBER OF"],
    "toTimestamp": ["TO TIMESTAMP"],
    "toTSO": ["TO TSO"],
    "odbcDateType": ["d"],
    "odbcTimeType": ["t"],
    "odbcTimestampType": ["ts"],
    "optionallyEnclosedBy": ["OPTIONALLY ENCLOSED BY"],
    "hintComment": ["/*+ hash_join(t) */"],
    "yyEOF": [""],
}
NEVER = 10**9


class Grammar:
    def __init__(self, path, rng):
        self.rules, self.spelling = read_grammar(path)
        self.rng = rng
        self.size = {}
        changed = True
        while changed:
            changed = False
            for name, alternatives in self.rules.items():
                best = min(map(self.cost, alternatives))
                if best < self.size.get(name, NEVER):
                    self.size[name] = best
                    changed = True
        self.rules = {
            name: [alternative for alternative in alternatives if self.cost(alternative) < NEVER]
            for name, alternatives in self.rules.items()
        }
        self.shortest = {name: min(rule, key=self.cost) for name, rule in self.rules.items() if rule}

    def cost(self, symbols):
        return sum(self.size.get(s, NEVER) if s in self.rules else 1 for s in symbols)

    def expand(self, symbols):
        out = []
        for symbol in symbols:
            out += self.expand(self.shortest[symbol]) if symbol in self.rules else [symbol]
        return out

    def grow(self, symbols, depth):
        out = []
        for symbol in symbols:
            if symbol not in self.rules:
                out.append(symbol)
            elif depth <= 0:
                out += self.expand([symbol])
            else:
                grown = self.grow(self.rng.choice(self.rules[symbol]), depth - 1)
                out += grown if len(grown) < 60 else self.expand([symbol])
        return out

    def contexts(self):
        """The shortest text around each nonterminal in a statement."""
        around, heap, done = {"Statement": ([], [])}, [(0, "Statement")], []
        while heap:
            _, name = heapq.heappop(heap)
            if name in done:
                continue
            done.append(name)
            left, right = around[name]
            for alternative in self.rules[name]:
                for i, symbol in enumerate(alternative):
                    if symbol not in self.rules or symbol in done:
                        continue
                    sides = left + self.expand(alternative[:i]), self.expand(alternative[i + 1 :]) + right
                    length = len(sides[0]) + len(sides[1])
                    if symbol not in around or length < sum(map(len, around[symbol])):
                        around[symbol] = sides
                        heapq.heappush(heap, (length, symbol))
        return {name: around[name] for name in done}

    def sentences(self, randoms):
        found = {}
        for name, (left, right) in sorted(self.contexts().items()):
            for alternative in self.rules[name]:
                found[tuple(left + self.expand(alternative) + right)] = 1
                for i, symbol in enumerate(alternative):
                    if symbol not in self.rules:
                        continue
                    inner = self.rules[symbol]
                    if len(inner) > 30:
                        inner = self.rng.sample(inner, 8)
                    for choice in inner:
                        middle = alternative[:i] + choice + alternative[i + 1 :]
                        found[tuple(left + self.expand(middle) + right)] = 1
                for _ in range(randoms if len(self.rules[name]) < 60 else 0):
                    grown = self.grow(alternative, self.rng.randint(1, 5))
                    if len(grown) < 120:
                        found[tuple(left + grown + right)] = 1
        return list(found)

    def word(self, symbol):
        if symbol[0] in "'\"":
            return symbol[1:-1]
        if symbol in SPELLINGS:
            return self.rng.choice(SPELLINGS[symbol])
        if symbol in self.spelling:
            return self.spelling[symbol]
        assert symbol.startswith("builtin"), f"no spelling for the token {symbol}"
        name = re.sub(r"(?<=[a-z])(?=[A-Z])|(?<=FTS)(?=M)", "_", symbol[7:]).upper()
        return name.replace("CUR_", "CUR").replace("SYS_", "SYS")

    def text(self, sentence):
        text = " ".join(filter(None, map(self.word, sentence)))
        if self.rng.random() < 0.85:
            text = text.replace(" (", "(").replace(" . ", ".")
        return text


# ---- statements people wrote

TOKEN = re.compile(
    r"""/\*.*?\*/|--\s[^\n]*|`(?:[^`]|``)*`|'(?:[^'\\]|\\.|'')*'|"(?:[^"\\]|\\.|"")*"|@@?[A-Za-z_0-9.$]*"""
    r"""|[A-Za-z_][A-Za-z_0-9$]*|\d+(?:\.\d+)?(?:[eE][-+]?\d+)?|<=>|->>|->|:=|\|\||&&|<<|>>|<=|>=|<>|!=|\s+|.""",
    re.S,
)


def test_literals():
    """The string literals of the Rust parser's tests."""
    escapes = {"n": "\n", "t": "\t", "r": "\r", "0": "\0", "\\": "\\", '"': '"', "'": "'"}

    def unescape(match):
        escape = match[1]
        if escape[0] == "\n":
            return ""
        if escape[0] in "xu" and len(escape) > 1:
            return chr(int(escape.strip("xu{}"), 16))
        return escapes[escape]

    literal = re.compile(
        r"""//[^\n]*|/\*.*?\*/|r(#*)"(.*?)"\1|"((?:[^"\\]|\\.)*)"|'(?:[^'\\]|\\.[^']*)'""", re.S
    )
    crate = os.path.join(RUST, "crates", "tidb-parser")
    found = {}
    files = glob.glob(os.path.join(crate, "src/tests/*.rs")) + glob.glob(os.path.join(crate, "tests/*.rs"))
    for path in sorted(files):
        for match in literal.finditer(open(path).read()):
            text = match[2]
            if match[3] is not None:
                text = re.sub(r"\\(\n\s*|x[0-9a-fA-F]{2}|u\{[0-9a-fA-F]+\}|.)", unescape, match[3])
            if text and (" " in text.strip() or len(text) > 3):
                found[text] = 1
    return list(found)


def corpus():
    """One statement of each shape in the corpus and the parser topics."""
    shapes = {}
    unescape = {"n": "\n", "t": "\t", "r": "\r", "\\": "\\"}
    table = os.path.join(HERE, "corpus", "coverage", "integration_parser_golden.tsv")
    for line in open(table, newline="").read().split("\n")[1:]:
        columns = line.split("\t")
        if len(columns) > 6 and columns[6] == "accepted" and len(columns[5]) < 600:
            shape = re.sub(r"\d+|'[^']*'|\"[^\"]*\"|`[^`]*`|\s+", "#", columns[5].lower())
            text = re.sub(r"\\(.)", lambda m: unescape.get(m[1], m[0]), columns[5])
            shapes.setdefault(shape, text)
    for path in sorted(glob.glob(os.path.join(HERE, "corpus", "parser", "*.txt"))):
        if ".golden." in path:
            continue
        for line in open(path, newline=""):
            if line.strip() and not line.startswith("##") and len(line) < 600:
                shapes.setdefault(line.lower(), line.rstrip("\n"))
    return list(shapes.values())


def mutate(tokens, others, words, rng):
    """`tokens` with one edit; `words` are single tokens, `others` token lists."""
    tokens, at = list(tokens), rng.randrange(len(tokens))
    edit = rng.randrange(8)
    if edit == 0:
        del tokens[at]
    elif edit == 1:
        tokens.insert(at, tokens[at])
    elif edit == 2:
        tokens[at : at + 2] = reversed(tokens[at : at + 2])
    elif edit == 3:
        tokens[at] = rng.choice(words)
    elif edit == 4:
        tokens.insert(at, rng.choice(words))
    elif edit == 5:
        del tokens[at + 1 :]
    else:
        other = rng.choice(others)
        start = rng.randrange(len(other))
        if edit == 6:
            tokens[at:] = other[start:]
        else:
            tokens[at:at] = other[start : start + rng.randint(1, 4)]
    return tokens


def vocabulary(token_lists):
    counts = collections.Counter(token for tokens in token_lists for token in tokens)
    return sorted(token for token, count in counts.items() if count > 1 and len(token) < 40)


def mutated_corpus(statements, mutations, rng):
    split = [[token for token in TOKEN.findall(text) if not token.isspace()] for text in statements]
    split = [tokens for tokens in split if 1 < len(tokens) < 140]
    words = vocabulary(split)
    for tokens in split:
        for _ in range(mutations):
            yield " ".join(mutate(tokens, split, words, rng))
    hints = {text for tokens in split for text in tokens if text.startswith("/*+")}
    split = [TOKEN.findall(text[3:-2].strip()) for text in sorted(hints)]
    split = [[token for token in tokens if not token.isspace()] for tokens in split]
    split = [tokens for tokens in split if tokens]
    words = vocabulary(split) + ["PARTITION", "@q", "@", "1.5", "99999999999999999999", '"x"', "`a", "1e", "\n"]
    for tokens in split:
        for _ in range(8 * mutations):
            yield f"select /*+ {' '.join(mutate(tokens, split, words, rng))} */ 1"


# ---- the comparison


def record(go):
    """Go's answers to the statements `tests/parser_answers.rs` asks Rust."""
    corpus = os.path.join(HERE, "corpus")
    with open(os.path.join(corpus, "answers.sql")) as file:
        statements = file.read().splitlines()
    with open(os.path.join(corpus, "answers.golden.txt"), "w") as file:
        for line in answers(go, statements):
            kind, *texts = line.split(" ")
            text = " ## ".join(bytes.fromhex(text).decode() for text in texts)
            file.write(kind + " " + text.replace(SYNTAX, "").replace("\n", "\\n") + "\n")


def main():
    options = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    options.add_argument("master", help="a checkout of Go master")
    options.add_argument("--seed", type=int, default=1)
    options.add_argument("--random", type=int, default=2, help="random expansions of each production")
    options.add_argument("--mutations", type=int, default=2, help="mutations of each statement")
    options.add_argument("--limit", type=int, default=40, help="examples to print")
    options.add_argument("--record", action="store_true", help="only rewrite corpus/answers.golden.txt")
    args = options.parse_args()
    rng = random.Random(args.seed)
    master = os.path.abspath(args.master)

    go = os.path.join(RUST, "target", "parserdiff-go")
    os.makedirs(os.path.dirname(go), exist_ok=True)
    build_go(master, go)
    if args.record:
        return record(go)
    rust = build_rust()

    grammar = Grammar(os.path.join(master, "pkg", "parser", "parser.y"), rng)
    sentences = grammar.sentences(args.random)
    words = sorted({symbol for sentence in sentences for symbol in sentence})
    statements = dict.fromkeys(map(grammar.text, sentences))
    sentences = [sentence for sentence in sentences if len(sentence) > 1]
    for sentence in sentences:
        for _ in range(args.mutations):
            statements[grammar.text(mutate(sentence, sentences, words, rng))] = None
    statements.update(dict.fromkeys(test_literals()))
    written = corpus()
    statements.update(dict.fromkeys(written))
    statements.update(dict.fromkeys(mutated_corpus(written, args.mutations, rng)))
    statements = list(statements)

    known, unknown = collections.Counter(), {}
    for statement, ours, theirs in zip(statements, answers(rust, statements), answers(go, statements)):
        if ours == theirs:
            continue
        ours, theirs = decode(statement, ours), decode(statement, theirs)
        if ours == theirs:
            continue
        # Go meets a misplaced hint when it reads the token behind it, before or
        # after the warnings of the rule in front of it.
        if "/*+" in statement and "8066" in theirs and same_warnings(theirs, ours):
            known["a misplaced hint warned about in another order"] += 1
            continue
        for reason, about, go_answer, rust_answer in KNOWN:
            patterns = (about, statement), (go_answer, theirs), (rust_answer, ours)
            if all(re.search(pattern, text, re.S) for pattern, text in patterns):
                known[reason] += 1
                break
        else:
            key = theirs[0] + ours[0], tuple(statement.upper().split()[:2])
            unknown.setdefault(key, []).append((statement, theirs, ours))
    print(f"{len(statements)} statements")
    for reason, count in known.most_common():
        print(f"{count:7} known: {reason}")
    for (_, start), found in sorted(unknown.items(), key=lambda item: -len(item[1]))[: args.limit]:
        statement, theirs, ours = min(found, key=lambda one: len(one[0]))
        print(f"\n{len(found)} like {statement[:400]!r}\n  Go   {theirs[:400]}\n  Rust {ours[:400]}")
    if unknown:
        sys.exit(f"\n{sum(map(len, unknown.values()))} differences")


main()

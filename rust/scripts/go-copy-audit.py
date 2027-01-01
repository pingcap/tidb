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
words   two functions name the same things in other code: the functions, methods,
        fields, types, constants and texts they use, each weighing more the
        rarer it is. Two that port one Go function, or have one name, must
        share half; others 90%, 60% or 50%, the more they share the less.
        Ports of two Go functions, a function and its caller, and one method
        of a trait for two types are no copies.
list    a table and a function, or two tables, hold the same texts: 8 or more,
        and 80% of the texts of both. (Two functions that do so mostly do
        different work on the same names, such as the time units.)
type    two structs, enums or traits have 80% of their members in common,
        weighed as in `words`; 50% if they have one name; or two structs have
        the same five or more fields, or one name and the same fields. Go's own repeated type names are allowed.
mirror  a struct repeats a struct of the model or the syntax tree (`MIRRORED`):
        three or more of its fields, and 60% of them, are fields of that one.
        Go hands the model's own type around, so a private one is a copy that
        is filled in at every call. A name that Go declares too is Go's own
        type, unless it is the name of the one it repeats.
proto   a struct repeats a generated protobuf message (`src/generated` of a
        crate or of the client): the same three or more fields, or four that
        make 60% of both, or five that make 85% of its own. Go hands the
        message itself on. A name that Go declares too is Go's own type,
        unless it is the message's.
owner   more places declare a type of this name (two words or more) than Go
        packages do: one Go type has one Rust type, and a crate that needs it
        depends on the crate that ports it. A type that ports another package's,
        or is ours alone, has a name of its own.
cast    two enums model one thing: a function turns each variant of one into the
        variant of that name of the other, and they share 60% of the variants
        of the larger; or two functions write such a conversion of two enums.
        Go has one type, so nothing to convert. Two enums that Go declares too
        may be converted once.
enum    two enums, of two crates, of one, or of the client, share three variants
        or more and 60% of those of the larger, whether or not anything turns
        one into the other: Go has one set of constants. The words of the enum's
        own name do not count (`SemiJoin` of `JoinType` is `Semi`). A `struct Kind(u8)` with
        its values as constants is an enum here. Two that Go declares
        too are Go's own.
rows    two functions pair the same texts with the same names (`"buckets" =>
        Buckets`, `Buckets => "BUCKETS"`, `("buckets", Buckets)`): three rows or
        more, and half of those of the smaller. One table, written twice; it
        belongs to the type it names. A table and its inverse are no copies.
match   three functions or more, none of them a method of the enum, each name 80%
        of the variants of one enum of eight or more: every caller answers each
        case by hand, where Go has one function that does and a few results.
        The size is the number of functions.
fill    a function writes a struct of ours by reading five or more of its fields,
        and 60% of them, from the members of those names of one other value
        (`Settings { ansi_quotes: mode.has_ansi_quotes(), .. }`): the struct
        says again what that value's type says, and Go hands the value on. The
        key is the struct and the function. A clone of one's own type is none.
port    the comments of two functions of two files each open with one Go function,
        whole ("Go `X`." or "Go `X`:", not "Go `X`'s checks"), and neither calls
        the other: Go has one, whatever the two take and however they do it.
name    more crates define a free function of this name (two words or more)
        than Go packages do: helpers such as `datum_u64`.
text    more crates contain this message (four words or more, or 40
        characters) than Go files do: a check, an error or a statement written
        again. Texts of `expect` and of assertions do not count.
again   more functions of one crate or of several write this message than Go
        writes it: Go refuses or reports it in one place, which the others
        should call. Not for a text of `text`, nor for a failpoint's path.
part    two functions of one crate share 40 to 99 tokens in runs of 24 or more,
        and the Go functions they port do not: a piece Go wrote once, or called.
        Everywhere, a writer of bytes counts as the writer of text it repeats.
idiom   a run of 14 tokens, whatever its texts, stands in more than 12 functions:
        everybody writes by hand what should be one function. The key is the
        code itself.
hand    a function does by hand what a helper of this repository does (`HAND`):
        a list read or written with its separators, a lookup by name or ID, a
        guard that only calls its closure when dropped (Go's `defer`); in
        test code (`TEST_HAND`), a loop that polls until a deadline.
std     a crate writes a function of Go's standard library again: an error text
        of `strconv`, `net/url`, `encoding/hex` and the like, or their digit
        tables, outside the crate that ports it (`STD`).
twin    two live functions whose names say the same (`has_agg` and
        `contains_aggregate_function`), with one return type and a parameter
        type in common. Go's own such pairs are allowed.
idle    the port of a Go function, by its name or by the first words of its
        comment ("Go `X`:"), that no program reaches: only tests call it, or
        code that only tests call. Either another function does X's work on the
        live path, and the tests of the port say nothing about it, or X's
        caller was never ported. `--list` names the live functions that cite X.
        A function Go itself only tests is allowed.
dead    a function no program reaches that ports nothing: remove it. One that
        another unreached function calls is part of that one, so not listed.
        Also a type that no program names; a re-export is no use of it. When Go
        declares the type, the live code holds the same state in some other one.
unmade  an enum has variants that the product code only matches and never makes:
        the rule that made them moved elsewhere, and the arms answer nothing. Not
        a variant that Go declares as a constant. The size is the number of them.
spare   a trait's method has a body that every implementation, of the tests too,
        replaces: an answer no one gets ("not supported", none, zero). Without it
        the compiler asks the next implementation for its own. The size is the
        number of such methods.
relay   three or more methods of an `impl`, and 60% of them, only call the method
        of their name of one other value (`self.inner.next()`): Go embeds that
        value or hands it on. Give the trait a method that returns the value and
        default bodies that ask it (`Executor::base`), or drop the wrapper: one
        that forgets a method answers with the trait's default. Also the methods
        that only hand `self` to the free function of their name
        (`executor::drop_table(self, …)`): the function is the method. The key is the
        type and the trait; the size, the number of methods.
hidden  an `impl` keeps the default of a trait's method, which answers without
        `self` (none, zero, false), while its type has a field or a method of
        that name: a reader of the trait does not see the value (the evaluator
        found no clock in a context that holds one). Override the method, or give
        it no default. The size is the number of such methods.
seam    a trait with one implementation in the product and another in tests,
        and no Go interface of its name: Go calls the one type, and its tests
        run that type over a mock store or a fake at the edge. The fake decides
        what the test sees, so a wrong product implementation passes. Call the
        type; keep a trait only where Go has the interface or the crate below
        cannot name the type. The size is the number of the trait's methods.
lone    a trait that one type of its own crate implements and nothing else, tests
        included, and no Go interface of its name: the callers can take the type,
        as Go's do. Not a trait that gives methods to a type of another crate, nor one
        that hides a type parameter.
        The size is the number of the trait's methods.
longhand a call spells out what a constructor of the type already does: with
        `fn int(key, value) -> Field { Field::new(key, Value::I64(value)) }`,
        three or more `Field::new(k, Value::I64(v))` elsewhere. Go calls
        `zap.Int64`. The size is the number of calls.
double  a function or `impl` of 50 tokens or more in test code, most of which (60%
        in runs of 20) is written in another test file too: a helper, a mock or
        a whole test. A test stays beside the code it tests; a helper moves to the
        crate's shared test module, or to the crate that owns what it mocks,
        under its `intest`, `mock` or `test-util` feature. The size is the tokens
        of the copies.

All but `std`, `twin`, `idle`, `dead`, `unmade` and `spare` also compare the vendored client
(third_party/tikv-client-rs) with the crates and with itself; its Go is client-go
and the PD client, read from the module cache at the versions of go.mod.
scripts/tests/test_go_copy_audit.py plants a copy for each kind.

A pair that ports two Go functions which are copies in Go too is not reported.

The fix is to call one of them: move it to the lowest crate both can use. The baseline is
docs/parity/go-copy.tsv: kind, key, size, reason. It may only shrink.
"""
import bisect
import collections
import difflib
import functools
import importlib.util
import itertools
import math
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
SPEC = importlib.util.spec_from_file_location("go_shape_audit", os.path.join(HERE, "go-shape-audit.py"))
shape = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(shape)

ROOT = os.path.dirname(HERE)
CRATES = os.path.join(ROOT, "crates")
CLIENT = os.path.join(ROOT, "third_party/tikv-client-rs")
BASELINE = os.path.join(ROOT, "docs/parity/go-copy.tsv")
KINDS = ("code", "same", "near", "tiny", "words", "list", "type", "mirror", "proto", "owner", "cast", "enum", "rows", "match", "fill", "port", "name", "text", "again", "part", "idiom", "hand", "std", "twin", "idle", "dead", "unmade", "spare", "relay", "hidden", "seam", "lone", "longhand", "double")
RUN, RUN_IN_ONE_CRATE, RUN_NAMES = 40, 100, 8
# `same`: the smallest body, and how many method names, macros and numbers it needs.
SAME_FLOOR, SAME_MARKS = 30, 4
# `near`: the run, its names, the body sizes, the share of the smaller body and
# the names in all of it.
NEAR_RUN, NEAR_NAMES, NEAR_FLOOR, NEAR_CEILING, NEAR_SHARE = 12, 2, 30, 300, 0.7
NEAR_NAMES_IN_ALL = 9
# `tiny`: the smallest body and the different names in it.
TINY_FLOOR, TINY_NAMES = 15, 3
# `words`: (weight shared, share of the two bodies), for two functions of one name or
# one Go function, and for any two. A word weighs the logarithm of how rare it is.
WORDS_AGREED = 12, 0.5
WORDS = (20, 0.9), (40, 0.6), (80, 0.5)
# The smallest function in lines, and the words any two must share.
WORDS_LINES, WORDS_DIFFERENT = 4, 4
# A function this short that calls its namesake only passes the call on.
FORWARD_LINES = 8
# All variants of one enum weigh this many words; so do all constants, all fields,
# all types and all texts of a function.
SHORT_LIST, LONG_LIST = 3, 6
# A word in more functions than this proposes no pair, but still weighs; a pair whose
# rarer words make less than RARE_SHARE of the two is not looked at.
COMMON, RARE_SHARE = 40, 0.25
# `list`: the texts shared and their share of all of both.
LIST_TEXTS, LIST_SHARE = 8, 0.8
# `type`: (weight shared, share of the members of both), for two types of one name,
# and for any two; and the fewest members.
TYPE_NAMED, TYPE_MEMBERS = (10, 0.5), (25, 0.8)
TYPE_FIELDS = 3
# The crates whose structs are not to be restated, and how much of one is a copy.
MIRRORED, MIRROR_FIELDS, MIRROR_SHARE = ("tidb-model", "tidb-ast"), 3, 0.6
# `proto`: fields equal to all of a message's; (shared, share of both); (shared, share
# of the struct's own).
PROTO_ALL, PROTO_BOTH, PROTO_OWN = 3, (4, 0.6), (5, 0.85)
# `cast`: variants turned by one function, and the share of the larger enum.
CAST_VARIANTS, CAST_SHARE = 2, 0.6
# `enum`: the variants shared, and their share of the larger enum's.
ENUM_VARIANTS, ENUM_SHARE = 3, 0.6
# `match`: the variants of the enum, the part a function names, and the functions.
MATCH_VARIANTS, MATCH_SHARE, MATCHES = 8, 0.8, 3
# `rows`: the rows shared, their share of the smaller table's, and the functions
# that may hold one row before it says nothing.
FILL_FIELDS, FILL_SHARE = 5, 0.6
PORT_LINES = 4
ROWS, ROWS_SHARE, ROW_COMMON = 3, 0.5, 25
# What was once accepted, and was a copy every time.
NO_REASON = re.compile(r'inside (?:its|the|their) callers?\b|\btext and bytes\b', re.I)
# Two Go functions this alike are copies in Go.
GO_COPY = 0.6
LONG_TEXT = 40
# `again`: Go names a failpoint without its package.
FAILPOINT = "github.com/pingcap/tidb/"
# A run found in more functions than this is a language idiom.
IDIOM = 12
# `part`: the run, its names, the tokens in all, and the run Go's two may not share.
PART_RUN, PART_NAMES, PART, PART_GO_RUN = 24, 6, 40, 14
# `idiom`: the run and its names, and the share of functions that makes two runs one idiom.
IDIOM_RUN, IDIOM_NAMES, IDIOM_ONE = 14, 6, 0.6
# `hand`: the helper, where it lives, the crates it is for, and the code it replaces.
HAND = [(helper, home, crates, re.compile(code)) for helper, home, crates, code in (
    ("defer", "tidb-goruntime/", "",
     r'(?<=fn drop\(&mut self\) )\{\s*(?:\(self\.\w+\)\(\);|if let Some\((?:mut )?(\w+)\) = self\.\w+\.take\(\) \{\s*\1\(\);\s*\})\s*(?:\}|$)'),
    ("Context::check", "tidb-gocontext/", "",
     r'\.err\(\)\s*\.map_or\(Ok\(\(\)\), (?:Err\b|\|\w+\|\s*Err\()'),
    ("restore_list", "tidb-ast/src/util.rs", "tidb-ast",
     r'\.enumerate\(\)\s*\{\s*if \w+ (?:> 0|!= 0) \{\s*\w+\.push(?:_str)?\((?!b)'),
    ("parse_comma_list", "tidb-parser/src/lib.rs", "tidb-parser",
     r'while self\.is_op\(","\)\s*\{\s*self\.(?:advance|bump)\(\);\s*\w+\.push\('),
    ("parse_string_literal", "tidb-parser/src/lib.rs", "tidb-parser",
     r'\.kind != TokenKind::Str\b[^;]*\{\s*return Err'),
    ("find_column_info", "tidb-model/src/", "",
     r'\bcolumns(?:\s*\.(?:iter|iter_deref|iter_handles)\(\))+\s*\.find\(\s*\|\s*&?(\w+)\s*\|\s*\1(?:\.read\(\))?\.name\.lowercase\(\) =='),
    ("find_index_by_name", "tidb-model/src/", "",
     r'\bindices(?:\s*\.(?:iter|iter_deref|iter_handles)\(\))+\s*\.find\(\s*\|\s*&?(\w+)\s*\|\s*\1(?:\.read\(\))?\.name\.lowercase\(\) =='),
    ("find_index_by_id", "tidb-model/src/", "",
     r'\bindices(?:\s*\.(?:iter|iter_deref|iter_handles)\(\))+\s*\.find\(\s*\|\s*&?(\w+)\s*\|\s*\1(?:\.read\(\))?\.id =='),
    ("root_cause", "tidb-terror/src/", "", r'while let Some\((\w+)\) = (\w+)\.source\(\)\s*\{\s*\2 = \1;\s*\}'),
    ("error_chain", "tidb-terror/src/", "",
     r'successors\([^;]{0,120}\.source\(\)|while let Some\((\w+)\) = (\w+)\s*\{[^{}]*(?:\{[^{}]*\}[^{}]*)*\b\2 = \1\.source\(\);'),
    ("schema_and_name", "tidb-ast/src/lib.rs", "",
     r'\[(\w+)\] => [^;]{0,80}?(?:current_db|current_database|default_schema)[^;]{0,120}?\[(?:\.\., )?(\w+), (\w+)\] =>'),
    ("selected_database", "tidb-infoschema/src/lib.rs", "",
     r'current_(?:db|database)(?:\(\))?\.is_empty\(\)\s*\{\s*return Err\([^;]{0,60}ERR_NO_DB\b'),
    ("column_2_exprs", "tidb-expr/src/column.rs", "", r'\.cloned\(\)\s*\.map\(Expression::Column\)\s*\.collect'),
    ("SqlWarn::of_error", "tidb-context/src/warn.rs", "", r'from_error\(\s*[\w:]+,\s*(\w+)\.code,\s*\1\.message(?:\.clone\(\))?,\s*\1\.identity\s*\)'),
    ("specific_access_denied", "tidb-plannererrors/src/lib.rs", "", r'plannererrors::ERR_SPECIFIC_ACCESS_DENIED\s*\.gen_with_stack_by_args'),
    ("static_type_or_bigint", "tidb-expr/src/", "",
     r'\.(?:static_type\(\)|ret_type)\s*\.c(?:loned|lone)\(\)\s*\.unwrap_or_else\(\|\|\s*\{?\s*(?:(?:\w+::)*SharedFieldType::new\()?(?:\w+::)*FieldType::new\((?:\w+::)*LongLong\)'),
    ("unsupported_ddl", "tidb-dbterror/src/lib.rs", "", r'from_terror\(\s*&tidb_dbterror::ERR_GENERAL_UNSUPPORTED_DDL\s*\.gen_with_stack\('),
    ("Datum::get_string", "tidb-datatype/src/", "",
     r'Datum::(?:String|Bytes)\((\w+)\)\)?\s*=>\s*(?:Some\()?String::from_utf8_lossy\(\1(?:\.bytes\(\))?\)'),
    ("Datum::to_bytes_ref", "tidb-datatype/src/", "",
     r'Datum::Int\((\w+)\)\s*=>\s*(?:\w+\()*\1\.to_string\(\)(?:\.into_bytes\(\))?\)*,\s*(?:\w+::)*Datum::UInt\((\w+)\)\s*=>\s*(?:\w+\()*\2\.to_string\(\)'),
    ("Datum::int_bits", "tidb-datatype/src/", "",
     r'Datum::(?P<one>U?Int)\((\w+)\)\)?\s*=>\s*(?:Some\()?(?:[iu]64::try_from\()?\*?\2\b(?: as [iu]64|\)[^,=]*)?\)?,\s*'
     r'(?:Some\()?(?:\w+::)*Datum::(?!(?P=one)\()U?Int\((\w+)\)\)?\s*=>\s*(?:Some\()?(?:[iu]64::try_from\()?\*?\3\b(?: as [iu]64|\)[^,=]*)?\)?,'
     r'\s*(?:_|(?:\w+::)*Datum::Null)\s*=>\s*(?:0|None|Some\(0\)|return\b)'),
    ("SqlArg", "tidb-sqlescape/src/", "",
     r'Self::\w+\(\w+\)\s*=>\s*(?:\w+::)*SqlArg::\w+\('),
    ("impl_go_json_merge_object!", "tidb-model/src/serde_helpers.rs", "",
     r'while let Some\(\w+\) = \w+\.next_key::<String>\(\)\?\s*\{'),
    ("PooledSession", "tidb-ddl-session/src/lib.rs", "",
     r'\bpool\.(?:put|destroy)\((?:se|sess|session)(?:_ctx)?\)'),
    ("with_truncate_level", "tidb-exprctx/src/", "",
     r'\.with_ignore_truncate_err\([^;]{0,60}?Level::Ignore\)\s*\.with_truncate_as_warning\([^;]{0,60}?Level::Warn\)'),
)]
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
BYTES = re.compile(r'^b(?=r?#*["\'])')
WRITES = {"extend_from_slice": "push_str"}
# `std`: what gives a Go standard library function away, and the crate that ports it.
STD = (
    ("strconv errors", re.compile(r'strconv\.\w+: parsing'), "tidb-go-strconv"),
    ("strconv.ParseBool", re.compile(r'"1"\s*\|\s*"t"'), "tidb-go-strconv"),
    ("net/url errors", re.compile(r'invalid URL escape|invalid semicolon separator'), "tidb-go-url"),
    ("time.ParseDuration", re.compile(r'time: (?:invalid duration|missing unit|unknown unit)'), "tidb-config-configtypes"),
    ("a Go pointer", re.compile(r'\bstruct \w+<T>\(\s*(?:pub )?(?:\w+::)*Arc<(?:\w+::)*(?:RwLock|Mutex)<T>>\)'), "tidb-model"),
    ("sync.WaitGroup", re.compile(r'\bstruct \w*WaitGroup\b'), "tidb-goruntime"),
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
        # A writer of bytes reads like the writer of text it repeats.
        token = bare = BYTES.sub("", WRITES.get(m.group(0), m.group(0)))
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
    """Name -> packages, message -> files and message -> times written, of Go's
    product code."""
    packages, texts, times = collections.defaultdict(set), collections.defaultdict(set), collections.Counter()
    for part in ("pkg", "br", "cmd", "lightning", "dumpling"):
        for path in shape.files(os.path.join(tree, part), ".go", {"testdata"}):
            if path.endswith("_test.go"):
                continue
            text = shape.read(path)
            for m in shape.GO_TOKEN.finditer(text):
                if m.group(0)[0] in '"`':
                    said = message('"' + m.group(0)[1:-1] + '"')
                    texts[said].add(path)
                    times[said] += 1
            for m in shape.GO_FN.finditer(shape.blank(text, shape.GO_TOKEN)):
                packages[m.group(1).lower()].add(os.path.dirname(path))
    return packages, texts, times


GO_METHOD = re.compile(r'^func\s+(?:\(\s*(?:\w+\s+)?\*?(\w+)[^)]*\)\s*)?(\w+)', re.M)


def go_parts(tree):
    return [os.path.join(tree, part) for part in ("pkg", "br", "cmd", "lightning", "dumpling")]


def client_go(tree):
    """The Go modules the vendored client ports, at the versions `tree` uses,
    in the module cache."""
    mod = os.path.join(tree, "go.mod")
    if not os.path.exists(mod):
        return []
    cache = os.environ.get("GOMODCACHE") or os.path.join((os.environ.get("GOPATH") or os.path.expanduser("~/go")).split(os.pathsep)[0], "pkg/mod")
    modules = [os.path.join(cache, f"{name}@{version}")
               for name, version in re.findall(r'^\s+(github\.com/tikv/(?:client-go/v2|pd/client)) (\S+)', shape.read(mod), re.M)]
    for module in modules:
        if not os.path.isdir(module):
            sys.exit(f"{module} is missing: run `go mod download` in {tree}")
    return modules


def go_functions(tree, directories):
    """Lowercase name -> receiver type or "" -> Go's product functions so
    named, as "Name (file)"; the parser's test driver repeats `types`."""
    functions = collections.defaultdict(lambda: collections.defaultdict(set))
    for directory in directories:
        for path in shape.files(directory, ".go", {"testdata", "tests", "test_driver", "integration_tests", "examples"}):
            if not path.endswith("_test.go"):
                for m in GO_METHOD.finditer(shape.blank(shape.read(path), shape.GO_TOKEN)):
                    owner = m.group(1) or ""
                    functions[m.group(2).lower()][owner.lower()].add(
                        f"{owner + '.' if owner else ''}{m.group(2)} ({os.path.relpath(path, tree)})")
    return functions


@functools.lru_cache(None)
def go_body(tree, source):
    """The tokens of the Go function that `go_functions` calls `source`."""
    name, path = source.rstrip(')').split(' (')
    text = shape.read(os.path.join(tree, path))
    code = shape.blank(text, shape.GO_TOKEN)
    for m in GO_METHOD.finditer(code):
        if '.'.join(filter(None, m.groups())) == name:
            end = code.find('\n}', m.end())
            return re.findall(r'"[^"\n]*"|`[^`]*`|\w+|[^\w\s]', re.sub(r'//[^\n]*', '', text[m.end():end]))
    return []


def go_copies(tree, one, two):
    """Whether the two functions port two Go functions that are copies too."""
    if len(one) != 1 or len(two) != 1 or one == two:
        return False
    left, right = (go_body(tree, min(source)) for source in (one, two))
    return bool(left and right) and difflib.SequenceMatcher(None, left, right, False).ratio() >= GO_COPY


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


def go_shares(tree, one, two):
    """Whether two Go functions that these port have a run in common."""
    def runs(source):
        body = go_body(tree, source)
        return {tuple(body[i:i + PART_GO_RUN]) for i in range(len(body) - PART_GO_RUN + 1)}
    return one == two and bool(one) or any(runs(left) & runs(right) for left in one for right in two)


def idioms(functions):
    """(code, functions) of each run that stands in more than IDIOM of them."""
    places = collections.defaultdict(set)
    functions = [['""' if '"' in token else token for token in body] for _, _, body in functions]
    for which, body in enumerate(functions):
        for i in range(len(body) - IDIOM_RUN + 1):
            places[hash(tuple(body[i:i + IDIOM_RUN]))].add((which, i))
    rows = []
    for at in places.values():
        holders = frozenset(which for which, _ in at)
        if len(holders) > IDIOM:
            which, start = min(at)
            run = functions[which][start:start + IDIOM_RUN]
            if len({t for t in run if t not in KEYWORDS and t != VARIABLE and t[0].isalpha()}) >= IDIOM_NAMES:
                rows.append((-len(holders), " ".join(run), holders))
    seen = []
    for _, code, holders in sorted(rows, key=lambda row: row[:2]):
        if not any(len(holders & other) > IDIOM_ONE * min(len(holders), len(other)) for other in seen):
            seen.append(holders)
            yield code, holders


TABLE = re.compile(r'^[ \t]*(?:pub(?:\([^)]*\))?\s+)?(?:const|static)\s+(?:mut\s+)?(\w+)\s*:[^=;{]*=', re.M)
TYPE = re.compile(r'^[ \t]*(?:pub(?:\([^)]*\))?\s+)?(?:unsafe\s+)?(struct|enum|trait)\s+(\w+)[^;{(]*\{', re.M)
MEMBER = {"struct": re.compile(r'^\s*(?:pub(?:\([^)]*\))?\s+)?(\w+)\s*:'), "enum": re.compile(r'^\s*([A-Z]\w*)\b'),
          "trait": re.compile(r'.*\bfn\s+(\w+)')}
GO_TYPE = re.compile(r'^type\s+(\w+)[\s\[]', re.M)


@functools.lru_cache
def sources(root):
    """shape.product_sources of `root`; a path starts with the crate."""
    crate = "" if root == CRATES else os.path.basename(root)
    return [(os.path.join(crate, path), text, code) for path, text, code in shape.product_sources(root)]


@functools.lru_cache
def functions_of(root):
    return list(shape.product_functions(sources(root)))


def standard_library():
    """(function, crate) -> its places outside the crate that ports it."""
    places = collections.defaultdict(list)
    for path, text, code in sources(CRATES):
        crate = path.split(os.sep)[0]
        lines, live = text.splitlines(), code.splitlines()
        for name, mark, home in STD:
            if crate == home or not mark.search(text):
                continue
            for number, line in enumerate(lines):
                if live[number].strip() and mark.search(line.split('// ')[0]):
                    places[name, crate].append(f"{path}:{number + 1}")
    return places


def tables_and_types(inside_functions):
    """The constant tables outside functions as (name, place, tokens), and the
    structs, enums and traits as (name, place, kind, member names)."""
    tables, types = [], []
    for path, text, code in itertools.chain(sources(CRATES), sources(CLIENT)):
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
            if len(body) >= LIST_TEXTS:
                tables.append((f"{crate}::{m.group(1)}", place(m.start()), body))
        for m in TYPE.finditer(code):
            inside, depth, members = code[m.end():shape.close(code, m.end() - 1) - 1], 0, []
            # Only the type's own members: a field's type may hold braces.
            for line in inside.split('\n'):
                if not depth and (member := MEMBER[m.group(1)].match(line)):
                    members.append(member.group(1))
                depth = max(depth + sum(line.count(c) for c in "([{<") - sum(line.count(c) for c in ")]}>") + line.count("->"), 0)
            if len(members) >= TYPE_FIELDS:
                types.append((f"{crate}::{m.group(2)}", place(m.start()), m.group(1), tuple(sorted(members))))
    return tables, types


def go_types(tree):
    """Lowercase type name -> the Go packages that declare it."""
    packages = collections.defaultdict(set)
    for part in ("pkg", "br", "cmd", "lightning", "dumpling"):
        for path in shape.files(os.path.join(tree, part), ".go", {"testdata"}):
            if not path.endswith("_test.go"):
                for m in GO_TYPE.finditer(shape.blank(shape.read(path), shape.GO_TOKEN)):
                    packages[m.group(1).lower()].add(os.path.dirname(path))
    return packages


TRAIT = re.compile(r'\btrait\s+(\w+)[^;{]*\{')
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


TYPE_ITEM = re.compile(r'^[ \t]*(?:pub(?:\([^)]*\))?\s+)?(?:unsafe\s+)?(struct|enum|trait|union)\s+(\w+)', re.M)
IMPORT = re.compile(r'\buse\s+[^;]*;')
WORD = re.compile(r'[A-Za-z_]\w*')
TAKES_SELF = re.compile(r"\bfn\s+\w+\s*(?:<[^{;]*?>)?\s*\(\s*(?:&\s*(?:'\w+\s+)?)?(?:mut\s+)?self\b")
# `.name`, but not the end of a range.
CALLED_ON = re.compile(r'(?<!\.)\.\s*([a-z_]\w*)')
IN_PATH = re.compile(r'::\s*([A-Za-z_]\w*)')
# Support for tests is no product code, whichever crate holds it.
FOR_TESTS = re.compile(r'test|mock|-integration/')
# One function or type: the crate, file and line it is in, its code lines, the type
# and the trait it belongs to, whether other crates see it, and the names it uses;
# `.name` for one that is only called on a value, so names no free function,
# `::name` for one that a path names, which may be of another file.
Item = collections.namedtuple("Item", "name place crate lines owner trait public words")


def names_in(code):
    """The names of a piece of code, as in Item.words."""
    called = set(CALLED_ON.findall(code))
    free = set(WORD.findall(CALLED_ON.sub(' ', code)))
    return free | {'.' + name for name in called - free} | {'::' + name for name in IN_PATH.findall(code)}


def imported_from(line):
    """(a name, the module right before it) of each name a `use` brings in."""
    parents, word = [""], ""
    for part in re.findall(r'\w+|::|[{},;]', re.sub(r'^.*?\buse\b', '', line, flags=re.S)):
        if part == '::':
            parents[-1], word = word, ""
        elif part == '{':
            parents.append(parents[-1])
        elif part in '},;':
            if word:
                yield word, parents[-1]
            word = ""
            if part == '}':
                parents.pop()
            parents[-1] = parents[-2] if len(parents) > 1 and part == ',' else parents[-1]
        elif part != "as" and not word:
            word = part


def items():
    """The functions and the types of the crates as Items, and what is reached
    first: the items no one has to name, and (crate, file) -> the names in its
    constants, macros and attributes."""
    functions, types, first, loose = [], [], [], collections.defaultdict(set)
    bodies = collections.defaultdict(list)
    for path, _, _, start, name, _, end in functions_of(CRATES):
        bodies[path].append((start, end, name))
    for path, text, code in sources(CRATES):
        crate, spans, outer = path.split(os.sep)[0], [], list(blocks(code))
        place = lambda start: f"{path}:{text.count(chr(10), 0, start) + 1}"
        for m in TYPE_ITEM.finditer(code):
            opened = re.compile(r'[;{(]').search(code, m.end())
            if m.group(1) == "trait" and opened and opened.group(0) == '{':
                outer.append((m.start(), shape.close(code, opened.start()), m.group(2), m.group(2)))
        for start, end, name in sorted(bodies[path]):
            if spans and start < spans[-1][1]:
                continue
            spans.append((start, end))
            owner, trait = next(((owner, trait) for a, b, owner, trait in outer if a < start < b), ("", ""))
            # A method in the body of a macro: of a type that is not known here.
            owner = owner or ("?" if TAKES_SELF.search(code, start, end) else "")
            item = Item(name, place(start), crate, shape.code_lines(code, start, end), owner, trait,
                        "pub" in code[start:code.index("fn", start)], names_in(code[start:end]))
            functions.append(item)
            if name == "main" or "no_mangle" in text[shape.doc_start(text, start):start]:
                first.append(item)
        # What is left of the file: its types, then everything else.
        rest = "".join(code[last:following] for (_, last), (following, _) in zip([(0, 0), *spans], [*spans, (len(code), 0)]))
        for m in reversed(list(TYPE_ITEM.finditer(rest))):
            opened = re.compile(r'[;{(]').search(rest, m.end())
            end = len(rest) if not opened else opened.end() if opened.group(0) == ';' else \
                shape.close(rest, opened.start()) if opened.group(0) == '{' else rest.find(';', opened.end()) + 1 or len(rest)
            item = Item(m.group(2), path, crate, 0, "", "", True, names_in(rest[m.start():end]))
            types.append(item)
            if m.group(1) == "trait":
                first.append(item)
            rest = rest[:m.start()] + rest[end:]
        loose[crate, path].update(names_in(IMPL.sub(' ', IMPORT.sub(' ', rest))))
        for m in SERDE.finditer(text):
            loose[crate, path].update(WORD.findall(m.group(0)))
    return functions, types, first, loose


def reached():
    """(the functions, the places of those a program can reach, the types none can). A name reaches
    every function that has it, in its own crate or in one that it names; a
    method also needs its type; the method of a trait from elsewhere, such as
    `fmt`, needs only that."""
    return reached_in(CRATES)


@functools.lru_cache
def reached_in(_):
    functions, types, first, loose = items()
    crates, renamed, imported = (collections.defaultdict(set) for _ in range(3))
    known = {item.crate.replace('-', '_'): item.crate for item in functions + types}
    for path, _, code in sources(CRATES):
        crate = path.split(os.sep)[0]
        crates[crate].update(known[name] for name in known.keys() & set(WORD.findall(code)))
        for line in IMPORT.findall(code):
            for name, other in re.findall(r'(\w+)\s+as\s+(\w+)', line):
                renamed[crate, other].add(name)
            for name, parent in imported_from(line):
                imported[path, name].add(parent)
    named, typed, methods = (collections.defaultdict(list) for _ in range(3))
    for which, item in enumerate(functions):
        named[item.name].append(which)
        methods[item.owner].append(which)
    for which, item in enumerate(types):
        typed[item.name].append(which)
    live, live_types, waiting, work = set(), set(), set(), []

    file_of = lambda item: item.place.split(':')[0]

    def nearest(which, place, crate, of):
        """Those of the same file, else of the same crate, else all."""
        return [one for one in which if file_of(of[one]) == place] or [one for one in which if of[one].crate == crate] or which

    def owned(item):
        own = nearest(typed.get(item.owner, ()), file_of(item), item.crate, types)
        return not own or any(which in live_types for which in own)

    def reach(which):
        if which not in live:
            if owned(functions[which]):
                live.add(which)
                work.append(functions[which])
            else:
                waiting.add(which)

    def reach_type(which):
        if which not in live_types:
            live_types.add(which)
            work.append(types[which])
            for method in methods[types[which].name]:
                if method in waiting:
                    reach(method)

    def meant(which, of, name, place, elsewhere):
        """Of the items of one name, those that the file means: its own, but not where
        it imports that one under another name; else those of the module it imports."""
        modules = imported.get((place, name), ())
        module = lambda path: re.sub(r'(?:/src)?(?:/mod|/lib)?\.rs$', '', path).split('/')[-1].replace('-', '_')
        return [one for one in which if file_of(of[one]) == place and not elsewhere] \
            or [one for one in which if module(file_of(of[one])) in modules] or which

    def mention(word, crate, place):
        word, on_value, in_path = word.lstrip('.:'), word[0] == '.', word[0] == ':'
        for name in (word, *renamed.get((crate, word), ())):
            elsewhere = in_path or name != word
            free = []
            for which in named.get(name, ()):
                item = functions[which]
                if item.owner:
                    reach(which)
                elif not on_value and (item.crate == crate or item.public and item.crate in crates[crate]):
                    free.append(which)
            for which in meant(free, functions, name, place, elsewhere):
                reach(which)
            seen = [which for which in typed.get(name, ()) if types[which].crate == crate or types[which].crate in crates[crate]]
            for which in meant(seen, types, name, place, elsewhere):
                reach_type(which)

    starts = {id(item) for item in first}
    for which, item in enumerate(types):
        if id(item) in starts:
            reach_type(which)
    # What the traits of a name ask for, and what they do themselves.
    asked = collections.defaultdict(set)
    for item in types:
        asked[item.name] |= item.words
    for item in functions:
        if item.trait and item.trait == item.owner:
            asked[item.trait].add(item.name)
    for which, item in enumerate(functions):
        if id(item) in starts or item.trait and item.name not in asked[item.trait]:
            reach(which)
    for (crate, place), names in loose.items():
        for word in names:
            mention(word, crate, place)
    while work:
        item = work.pop()
        for word in item.words:
            mention(word, item.crate, file_of(item))
    return functions, {functions[which].place for which in live}, [item for which, item in enumerate(types) if which not in live_types]


def parts_of(functions, ports):
    """The places of those of the unreached functions that are part of another
    one, which calls them: of the port of a Go function, or of one that is
    reported itself."""
    by_name, uses = collections.defaultdict(list), {}
    for item in functions:
        by_name[item.name].append(item)
    for item in functions:
        words = {word.lstrip('.:') for word in item.words}
        uses[item.place] = [part.place for word in words for part in by_name.get(word, ())
                            if (word != item.name or f"::{word}" in item.words and part.place != item.place)
                            and (part.crate == item.crate or part.public)
                            and (not part.owner or part.owner == item.owner or part.owner in words or f".{word}" in item.words)]
    parts = set()

    def take(place):
        work = [place]
        while work:
            new = set(uses[work.pop()]) - parts - ports - {place}
            parts.update(new)
            work += new

    for item in functions:
        if item.place in ports:
            take(item.place)
    rest = [item.place for item in functions if item.place not in ports | parts]
    called = {part for place in rest for part in uses[place]}
    # First those nothing calls, then one of each ring of functions that call each other.
    for place in sorted(rest, key=called.__contains__):
        if place not in parts:
            take(place)
    return parts


def idle_traits():
    """(trait, place) of those that no code asks for: only imports and
    implementations name them, and nothing calls a method of theirs."""
    asked, called, traits = set(), set(), []
    for path, text, code in sources(CRATES):
        code = IMPORT.sub(lambda m: re.sub(r'\S', ' ', m.group(0)), code)
        called.update(CALLED_ON.findall(code), IN_PATH.findall(code))
        for m in TRAIT.finditer(code):
            body = code[m.end():shape.close(code, m.end() - 1)]
            traits.append((m.group(1), path, set(re.findall(r'\bfn\s+(\w+)', body))))
        # Of a header `impl<bounds> Trait for`, only the bounds ask for a trait.
        rest = re.sub(r'\btrait\s+\w+', 'trait', TRAIT_IMPL.sub(lambda m: re.sub(r'\w+\s*(?:<[^{}]*>)?\s+for\b', 'for', m.group(0), count=1), code))
        asked.update(WORD.findall(rest))
    return [(name, path) for name, path, methods in traits if name not in asked and not methods & called]


def unreached(tree):
    """(kind, function, place, code lines, live functions that cite the same Go
    function) of the functions no program reaches."""
    go, called, (functions, live, types) = go_functions(tree, go_parts(tree)), called_in_go(tree), reached()
    owners, citing, idle = {item.place: item.owner for item in functions}, collections.defaultdict(list), {}
    for path, text, code, start, name, _, _ in functions_of(CRATES):
        place, doc = f"{path}:{text.count(chr(10), 0, start) + 1}", shape.doc_start(text, start)
        if place in live:
            for cited in {name.replace('_', '').lower()} | {c.group(2).lower() for c in shape.CITE.finditer(text, doc, start)}:
                citing[cited].append(f"{place}:{name}")
        elif place in owners:
            idle[place] = {source.split(' (')[0].split('.')[-1].lower() for source in ports(name, owners[place], text, doc, go)}
    parts = parts_of([item for item in functions if item.place not in live], {place for place, names in idle.items() if names})
    told = set()
    for item in functions:
        names = idle.get(item.place)
        if names is not None and item.place not in parts and item.lines >= IDLE_LINES and not FOR_TESTS.search(f"{item.place} {item.name}") \
                and (not names or names & called):
            told.add((item.crate, item.owner))
            yield ("idle" if names else "dead"), f"{item.crate}::{item.name}", item.place, item.lines, \
                [place for name in sorted(names) for place in citing[name]]
    # A type with a function told above goes with it.
    for item in types:
        if (item.crate, item.name) not in told and not FOR_TESTS.search(f"{item.place} {item.name}".lower()):
            yield "dead", f"{item.crate}::{item.name}", item.place, 1, []
    for name, place in idle_traits():
        if not FOR_TESTS.search(f"{place} {name}".lower()):
            yield "dead", f"{place.split(os.sep)[0]}::{name}", place, 1, []


METHOD = re.compile(r'\bfn\s+(\w+)')


def methods(code, start):
    """(method, offset, whether it has a body) of the block that opens at `start`."""
    end, at = shape.close(code, start), start + 1
    while m := METHOD.search(code, at, end):
        depth, at = 0, m.end()
        while depth or code[at] not in '{;':
            depth += (code[at] in '([') - (code[at] in ')]')
            at += 1
        yield m.group(1), m.start(), code[at] == '{'
        at = shape.close(code, at) if code[at] == '{' else at


def implemented(header):
    """The trait of `impl<..> path::Trait<..> for Type {`, or None."""
    at = re.search(r'\s+for\b(?!\s*<)', header).start()
    if header[at - 1] == '>':
        depth = 0
        while True:
            at -= 1
            depth += (header[at] == '>' and header[at - 1] != '-') - (header[at] == '<')
            if not depth:
                break
    name = re.search(r'(\w+)\s*$', header[:at])
    return name and name.group(1)


def spare():
    """(trait, places) of the default bodies that every implementation replaces."""
    given, alias = collections.defaultdict(list), {}
    for root in (CRATES, CLIENT, os.path.join(os.path.dirname(CRATES), "difftests")):
        for folder, folders, names in os.walk(root):
            folders[:] = [name for name in folders if name != "target"]
            for name in names:
                if name.endswith(".rs"):
                    text = shape.read(os.path.join(folder, name))
                    if " for " not in text and " as " not in text:
                        continue
                    code = shape.blank(text, shape.RUST_TOKEN)
                    alias.update((other, trait) for line in IMPORT.findall(code) for trait, other in re.findall(r'(\w+)\s+as\s+([A-Z]\w*)', line))
                    for m in TRAIT_IMPL.finditer(code):
                        given[implemented(m.group(0))].append({method for method, _, _ in methods(code, m.end() - 1)})
    for other, trait in alias.items():
        given[trait] += given[other]
    declared = collections.defaultdict(list)
    for path, text, code in itertools.chain(sources(CRATES), sources(CLIENT)):
        for m in TRAIT.finditer(code):
            declared[m.group(1)].append((path, code, m.end() - 1))
    for trait, places in declared.items():
        # Two traits of one name: which one a type implements is not told.
        if len(places) > 1 or not given[trait]:
            continue
        path, code, start = places[0]
        replaced = set.intersection(*given[trait])
        if own := [f"{path}:{code.count(chr(10), 0, at) + 1}:{method}" for method, at, body in methods(code, start) if body and method in replaced]:
            yield f"{path.split(os.sep)[0]}::{trait}", own


RELAYED, RELAY_SHARE = 3, 0.6


def relayed(name, body):
    """The value whose method `name` this body calls with its own arguments, and nothing else;
    `self` when it hands itself to the function `name`."""
    code = re.sub(r'\s+|\bmut\s|\.await\b', '', body)
    code = re.sub(rf"^\w+::{name}\(&?((?:mut)?self\.[\w.]+)(?:,|(?=\)))", rf"\1.{name}(", code)
    code = re.sub(rf"^(?:\w+::)*{name}\(&?(?:mut)?self(?:,|(?=\)))", f"self.{name}(", code)
    to, call, rest = code.partition(f".{name}(")
    if not call or not re.fullmatch(r'self(?:\.[\w.()&?]*)?', to):
        return None
    end = shape.close("(" + rest, 0) - 1
    if not re.fullmatch(r'(?:&?\*?\w*(?:,|$))*', rest[:end - 1] if rest[end - 1:end] == ')' else rest[:end]):
        return None
    after = rest[end:].lstrip(')') if rest[end - 1:end] != ')' else rest[end:]
    return to if re.fullmatch(r'(?:\?|;|\.(?:map_err|map)\([\w:]+\)|\.into\(\)|\.cloned\(\))?', after) else None


def relays(interfaces):
    """(type and trait, number of methods, place) of the blocks that forward to one value."""
    for path, text, code in itertools.chain(sources(CRATES), sources(CLIENT)):
        for m in IMPL.finditer(code):
            given, calls = 0, collections.Counter()
            for name, at, body in methods(code, m.end() - 1):
                if not body:
                    continue
                given, depth, start = given + 1, 0, at
                while depth or code[start] != '{':
                    depth += (code[start] in '([') - (code[start] in ')]')
                    start += 1
                end = shape.close(code, start)
                if end - start < 400:
                    calls[relayed(name, code[start + 1:end].rstrip().removesuffix('}'))] += 1
            calls.pop(None, None)
            if calls and (most := max(calls.values())) >= max(RELAYED, RELAY_SHARE * given):
                header = re.sub(r'\s+', ' ', m.group(0))
                trait = implemented(header) if TRAIT_IMPL.match(header) else None
                # Go's type has the interface's methods; here a block hands them to the type's own.
                if calls["self"] == most and trait and trait.split("::")[-1].lower() in interfaces:
                    continue
                kind = re.match(r"(?:.*\bfor(?!\s*<))?.*?((?:\w+::)*\w+)\s*(?:<.*>)?\s*(?:where\b.*)?\{$", re.sub(r'^\s*(?:unsafe )?impl\b', '', header))
                name = f"{path.split(os.sep)[0]}::{kind.group(1).split('::')[-1] if kind else re.sub(r'[^$]*', '', header)[:1] + 'type'}" + (f"/{trait}" if trait else "")
                yield name, most, f"{path}:{code.count(chr(10), 0, m.start()) + 1}"


GETTER = re.compile(r'^(?:get|is)_')
SELF_TYPE = re.compile(r"\bfor\s+&?(?:'\w+\s+)?(?:mut\s+)?((?:\w+::)*\w+)")
STRUCT = re.compile(r'\bstruct\s+(\w+)[^{;(]*\{')
FIELD = re.compile(r'^\s*(?:pub(?:\([^)]*\))?\s+)?(\w+)\s*:', re.M)


def hidden():
    """(type and trait, number of methods, place) of the blocks that keep a trait's default for a value their type has."""
    plain = lambda name: GETTER.sub('', name).replace('_', '')
    defaults, held, blocks = collections.defaultdict(dict), collections.defaultdict(set), []
    for path, _, code in itertools.chain(sources(CRATES), sources(CLIENT)):
        crate = path.split(os.sep)[0]
        for m in TRAIT.finditer(code):
            defaults[m.group(1)].setdefault(crate, set())
            for name, at, body in methods(code, m.end() - 1):
                # `at` is where the parameters begin.
                start = code.find('{', at) if body else -1
                if start >= 0 and 'self' in code[at:start] and 'self' not in code[start:shape.close(code, start)]:
                    defaults[m.group(1)][crate].add(name)
        for m in STRUCT.finditer(code):
            held[crate, m.group(1)].update(plain(name) for name in FIELD.findall(code[m.end():shape.close(code, m.end() - 1)]))
        for m in IMPL.finditer(code):
            header = re.sub(r'\s+', ' ', m.group(0))
            given = [name for name, at, _ in methods(code, m.end() - 1) if 'self' in code[at:code.find(')', at)]]
            if TRAIT_IMPL.match(header):
                if of := SELF_TYPE.search(header):
                    blocks.append((crate, of.group(1).split('::')[-1], implemented(header), given, f"{path}:{code.count(chr(10), 0, m.start()) + 1}"))
            elif of := re.match(r"\s*impl\s*(?:<[^{]*?>\s+(?=[A-Z]))?((?:\w+::)*\w+)", header):
                held[crate, of.group(1).split('::')[-1]].update(map(plain, given))
    for crate, name, trait, given, place in blocks:
        # The crate's own trait of that name, or those of the others.
        kept = defaults[trait].get(crate) if crate in defaults[trait] else set().union(*defaults[trait].values())
        if missed := [method for method in kept - set(given) if plain(method) in held[crate, name]]:
            yield f"{crate}::{name}/{trait}", len(missed), f"{place} {' '.join(sorted(missed))}"


# An `impl` over a type parameter.
GENERIC_IMPL = re.compile(r"\s*impl ?<(?:'\w+(?::[^,>]*)?,? ?)*\w")
LOCAL_TYPE = re.compile(r'\b(?:struct|enum)\s+(\w+)')
GO_INTERFACE = re.compile(r'^\s*(?:type\s+)?(\w+)(?:\[[^\]\n]*\])?\s+interface\s*\{', re.M)


def go_interfaces(tree):
    """The lower-case names of Go's interfaces."""
    interfaces = set()
    for root in (*go_parts(tree), *client_go(tree)):
        for path in shape.files(root, ".go", {"testdata"}):
            if not path.endswith("_test.go"):
                interfaces.update(name.lower() for name in GO_INTERFACE.findall(shape.blank(shape.read(path), shape.GO_TOKEN)))
    return interfaces


def seams(interfaces):
    """(kind, trait, number of methods, place and fakes) of the traits that one product type implements,
    alone (`lone`: a type of the trait's crate) or beside some fakes (`seam`)."""
    declared, real, alias = collections.defaultdict(list), collections.Counter(), {}
    types, by = set(), {}
    for path, _, code in itertools.chain(sources(CRATES), sources(CLIENT)):
        alias.update((other, trait) for line in IMPORT.findall(code) for trait, other in re.findall(r'(\w+)\s+as\s+([A-Z]\w*)', line))
        if FOR_TESTS.search(path):
            continue
        for m in TRAIT.finditer(code):
            declared[m.group(1)].append((path, code, m.start(1), m.end() - 1))
        crate = path.split(os.sep)[0]
        types.update((crate, name) for name in LOCAL_TYPE.findall(code))
        for m in TRAIT_IMPL.finditer(code):
            real[implemented(m.group(0))] += 1
            header = re.sub(r'\s+', ' ', m.group(0))
            if (of := SELF_TYPE.search(header)) and not GENERIC_IMPL.match(header):
                by[implemented(m.group(0))] = crate, of.group(1).split('::')[-1]
    every = collections.Counter()
    for root in (CRATES, CLIENT):
        for path in shape.files(root, ".rs", {"target", "generated"}):
            every.update(implemented(m.group(0)) for m in TRAIT_IMPL.finditer(shape.blank(shape.read(path), shape.RUST_TOKEN)))
    for counts in (real, every):
        for other, trait in alias.items():
            counts[trait] += counts.pop(other, 0) if other != trait else 0
    for trait, places in declared.items():
        path, code, name, start = places[0]
        if len(places) != 1 or real[trait] != 1 or trait.lower() in interfaces:
            continue
        crate, fakes = path.split(os.sep)[0], every[trait] - 1
        if fakes or by.get(trait, ("",))[0] == crate and by[trait] in types:
            yield "seam" if fakes else "lone", f"{crate}::{trait}", sum(1 for _ in methods(code, start)), \
                f"{path}:{code.count(chr(10), 0, name) + 1} " + (f"fakes: {fakes}" if fakes else by[trait][1])


# As `HAND`, for the helpers of test code: (helper, home, code).
TEST_HAND = [(helper, home, re.compile(code)) for helper, home, code in (
    ("eventually", "tidb-goruntime/",
     r'while\b(?:[^{}"]|"[^"\n]*")*?(?:&& (?:std::time::)?Instant::now\(\) < \w+ \{|\{\s*assert!\(\s*(?:std::time::)?Instant::now\(\) < \w+\b[^;]*;)'
     r'\s*[\w:]*(?:sleep\([^;]*\)|yield_now\(\));\s*\}'),
)]


DOUBLE = 50, 1500
DOUBLE_RUN = 20
DOUBLE_SHARE = 0.6
DOUBLE_SHARED = 100
TEST_ITEM = re.compile(r'^( *)(?:pub(?:\([^)]*\))? )?(?:(?:unsafe |async |const )*fn (\w+)|impl\b[^\n{;]*)', re.M)
TEST_TOKEN = re.compile(r'[A-Za-z_]\w*|\d[\w.]*|"[^"\n]*"|[^\s\w]')


CALL = re.compile(r'\b([A-Z]\w+)::(\w+)\(')
VARIANT = re.compile(r'&?(?:\w+::)*([A-Z]\w*::[A-Z]\w*)\(')

# A parameter, as it is or converted to the variant's type.
HANDED = re.compile(r'::\w+\(&?\w+(?:\.(?:try_)?into\(\)|\.to_(?:owned|string|vec)\(\))?(?:\.unwrap_or\([\w:]+\))?\)$')

def arguments(code, at):
    """The arguments of the call whose bracket opens at `at`, and its end."""
    depth, start, found = 0, at + 1, []
    for m in re.compile(r'[][(){},]').finditer(code, at):
        depth += (m.group(0) in '([{') - (m.group(0) in ')]}')
        if depth == 1 and m.group(0) == ',' or depth == 0:
            found.append(re.sub(r'\s+', '', code[start:m.start()]))
            start = m.end()
        if depth == 0:
            break
    # The last one is empty after a comma; a text is blank in `code`.
    return found if found[-1] else found[:-1], start


def longhand():
    """(constructor, number of calls, places) of the calls that spell a constructor out."""
    made, calls, types = {}, collections.defaultdict(list), collections.defaultdict(set)
    for path, _, code in sources(CRATES):
        crate = path.split(os.sep)[0]
        for m in LOCAL_TYPE.finditer(code):
            types[m.group(1)].add(crate)
        own = []
        for m in IMPL.finditer(code):
            header = re.match(r"\s*impl\s+(\w+)\s*\{$", re.sub(r'\s+', ' ', m.group(0)))
            if not header:
                continue
            of = header.group(1)
            for name, at, body in methods(code, m.end() - 1):
                start = code.find('{', at) if body else -1
                if start < 0:
                    continue
                end = shape.close(code, start)
                call = re.match(rf'\s*(?:Self|{of})::(\w+)\(', code[start + 1:end])
                given = re.findall(r'(\w+)\s*:', code[at:start].split('->')[0])
                if not call or 'self' in code[at:start]:
                    continue
                values, close = arguments(code, start + call.end())
                wrapped = [(n, v.group(1)) for n, value in enumerate(values) if (v := VARIANT.match(value))]
                if code[close:end].strip(' \n}') or len(wrapped) != 1 or not HANDED.search(values[wrapped[0][0]]) or any(value not in given for n, value in enumerate(values) if n != wrapped[0][0]):
                    continue
                own.append((start, end))
                made[of, call.group(1), *wrapped[0]] = (crate, f"{of}::{name}")
        for m in CALL.finditer(code):
            if not any(start < m.start() < end for start, end in own):
                values, _ = arguments(code, m.end() - 1)
                for n, value in enumerate(values):
                    if v := VARIANT.match(value):
                        if arguments(value, v.end() - 1)[1] == len(value):
                            calls[m.group(1), m.group(2), n, v.group(1)].append((crate, f"{path}:{code.count(chr(10), 0, m.start()) + 1}"))
    for key, (home, name) in made.items():
        # A type of that name in the caller's own crate is another one.
        places = [place for crate, place in calls[key] if crate == home or crate not in types[key[0]]]
        if len(places) >= 3:
            yield f"{home}::{name}", len(places), " ".join(places[:3])


def test_blocks(bounds):
    """(name, path, line, text, tokens) of the outermost functions and `impl`s of test code whose tokens are in `bounds`."""
    product = {path: code for path, _, code in shape.product_sources(CRATES)}
    for path in shape.files(CRATES, ".rs", {"target", "generated"}):
        with open(path, encoding="utf-8") as handle:
            text = handle.read()
        path = os.path.relpath(path, CRATES)
        code, taken = product.get(path), 0
        for m in TEST_ITEM.finditer(text):
            # The product's code is not blank in `code`.
            if m.start() < taken or code is not None and not code[m.end(1)].isspace():
                continue
            brace, close = text.find('{', m.end()), text.find(f"\n{m[1]}}}\n", m.end())
            # `;` ends a declaration, but not in an array's type.
            if brace < 0 or close < brace or ';' in re.sub(r'\[[^\[\]]*\]', '', text[m.end():brace]):
                continue
            body = [token for line in text[m.start():close].split('\n') if not line.lstrip().startswith('//')
                    for token in TEST_TOKEN.findall(line)]
            if bounds[0] <= len(body) <= bounds[1]:
                taken = close
                file = os.path.basename(path).removesuffix('.rs')
                name = m[2] or ' '.join(m[0].split()[1:])
                yield f"{path.split(os.sep)[0]}/{file}::{name}", path, text.count(chr(10), 0, m.start()) + 1, text[m.start():close], body


def doubles():
    """(key, tokens, places) of the test code that is written in several files."""
    items = [(name, f"{path}:{line}", body) for name, path, line, _, body in test_blocks(DOUBLE)]
    seen = collections.defaultdict(set)
    for which, (_, _, body) in enumerate(items):
        for at in range(len(body) - DOUBLE_RUN + 1):
            seen[hash(tuple(body[at:at + DOUBLE_RUN]))].add(which)
    shared, group = collections.Counter(), list(range(len(items)))
    for which in seen.values():
        # What a hundred items share is a literal's or a call's shape.
        if len(which) <= DOUBLE_SHARED:
            shared.update(itertools.combinations(sorted(which), 2))

    def head(which):
        while group[which] != which:
            which = group[which]
        return which
    file = lambda which: items[which][1].rsplit(':', 1)[0]
    for (one, two), runs in shared.items():
        longest = max(len(items[one][2]), len(items[two][2]))
        if file(one) != file(two) and runs >= DOUBLE_SHARE * (longest - DOUBLE_RUN + 1):
            group[head(two)] = head(one)
    groups = collections.defaultdict(list)
    for which in range(len(items)):
        groups[head(which)].append(which)
    for members in groups.values():
        if len(members) > 1:
            yield (" ".join(sorted({items[which][0].replace(' ', '_') for which in members})),
                   sum(len(items[which][2]) for which in members[1:]), [items[which][1] for which in members])


def go_constants(tree):
    """The names of Go's constants and variables, in lower case."""
    names = set()
    for part in ("pkg", "br", "cmd", "lightning", "dumpling"):
        for path in shape.files(os.path.join(tree, part), ".go", {"testdata"}):
            if not path.endswith("_test.go"):
                code = shape.blank(shape.read(path), shape.GO_TOKEN)
                names.update(name.lower() for name in re.findall(r'^(?:const|var)[ \t]+([A-Za-z]\w*)', code, re.M))
                for m in re.finditer(r'^(?:const|var)[ \t]*\(\n(.*?)^\)', code, re.M | re.S):
                    names.update(name.lower() for name in re.findall(r'^\t([A-Za-z]\w*)', m.group(1), re.M))
    return names


PATTERN_NEXT = re.compile(r'\s*(=>|\|(?!\|)|if\b|=(?![=>]))')


def brackets(code):
    """Of each closing bracket, where it was opened; and the other way round."""
    pairs, stack = {}, []
    for m in re.finditer(r'[(\[{}\])]', code):
        if m.group(0) in '([{':
            stack.append(m.start())
        elif stack:
            pairs[m.start()] = stack.pop()
            pairs[pairs[m.start()]] = m.start()
    return pairs


def in_pattern(code, end, pairs, around):
    """Whether the path that ends at `end` stands in a pattern, not in a value."""
    held = re.match(r'\s*[({]', code[end:end + 200])
    if held and pairs.get(end + held.end() - 1):
        end = pairs[end + held.end() - 1] + 1
    while True:
        if PATTERN_NEXT.match(code, end):
            return True
        opened = around(end)
        if opened is None:
            return False
        before = code[max(opened - 120, 0):opened].rstrip()
        if code[opened] == '{':
            # A field of a struct, or a statement of a block.
            depth, last = 0, opened + 1
            for at in range(opened + 1, end):
                depth += (code[at] in '([{') - (code[at] in ')]}')
                if code[at] == ',' and not depth:
                    last = at + 1
            if not re.match(r'\s*\w+\s*:(?!:)', code[last:end]):
                return False
        elif before.endswith('!'):
            # `matches!(value, PATTERN)`
            depth, comma = 0, False
            for char in code[opened + 1:end]:
                depth += (char in '([{') - (char in ')]}')
                comma |= char == ',' and not depth
            return bool(re.search(r'\b(?:debug_)?(?:assert_)?matches!$', before)) and comma
        end = pairs.get(opened, len(code)) + 1


def unmade(tree):
    """(enum, places) of the variants that no product code makes."""
    enums, bodies = [], collections.defaultdict(list)
    for path, text, code in sources(CRATES):
        for m in ENUM.finditer(code):
            opened, end = m.end() - 1, shape.close(code, m.end() - 1)
            bodies[path].append((m.start(), end))
            head = text[shape.doc_start(text, m.start()):m.start()]
            if re.search(r'Deserialize|FromPrimitive|EnumString|EnumIter', head) or FOR_TESTS.search(f"{path} {m.group(1)}".lower()):
                continue
            chosen = set(re.findall(r'#\[default\]\s*(\w+)', code[opened:end]))
            enums.append((m.group(1), path, text, opened, end, variants(code, opened) - chosen))
    known = {variant for *_, names in enums for variant in names}
    made = collections.defaultdict(set)
    for path, _, code in sources(CRATES):
        alias = {other: name for line in IMPORT.findall(code) for name, other in re.findall(r'(\w+)\s+as\s+(\w+)', line)}
        code = IMPORT.sub(lambda m: re.sub(r'\S', ' ', m.group(0)), code)
        pairs, spans = brackets(code), None
        for m in re.finditer(r'\b[A-Z]\w*\b', code):
            if m.group(0) not in known or any(start < m.start() < end for start, end in bodies[path]):
                continue
            if spans is None:
                opens = sorted((a, b) for a, b in pairs.items() if a < b)
                spans = [a for a, _ in opens]

            def around(at):
                which = bisect.bisect_left(spans, at) - 1
                while which >= 0 and opens[which][1] < at:
                    which -= 1
                return spans[which] if which >= 0 else None

            if not in_pattern(code, m.end(), pairs, around):
                of = re.search(r'(\w+)\s*(?:::<[^>]*>\s*)?(?:<[^<>]*>\s*)?::\s*$', code[max(m.start() - 80, 0):m.start()])
                made[m.group(0)].add(alias.get(of.group(1), of.group(1)) if of else "")
    constants, names = go_constants(tree), {name for name, *_ in enums}
    for name, path, text, opened, end, own in enums:
        first = re.match(r'[A-Z][a-z0-9]*', name)
        places = []
        for variant in own:
            # Made under this name, by itself, or under an alias of the enum.
            if any(of in (name, "Self", "") or of not in names for of in made[variant]):
                continue
            if {variant.lower(), (name + variant).lower(), ((first.group(0) if first else "") + variant).lower()} & constants:
                continue
            at = re.search(rf'^\s*(?:#\[[^\]]*\]\s*)*{variant}\b', shape.blank(text, shape.RUST_TOKEN)[opened:end], re.M)
            places.append(f"{path}:{text.count(chr(10), 0, opened + (at.end() if at else 0)) + 1}:{variant}")
        if places:
            yield f"{path.split(os.sep)[0]}::{name}", sorted(places)


def idle_ports(tree):
    """The `idle` rows, for go-idle-ports.py."""
    return [row for kind, *row in unreached(tree) if kind == "idle"]


# `twin`: words that say the same in a name, and words that say nothing.
MEANS = {"contains": "has", "contain": "has", "holds": "has", "find": "load", "fetch": "load", "read": "load", "make": "build",
         "create": "build", "aggregate": "agg", "aggregates": "agg", "expression": "expr", "expressions": "expr",
         "statement": "stmt", "column": "col", "columns": "col", "condition": "cond", "conditions": "cond",
         "database": "db", "schema": "db"}
SILENT = set("any get function functions func the of a for from".split())
# `int_as_real` is not `real_as_int`.
DIRECTION = {"as", "to", "2", "from", "by"}
# A setter or a constructor names what it takes, not what it does.
BUILDER = re.compile(r'(?:with|new|set|on|try)_')
# The types most functions have in common.
PLAIN = set("mut ref self pub crate dyn impl str String Option Vec Arc Box usize bool u8 Result Name i64 u64 T Self "
            "Fn FnMut FnOnce Into AsRef ToString".split())


def meaning(name):
    """What a name says: its words, in no order unless they give a direction."""
    said = re.sub('^is_', '', name.strip('_').lower()).split('_')
    words = [MEANS.get(word, word) for word in said if word and word not in SILENT]
    words = [word[:-1] if len(word) > 4 and word.endswith('s') else word for word in words]
    words = [word for word in words if word != "expr"] if len(set(words) - {"expr"}) > 1 else words
    return tuple(words if DIRECTION & set(said) else sorted(set(words)))


def signature(code, start, brace):
    """The types a function takes and the one it answers."""
    head = re.sub(r"'\w+", '', code[start:brace])
    opened = end = head.find('(', head.index('fn'))
    depth = 0
    while end < len(head) and (depth or end == opened):
        depth += (head[end] == '(') - (head[end] == ')')
        end += 1
    takes = {word for part in re.findall(r':\s*([^,]*)', head[opened + 1:end - 1]) for word in WORD.findall(part)} - PLAIN
    answers = re.sub(r'\w+::|\s|&|\bOption\b', '', head[end:].split(' where ')[0]).replace("String", "str").replace("Name", "str")
    return takes, answers.split(',')[0]


def twins(tree):
    """(name, place, name, place) of the live functions that say the same."""
    in_go = collections.Counter(
        meaning(re.sub(r'(?<=[a-z0-9])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z])', '_', source.split(' (')[0].split('.')[-1]))
        for owners in go_functions(tree, go_parts(tree)).values() for sources_ in owners.values() for source in sources_)
    functions, live, _ = reached()
    signatures = {f"{path}:{text.count(chr(10), 0, start) + 1}": signature(code, start, brace)
                  for path, text, code, start, _, brace, _ in functions_of(CRATES)}
    groups = collections.defaultdict(list)
    for item in functions:
        if item.place in live and item.lines >= WORDS_LINES and not item.trait and not BUILDER.match(item.name):
            groups[meaning(item.name)].append(item)
    for said, group in groups.items():
        if len(said) < 2 or not max(in_go[said], 1) < len(group) <= IDIOM:
            continue
        for one, two in itertools.combinations(group, 2):
            (takes, answers), (others, answered) = signatures[one.place], signatures[two.place]
            if one.name != two.name and answers == answered and (takes & others or answers and not takes and not others) \
                    and one.name not in two.words and two.name not in one.words:
                yield f"{one.crate}::{one.name}", one.place, f"{two.crate}::{two.name}", two.place


HOME = re.compile(r'(_vec)/.*')
IMPL = re.compile(r'^[ \t]*(?:unsafe\s+)?impl\b([^{};]*)\{', re.M)
OPENS = re.compile(r"\s*/// (?:The )?(?:client-go's |client-go |Go(?:'s| master's| master)? )"
                   r"`(?:[\w/.]+ ?:: ?)?((?:[(*\w)]+\.)*)(\w+)(?:\([^`]*\))?`")
# One function or table: its file (a `_vec` folder is one Go file), its code lines (0
# for a table), its words with their weights, its short texts, the names it uses, the
# type and the trait it belongs to, the Go functions it ports, and whether its comment
# says that it is all of one.
Fact = collections.namedtuple("Fact", "name place crate vendored home lines words texts uses owner trait go whole", defaults=(False,))


def blocks(code):
    """(start, end, type, trait) of the impl blocks of a file."""
    for m in IMPL.finditer(code):
        head = re.sub(r'<[^<>]*>', '', re.sub(r'<[^<>]*>', '', re.sub(r'<[^<>]*>', '', m.group(1).replace('->', ''))))
        trait, _, owner = head.split(' where ')[0].rpartition(' for ')
        last = lambda path: re.sub(r'\W', '', path.strip().split('::')[-1].split(' ')[-1])
        yield m.start(), shape.close(code, m.end() - 1), last(owner), last(trait)


def words(body):
    """The words of a body with their weights, 0 to 1, and its short texts. A
    long list weighs no more than a few calls: the variants of an enum, the
    constants, the fields, the types and the texts have a sum each."""
    weights, lists, enums, texts = {}, collections.defaultdict(set), collections.defaultdict(set), set()
    for i, token in enumerate(body):
        if '"' in token:
            text = token[token.index('"') + 1:token.rindex('"')].strip().lower()
            if len(text) > 1 and re.search('[a-z]', text):
                texts.add('"' + text)
        elif token not in KEYWORDS and token != VARIABLE and "'" not in token and (token[0].isalpha() or token[0] == '_'):
            path = token.split('::')
            word = path[-1].replace('_', '').lower().rstrip('!')
            if path[-1].isupper():
                lists["constant"].add(word)
            elif path[-1][0].isupper():
                (enums[path[0]] if len(path) > 1 else lists["type"]).add(word)
            elif i and body[i - 1] == '.' and body[i + 1:i + 2] not in (['('], [':']):
                lists["field"].add(word)
            else:
                weights[word] = 1.0
    for most, groups in ((LONG_LIST, (*lists.values(), texts)), (SHORT_LIST, enums.values())):
        for group in groups:
            for word in group:
                weights[word] = max(weights.get(word, 0), min(1, most / len(group)))
    return weights, texts


def ports(name, owner, text, doc, go):
    """The Go functions a Rust function ports: the one its comment opens with, or
    its namesake; of the same type if Go has that."""
    flat, owner = name.replace('_', '').lower(), owner.lower()
    m = OPENS.match(text, doc)
    if m and (named := go.get(m.group(2).lower())):
        receiver = re.sub(r'\W', '', m.group(1).rstrip('.').split('.')[-1]).lower()
        return frozenset(named.get(receiver) if receiver in named and receiver else
                         named.get(owner) if owner and owner in named else set().union(*named.values()))
    named = go.get(flat, {})
    if owner and owner in named:
        return frozenset(named[owner])
    return frozenset(set().union(*named.values()) if '_' in name.strip('_') else ())


def related(one, two):
    """Whether two functions are no copies by what they are: parts of one file,
    a caller and its callee, ports of two Go functions (Go evaluates a builtin
    by row and by chunk), or one method of a trait for two types."""
    if one.home == two.home or ("_vec" in one.home) != ("_vec" in two.home):
        return True
    if one.go and two.go and not one.go & two.go and one.vendored == two.vendored:
        return True
    if one.name == two.name:
        # Go writes it as often.
        if len(one.go & two.go) > 1:
            return True
        return any(it.lines <= FORWARD_LINES and it.name in it.uses for it in (one, two)) or bool(
            one.trait and one.trait == two.trait and one.crate == two.crate and one.owner != two.owner)
    return two.name in one.uses or one.name in two.uses


def agree(one, two):
    """Whether two functions name the same thing: one Go function, or one name of
    two words or more. Methods of two types may share both and differ."""
    return not (one.owner and two.owner) and (
        len(one.go & two.go) == len(one.go | two.go) == 1 or one.name == two.name and '_' in one.name.strip('_'))


def overlap(sets, proposed=()):
    """(left, right) -> (weight shared, its share of the two) of the weighted
    word sets that share a rare word, or are `proposed`."""
    counts = collections.Counter(word for one in sets for word in one)
    weigh = {word: math.log(len(sets) / count) for word, count in counts.items()}
    whole = [sum(weigh[word] * share for word, share in one.items()) for one in sets]
    holders = collections.defaultdict(list)
    for which, one in enumerate(sets):
        for word in one:
            if 1 < counts[word] <= COMMON:
                holders[word].append(which)
    pairs = set(proposed)
    rare = collections.Counter()
    for word, group in holders.items():
        for left, right in itertools.combinations(group, 2):
            rare[left, right] += weigh[word] * min(sets[left][word], sets[right][word])
    # A pair that shares little of its rare words shares too little in all.
    pairs.update(key for key, weight in rare.items() if weight >= RARE_SHARE * math.sqrt(whole[key[0]] * whole[key[1]]))
    found = {}
    for left, right in pairs:
        one, two = sorted((sets[left], sets[right]), key=len)
        weight = sum(weigh[word] * min(share, two[word]) for word, share in one.items() if word in two)
        # Nothing is rare in a tree where all sets are the same.
        found[left, right] = weight, weight / (math.sqrt(whole[left] * whole[right]) or 1)
    return found


def rewrites(facts):
    """(left, right, words shared) of the functions that say the same in other
    code. The weight moves with the whole tree, so it is no size to compare."""
    facts = [fact for fact in facts if fact.lines >= WORDS_LINES and fact.words]
    groups = collections.defaultdict(set)
    for which, fact in enumerate(facts):
        groups[fact.name].add(which)
        if len(fact.go) == 1:
            groups[fact.go].add(which)
    proposed = {two for group in groups.values() if len(group) <= IDIOM for two in itertools.combinations(sorted(group), 2)}
    for (left, right), (weight, share) in overlap([fact.words for fact in facts], proposed).items():
        one, two = facts[left], facts[right]
        shared = len(one.words.keys() & two.words.keys())
        bounds = WORDS if shared >= WORDS_DIFFERENT else ()
        if agree(one, two):
            bounds = WORDS_AGREED, *bounds
        if any(weight >= least and share >= part for least, part in bounds) and not related(one, two):
            yield one, two, shared


def lists(facts):
    """(left, right, texts shared) of the tables whose list of texts a function
    or another table holds too."""
    facts = [fact for fact in facts if len(fact.texts) >= LIST_TEXTS]
    holders, shared = collections.defaultdict(list), collections.Counter()
    for which, fact in enumerate(facts):
        for text in fact.texts:
            holders[text].append(which)
    for group in holders.values():
        shared.update(itertools.combinations(group, 2))
    for (left, right), count in shared.items():
        one, two = facts[left], facts[right]
        same = count >= LIST_TEXTS and count >= LIST_SHARE * len(one.texts | two.texts)
        if same and not (one.lines and two.lines) and not related(one, two):
            yield one, two, count


def twin_types(types, declared):
    """(left, right, members shared) of the types that declare one thing twice:
    Go has fewer of them."""
    sets = [{f"{kind} {member.replace('_', '').lower()}": 1.0 for member in members} for _, _, kind, members in types]
    exact, named = collections.defaultdict(list), collections.defaultdict(list)
    for which, (name, _, kind, members) in enumerate(types):
        exact[members].append(which)
        named[name.split("::")[1].lower()].append(which)
    proposed = {two for group in (*exact.values(), *named.values()) if len(group) <= IDIOM
                for two in itertools.combinations(group, 2)}
    for (left, right), (weight, share) in overlap(sets, proposed).items():
        (one, here, kind, members), (two, there, _, others) = types[left], types[right]
        names = [name.split("::")[1].lower() for name in (one, two)]
        in_go = min(len(declared.get(name, ())) for name in names)
        if members == others and kind == "struct" and len(members) >= 5:
            twice = in_go < 2
        # Go's own pair: two packages declare the name, or each name is a Go type.
        elif members == others and names[0] == names[1] and here.split(os.sep)[0] != there.split(os.sep)[0]:
            twice = in_go < 2
        elif in_go > (names[0] == names[1]):
            twice = False
        else:
            twice = any(weight >= least and share >= part for least, part in
                        ((TYPE_MEMBERS, TYPE_NAMED) if names[0] == names[1] else (TYPE_MEMBERS,)))
        if one != two and twice:
            yield left, right, len(sets[left].keys() & sets[right].keys())


def mirrors(types, declared):
    """(struct, the one it repeats, fields shared, place, place)."""
    structs = [(name, place, {member.replace('_', '').lower() for member in members})
               for name, place, kind, members in types if kind == "struct" and not FOR_TESTS.search(place)]
    originals = [each for each in structs if each[0].split("::")[0] in MIRRORED]
    for name, place, fields in structs:
        crate, short = name.split("::")
        if crate in (*MIRRORED, os.path.basename(CLIENT)) or not originals:
            continue
        original, home, others = max(originals, key=lambda each: (len(each[2] & fields), -len(each[2]), each[0]))
        shared = len(others & fields)
        ours = short.lower() in declared and short != original.split("::")[1]
        if shared >= max(MIRROR_FIELDS, MIRROR_SHARE * len(fields)) and not ours:
            yield name, original, shared, place, home


def messages():
    """The generated protobuf messages: (name, place, fields)."""
    for root in (CRATES, CLIENT):
        for path in shape.files(root, ".rs", {"target"}):
            if f"{os.sep}generated{os.sep}" in path:
                code = shape.blank(shape.read(path), shape.RUST_TOKEN)
                for m in TYPE.finditer(code):
                    if m.group(1) == "struct":
                        inside = code[m.end():shape.close(code, m.end() - 1) - 1]
                        fields = {f.group(1) for f in re.finditer(r'^\s*pub (?:r#)?(\w+):', inside, re.M)}
                        yield m.group(2), f"{os.path.relpath(path, os.path.dirname(root))}:{code.count(chr(10), 0, m.start()) + 1}", fields


def owners(declared):
    """(name, places): the types of this name are more than Go's."""
    places, words = collections.defaultdict(list), {}
    for path, _, code in sources(CRATES):
        if not FOR_TESTS.search(path):
            for m in TYPE_ITEM.finditer(code):
                name = m.group(2).lower()
                words[name] = max(words.get(name, 0), len(re.findall(r'[A-Z]+(?![a-z])|[A-Z][a-z0-9]*', m.group(2))))
                places[name].append(f"{path}:{code.count(chr(10), 0, m.start()) + 1}")
    for name, here in places.items():
        if words[name] >= 2 and name in declared and len(here) > len(declared[name]):
            yield name, here


def protobuf_copies(types, declared):
    """(struct, the message it repeats, fields shared, place, place)."""
    known = [each for each in messages() if len(each[2]) >= 2]
    for name, place, kind, members in types:
        short = name.split("::")[1]
        if kind != "struct":
            continue
        fields, best = set(members), ()
        for message, home, theirs in known:
            shared, named = len(fields & theirs), short.lower() == message.lower()
            if short.lower() in declared and not named:
                continue
            if (fields == theirs and shared >= PROTO_ALL
                    or shared >= PROTO_BOTH[0] and shared >= PROTO_BOTH[1] * len(fields | theirs)
                    or shared >= PROTO_OWN[0] and shared >= PROTO_OWN[1] * len(fields)):
                best = max(best, (named, shared / len(fields | theirs), shared, message, home))
        if best:
            yield name, best[3], best[2], place, best[4]


ENUM = re.compile(r'^[ \t]*(?:pub(?:\([^)]*\))?\s+)?enum\s+(\w+)[^;{(]*\{', re.M)
# `One::Variant(..) => Other::Variant`, the second inside `Ok(`, `Some(` or a block.
ARM = re.compile(r'\b(\w+)::([A-Z]\w*)\s*(?:\([^()=]*(?:\([^()=]*\)[^()=]*)*\)|\{[^{}=]*\})?\s*=>\s*(?:\{\s*)?'
                 r'(?:(?:Ok|Some|Err)\()?(?:\w+::)*(\w+)::([A-Z]\w*)\b')


def variants(code, opened):
    """The variants of the enum whose body opens at `opened`."""
    body, depth = [], 0
    for char in code[opened + 1:shape.close(code, opened)]:
        depth -= char in '})]'
        if not depth and char not in '})]':
            body.append(char if char not in '{([' else ' ')
        depth += char in '{(['
    return {m.group(1) for part in ''.join(body).split(',') if (m := re.search(r'([A-Z]\w*)\s*(?:=[^=]*)?$', part.strip()))}


def casts(declared):
    """(enum, enum, variants turned, places) of the enums written twice."""
    enums, turned = collections.defaultdict(list), collections.defaultdict(dict)
    for path, _, code in sources(CRATES):
        for m in ENUM.finditer(code):
            enums[m.group(1)].append(variants(code, m.end() - 1))
    for path, text, code, start, _, brace, end in functions_of(CRATES):
        owner = next((owner for first, last, owner, _ in blocks(code) if first < start < last), "") if "Self::" in code[brace:end] else ""
        arms = collections.defaultdict(set)
        for one, variant, two, other in ARM.findall(code, brace, end):
            one, two = (owner if name == "Self" else name for name in (one, two))
            if variant == other and one != two:
                arms[tuple(sorted((one, two)))].add(variant)
        for names, same in arms.items():
            if len(same) >= CAST_VARIANTS and all(name in enums for name in names):
                turned[names][f"{path}:{text.count(chr(10), 0, start) + 1}"] = len(same)
    for (one, two), places in turned.items():
        alike = any(len(left & right) >= max(CAST_VARIANTS, CAST_SHARE * max(len(left), len(right)))
                    for left in enums[one] for right in enums[two])
        in_go = one.lower() in declared and two.lower() in declared
        if len(places) > 1 or alike and not in_go:
            yield one, two, max(places.values()), sorted(places)


# `struct Name(u8);`, whose values are constants of `impl Name`, as Go writes one.
WRAPPER = re.compile(r'^[ \t]*(?:pub(?:\([^)]*\))?\s+)?struct\s+(\w+)\s*\([^;{}]*\)\s*;', re.M)
VALUE = re.compile(r'\bconst\s+(\w+)\s*:\s*(\w+)\s*=')


def constants(code):
    """(place, name, values) of the enums of a file, and of its wrappers with
    constants, a value named as in either: `SystemTime` is `SYSTEM_TIME`."""
    plain = lambda names: frozenset(name.replace('_', '').lower() for name in names)
    for m in ENUM.finditer(code):
        yield m.start(1), m.group(1), plain(variants(code, m.end() - 1))
    wrappers = {m.group(1): m.start(1) for m in WRAPPER.finditer(code)}
    values = collections.defaultdict(set)
    if wrappers:
        inside = [(first, last, owner) for first, last, owner, trait in blocks(code) if owner in wrappers and not trait]
        for m in VALUE.finditer(code):
            owner = next((owner for first, last, owner in inside if first < m.start() < last), m.group(2))
            if owner in wrappers and m.group(2) in ("Self", owner):
                values[owner].add(m.group(1))
    for name, names in values.items():
        yield wrappers[name], name, plain(names)


def bare(name, named):
    """The variants without the words of the enum's own name: `SemiJoin` of `JoinType` is `Semi`."""
    own = "|".join(word.lower() for word in re.findall(r'[A-Z][a-z0-9]{2,}', name))
    return {re.sub(rf'^(?:{own})+|(?:{own})+$', '', each) or each for each in named} if own else named


def alike_enums(declared):
    """(enum, enum, variants shared, place, place) of the enums that model one thing."""
    enums = []
    for root in (CRATES, CLIENT):
        for path, text, code in sources(root):
            for start, name, same in constants(code):
                if len(same) >= ENUM_VARIANTS:
                    enums.append((name, f"{path}:{text.count(chr(10), 0, start) + 1}", same, bare(name, same)))
    for (one, here, left, plain), (two, there, right, simple) in itertools.combinations(enums, 2):
        shared = max(len(left & right), len(plain & simple))
        if shared >= max(ENUM_VARIANTS, ENUM_SHARE * max(len(left), len(right))) and not (
                one.lower() in declared and two.lower() in declared and one != two):
            yield one, two, shared, here, there


TEXTS = r'(?:b?"[^"\n]*"\s*\|\s*)*b?"[^"\n]*"'
NAMED = r'(?:\w+::)*([A-Za-z_]\w*)'
# `"text" | "text" => Name`, `("text", Name)`, no call's arguments, and
# `Name(..) => "text"`.
ROW_FORMS = (
    ("reads", re.compile(rf'({TEXTS})\s*(?:if [^=]*)?=>\s*(?:\{{\s*)?(?:(?:Some|Ok|return)\b\s*\(?)?\s*{NAMED}'), (1, 2)),
    ("reads", re.compile(rf'(?<![\w!])\(\s*({TEXTS})\s*,\s*{NAMED}\s*\)'), (1, 2)),
    ("writes", re.compile(rf'{NAMED}\s*(?:\([^()]*\)|\{{[^{{}}]*\}})?\s*=>\s*(?:\{{\s*)?(?:[\w.]+!?\(\s*)*({TEXTS})'), (2, 1)),
    ("writes", re.compile(rf'(?<![\w!])\(\s*{NAMED}\s*,\s*({TEXTS})\s*\)'), (2, 1)),
)
NO_NAME = {"none", "true", "false", "return", "self", "if", "match", "let", "err", "_", "format", "vec", "unreachable"}


def rows_of(body):
    """The rows of the tables of a function: (direction, text, name)."""
    found = set()
    for way, form, (said, name) in ROW_FORMS:
        for m in form.finditer(body):
            if m.group(name).lower() not in NO_NAME:
                found |= {(way, each.lower(), m.group(name).lower()) for each in re.findall(r'"([^"\n]*)"', m.group(said)) if each}
    return found


def alike_tables():
    """(function, function, rows shared, place, place) of one table written twice."""
    tables, holders = [], collections.defaultdict(list)
    for path, text, _, start, name, brace, end in functions_of(CRATES):
        if len(rows := rows_of(text[brace:end])) >= ROWS:
            for row in rows:
                holders[row].append(len(tables))
            tables.append((f"{path.split(os.sep)[0]}::{name}", f"{path}:{text.count(chr(10), 0, start) + 1}", len(rows)))
    shared = collections.Counter(both for held in holders.values() if len(held) <= ROW_COMMON for both in itertools.combinations(held, 2))
    for (left, right), size in shared.items():
        (one, here, some), (two, there, others) = tables[left], tables[right]
        if size >= max(ROWS, ROWS_SHARE * min(some, others)):
            yield one, two, size, here, there


def pair(one, two, here="", there=""):
    """The key of two copies; same-named ones of a crate add their files."""
    if one == two and here:
        one, two = (f"{name}@{os.path.basename(place.split(':')[0])}" for name, place in ((one, here), (two, there)))
    return " ".join(sorted((one, two)))


def matched_everywhere():
    """(enum, functions, places) of the enums whose cases each caller answers by hand."""
    for root in (CRATES, CLIENT):
        enums, hits = collections.defaultdict(list), collections.defaultdict(list)
        for path, text, code in sources(root):
            crate = path.split(os.sep)[0]
            for m in ENUM.finditer(code):
                if len(named := variants(code, m.end() - 1)) >= MATCH_VARIANTS:
                    enums[crate].append((m.group(1), f"{path}:{text.count(chr(10), 0, m.start(1)) + 1}", named))
        impls = {}
        for path, text, code, start, name, brace, end in functions_of(root):
            crate = path.split(os.sep)[0]
            if path not in impls:
                impls[path] = list(blocks(code))
            owner = next((owner for first, last, owner, _ in impls[path] if first < start < last), "")
            said = set(re.findall(r'\b[A-Z]\w*', code[brace:end]))
            for enum, declared, named in enums[crate]:
                if owner != enum and enum in said and len(named & said) >= MATCH_SHARE * len(named):
                    hits[f"{crate}::{enum}", declared].append(f"{path}:{text.count(chr(10), 0, start) + 1}")
        for (enum, declared), places in hits.items():
            if len(places) >= MATCHES:
                yield enum, len(places), " ".join([declared, *places])


LITERAL = re.compile(r'(?<![\w>])(?:\w+::)*([A-Z]\w*)\s*\{')
READS = re.compile(r'\W*(\w+)((?:\s*\.\s*\w+(?:\(\))?\??)+)')


def filled():
    """(struct and function, fields, place) of the structs a function fills from
    the members of one other value."""
    flat = lambda name: name.replace('_', '').lower()
    for root in (CRATES, CLIENT):
        structs, impls = collections.defaultdict(set), {}
        for path, _, code in sources(root):
            for m in TYPE.finditer(code):
                if m.group(1) == "struct":
                    structs[m.group(2)].add(path.split(os.sep)[0])
        for path, text, code, start, name, brace, end in functions_of(root):
            if path not in impls:
                impls[path] = list(blocks(code))
            owner = next((owner for first, last, owner, _ in impls[path] if first < start < last), "")
            for m in LITERAL.finditer(code, brace, end):
                struct = owner if m.group(1) == "Self" else m.group(1)
                if struct not in structs:
                    continue
                body, depth, fields = "", 0, []
                for char in code[m.end():shape.close(code, m.end() - 1) - 1] + ',':
                    depth -= char in ')]}'
                    if char == ',' and not depth:
                        fields.append(body.strip())
                        body = ""
                    else:
                        body += char
                    depth += char in '([{'
                fields = [field for field in fields if field and not field.startswith('..')]
                sources_of = collections.Counter()
                for field in fields:
                    member, _, value = field.partition(':')
                    if (read := READS.match(value)) and flat(member.strip()) in flat(read.group(2)):
                        sources_of[read.group(1)] += 1
                (value, size), = sources_of.most_common(1) or (("", 0),)
                if size >= max(FILL_FIELDS, FILL_SHARE * len(fields)) and not (value == "self" and struct == owner):
                    yield f"{path.split(os.sep)[0]}::{struct}@{name}", size, f"{path}:{text.count(chr(10), 0, m.start()) + 1}"


def ported_twice(facts):
    """The pairs of functions of two files that each say they are all of one Go function."""
    groups = collections.defaultdict(list)
    for fact in facts:
        if fact.whole and len(fact.go) == 1 and fact.lines >= PORT_LINES:
            groups[fact.vendored, *fact.go].append(fact)
    for group in groups.values():
        for one, two in itertools.combinations(group, 2):
            if one.place.split(':')[0] != two.place.split(':')[0] and two.name not in one.uses and one.name not in two.uses:
                yield one, two


def copies(tree):
    """(kind, key) -> (size, where)."""
    spans = collections.defaultdict(list)
    functions, plains, names, texts = [], [], collections.defaultdict(dict), collections.defaultdict(dict)
    go, facts, impls, writers = go_functions(tree, go_parts(tree)), [], {}, collections.defaultdict(set)
    their_go = go_functions(tree, client_go(tree))
    for path, text, code, start, name, brace, end in itertools.chain(functions_of(CRATES), functions_of(CLIENT)):
        body, plain, messages = tokens(text[brace:end])
        spans[path].append((brace, end))
        crate = path.split(os.sep)[0]
        place = f"{path}:{text.count(chr(10), 0, start) + 1}"
        functions.append((f"{crate}::{name}", place, body))
        plains.append(plain)
        if path not in impls:
            impls[path] = list(blocks(code))
        owner, trait = next(((owner, trait) for first, last, owner, trait in impls[path] if first < start < last), ("", ""))
        weights, short = words(body)
        vendored = crate == os.path.basename(CLIENT)
        facts.append(Fact(name, place, crate, vendored, HOME.sub(r"\1", path), shape.code_lines(code, start, end), weights, short,
                          {token.split('::')[-1] for token in body}, owner, trait,
                          ports(name, owner, text, shape.doc_start(text, start), their_go if vendored else go),
                          bool((m := OPENS.match(text, shape.doc_start(text, start))) and text[m.end()] in ".:\n")))
        if '_' in name and len(body) >= NAME_FLOOR and not code[code.rfind('\n', 0, start) + 1:start + 1][:1].isspace():
            names[name].setdefault(crate, place)
        for each in messages:
            texts[each].setdefault(crate, place)
            if crate != os.path.basename(CLIENT) and not each.startswith(FAILPOINT):
                writers[each].add(place)
    tables, types = tables_and_types(spans)
    packages, go_texts, go_times = go_side(tree)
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

    # The same work in other words, and the same list of texts.
    for name, place, body in tables:
        crate, name = name.split("::")
        facts.append(Fact(name, place, crate, False, place.split(':')[0], 0, {}, words(body)[1], set(), "", "", frozenset()))
    for kind, pairs in (("words", rewrites(facts)), ("list", lists(facts))):
        for one, two, size in pairs:
            left, right = (f"{each.crate}::{each.name}" for each in (one, two))
            if not any((other, key) in found for other in KINDS[:KINDS.index(kind)]
                       for key in (pair(left, right), pair(left, right, one.place, two.place))):
                key = kind, pair(left, right, one.place, two.place)
                found[key] = max(found.get(key, (0, "")), (size, f"{one.place} {two.place}"))

    # One type declared twice.
    declared = go_types(tree)
    for left, right, size in twin_types(types, declared):
        (one, here, *_), (two, there, *_) = types[left], types[right]
        key = "type", pair(one, two, here, there)
        found[key] = max(found.get(key, (0, "")), (size, f"{here} {there}"))

    # A struct of the model written again.
    for one, two, size, here, there in mirrors(types, declared):
        if ("type", pair(one, two, here, there)) not in found:
            found["mirror", f"{one} {two}"] = size, f"{here} {there}"

    # A protobuf message written again.
    for one, message, size, here, there in protobuf_copies(types, declared):
        found["proto", f"{one} {message}"] = size, f"{here} {there}"

    # A Go type with more than one owner.
    for name, places in owners(declared):
        found["owner", name] = len(places), " ".join(places)

    # An enum written again, and turned into the first.
    for one, two, size, places in casts(declared):
        found["cast", f"{one} {two}"] = size, " ".join(places)

    # An enum written again, converted or not.
    for one, two, size, here, there in alike_enums(declared):
        key = pair(one, two, here, there)
        if not any((kind, each) in found for kind in ("type", "cast") for each in (key, pair(one, two))):
            found["enum", key] = max(found.get(("enum", key), (0, "")), (size, f"{here} {there}"))

    # A table of texts and names written again.
    for one, two, size, here, there in alike_tables():
        keys = pair(one, two), pair(one, two, here, there)
        if not any((kind, key) in found for kind in KINDS for key in keys):
            found["rows", keys[1]] = size, f"{here} {there}"
    for enum, size, places in matched_everywhere():
        found["match", enum] = size, places

    # A struct that says again what another value says.
    for key, size, place in filled():
        found["fill", key] = max(found.get(("fill", key), (0, "")), (size, place))

    # One Go function, ported whole in two places.
    for one, two in ported_twice(facts):
        keys = [pair(f"{one.crate}::{one.name}", f"{two.crate}::{two.name}", *places) for places in ((), (one.place, two.place))]
        if not any((kind, key) in found for kind in KINDS for key in keys):
            found["port", keys[1]] = min(one.lines, two.lines), f"{one.place} {two.place}"

    # A piece of two functions of one crate.
    for (left, right), size in shared_runs(functions, PART_RUN, PART_NAMES).items():
        (one, here, _), (two, there, _) = functions[left], functions[right]
        if size < PART or one.split("::")[0] != two.split("::")[0]:
            continue
        keys = pair(one, two), pair(one, two, here, there)
        if not any((kind, key) in found for kind in KINDS for key in keys) and not go_shares(tree, facts[left].go, facts[right].go):
            found["part", keys[1] if one == two else keys[0]] = size, f"{here} {there}"

    for run, holders in idioms(functions):
        found["idiom", run.replace('\t', ' ')] = len(holders), " ".join(functions[which][1] for which in sorted(holders)[:4])

    for path, text, code, start, name, brace, end in functions_of(CRATES):
        crate = path.split(os.sep)[0]
        for helper, home, only, by_hand in HAND:
            if name != helper and not path.startswith(home) and only in ("", crate):
                if times := len(by_hand.findall(text, brace, end)):
                    key = "hand", f"{helper} {crate}::{name}@{os.path.basename(path)}"
                    found[key] = times + found.get(key, (0,))[0], f"{path}:{text.count(chr(10), 0, start) + 1}"

    for name, path, line, text, _ in test_blocks((0, math.inf)):
        for helper, home, by_hand in TEST_HAND:
            if not path.startswith(home) and (times := len(by_hand.findall(text))):
                found["hand", f"{helper} {name}"] = times, f"{path}:{line}"

    for (name, crate), places in standard_library().items():
        found["std", f"{name} {crate}"] = len(places), " ".join(places)

    for one, here, two, there in twins(tree):
        key = pair(one, two, here, there)
        if not any((kind, key) in found for kind in KINDS):
            found["twin", key] = 1, f"{here} {there}"

    for kind, name, place, lines, live in unreached(tree):
        where = f"{place} live: {' '.join(live[:3]) or 'none'}" if kind == "idle" else place
        found[kind, name] = max(found.get((kind, name), (0, "")), (lines, where))

    for name, places in unmade(tree):
        if ("dead", name) not in found:
            size, where = found.get(("unmade", name), (0, ""))
            found["unmade", name] = size + len(places), " ".join([*where.split(), *places])

    for name, places in spare():
        found["spare", name] = len(places), " ".join(places)

    interfaces = go_interfaces(tree)
    for name, size, place in relays(interfaces):
        size_so_far, where = found.get(("relay", name), (0, ""))
        found["relay", name] = size_so_far + size, f"{where} {place}".strip()
    for name, size, place in hidden():
        found["hidden", name] = size, place
    for kind, name, size, place in seams(interfaces):
        found[kind, name] = size, place

    for name, size, places in longhand():
        found["longhand", name] = size, places

    for name, size, places in doubles():
        found["double", name] = size, " ".join(places)

    for kind, seen, allowed in (
        ("name", names, lambda name: len(packages.get(name.replace('_', '').lower(), ()))),
        ("text", texts, lambda text: len(go_texts.get(text, ()))),
    ):
        for key, crates in seen.items():
            if len(crates) > max(allowed(key), 1):
                found[kind, key.replace('\t', ' ')] = len(crates), " ".join(sorted(crates.values()))

    # A message of one Go function, written by several.
    for said, places in writers.items():
        key = said.replace('\t', ' ')
        if len(places) > max(go_times[said], 1) and ("text", key) not in found:
            found["again", key] = len(places), " ".join(sorted(places))

    # The Go function that is ported twice, if it is one.
    ported = {fact.place: fact.go for fact in facts}
    for (kind, key), (size, where) in list(found.items()):
        if kind not in ("type", "mirror", "proto", "owner", "cast", "enum", "match", "fill", "text", "again", "part", "idiom", "hand", "std", "twin", "idle", "dead", "unmade", "spare", "relay", "hidden", "seam", "lone", "longhand", "double"):
            sides = [go for place in where.split() if (go := ported[place])]
            if kind != "name" and len(sides) == 2 and go_copies(tree, *sides):
                del found[kind, key]
                continue
            source = sides and (set.intersection(*map(set, sides)) or set().union(*sides))
            if source and len(source) == 1:
                found[kind, key] = size, f"{where} Go: {min(source)}"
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


def describe(kind, key, size, where, known):
    """One new copy: each place on its own line, and the Go function."""
    where, _, source = where.partition(" Go: ")
    lines = [f"{kind}: {key}: {size}, baseline {known}"]
    lines += [where] if kind == "idle" else where.split()
    return "\n    ".join(lines + ([f"Go: {source}"] if source else []))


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
        if NO_REASON.search(rest[3]):
            sys.exit("go-copy-audit: code that stands inside its caller is a copy too: call the function there")
        baseline[rest[1], rest[2]] = found[rest[1], rest[2]][0], rest[3].replace('\t', ' ')
        return store(baseline)
    if option == "--adopt":
        store({k: (size, baseline.get(k, (0, ""))[1]) for k, (size, _) in found.items()})
        return print(f"go-copy-audit: baseline written, {len(found)} entries, {sum(1 for k in found if k not in baseline)} new")
    first = not os.path.exists(BASELINE)
    worse = [(k, v) for k, v in sorted(found.items()) if v[0] > baseline.get(k, (0,))[0] * SLACK]
    if worse and not first:
        for (kind, key), (size, where) in worse:
            print(describe(kind, key, size, where, baseline.get((kind, key), ("none",))[0]))
        sys.exit("go-copy-audit: call the implementation that exists instead of writing it again (move it to the lowest crate "
                 "both can use); remove or call an idle port. For two that must differ: --accept KIND KEY REASON")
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

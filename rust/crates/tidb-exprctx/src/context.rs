// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Evaluation errors and the current column/session resolver seam.
//!
//! This remains the deliberately narrow predecessor of TiDB's expression
//! evaluation context. It owns no scalar representation; every value crossing
//! the seam is the dependency-leaf [`tidb_datatype::Datum`].

use std::borrow::Cow;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use tidb_datatype::Datum;

/// What the first optimization round tells Go `planner.optimize` about the
/// alternative rounds worth trying: Go `StatementContext`'s
/// `AlternativeLogicalPlan*` signals and the plan builder's
/// `predicateMatch` / `nonViableFTSMatch` marks.
#[derive(Debug, Default)]
pub struct AlternativeLogicalPlanSignals {
    /// Go `StmtCtx.SkipAlternativeLogicalPlans`: a rebuild would evaluate
    /// again what may be evaluated only once.
    pub skip_rounds: AtomicBool,
    /// Go `StmtCtx.AlternativeLogicalPlanDecorrelatedApply`.
    pub decorrelated_apply: AtomicBool,
    /// Go `StmtCtx.AlternativeLogicalPlanSameOrderIndexJoin`.
    pub same_order_index_join: AtomicBool,
    /// Go `StmtCtx.AlternativeLogicalPlanOrderAwareJoinReorder`.
    pub order_aware_join_reorder: AtomicBool,
    /// Go `StmtCtx.AlternativeLogicalPlanPreferCorrelate`.
    pub prefer_correlate: AtomicBool,
    /// Go `StmtCtx.AlternativeLogicalPlanSemiJoinRewrite`.
    pub semi_join_rewrite: AtomicBool,
    /// Go `StmtCtx.AlternativeLogicalPlanGreedyOutputRows`, an
    /// [`AlternativeRoundState`] value.
    pub greedy_output_rows: AtomicU8,
    /// Go `StmtCtx.AlternativeLogicalPlanMixedStorageEngines`.
    pub mixed_storage_engines: AtomicBool,
    /// Go `StmtCtx.AlternativeLogicalPlanMissingTiFlashPath`.
    pub missing_tiflash_path: AtomicBool,
    /// Go `StmtCtx.AlternativeLogicalPlanHasStoreTypeHint`.
    pub has_store_type_hint: AtomicBool,
    /// Go `StmtCtx.AlternativeLogicalPlanFTSLikeFallback`.
    pub fts_like_fallback: AtomicBool,
    /// Go `StmtCtx.AlternativeLogicalPlanHasPredicateContextMatch`.
    pub has_predicate_context_match: AtomicBool,
    /// Go `PlanBuilder.MarkPredicateMatch` / `HasPredicateMatch`.
    pub predicate_match: AtomicBool,
    /// Go `PlanBuilder.MarkNonViableFTSMatch` / `HasNonViableFTSMatch`.
    pub non_viable_fts_match: AtomicBool,
}

/// Go `stmtctx.AlternativeRoundState`: the state of an alternative logical
/// plan round that the first round arms and that changes how the plan is
/// built while it runs.
pub struct AlternativeRoundState;

impl AlternativeRoundState {
    /// Go `AlternativeRoundNone`: the first round did not arm the round.
    pub const NONE: u8 = 0;
    /// Go `AlternativeRoundEligible`: the first round armed the round, so it
    /// runs after the first round.
    pub const ELIGIBLE: u8 = 1;
    /// Go `AlternativeRoundActive`: the round is building its plan.
    pub const ACTIVE: u8 = 2;
}

impl AlternativeLogicalPlanSignals {
    /// Go `StatementContext.MarkAlternativeLogicalPlanGreedyOutputRows`:
    /// records that the current build found a greedy join group for the
    /// greedy-output-rows round. An active round stays active.
    pub fn mark_greedy_output_rows(&self) {
        let _ = self.greedy_output_rows.compare_exchange(
            AlternativeRoundState::NONE,
            AlternativeRoundState::ELIGIBLE,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }
}

pub use tidb_variable::vars::CurrentTso;

/// Why an expression could not be evaluated in the supported domain.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EvalError {
    /// The expression uses a construct outside the currently ported domain.
    Unsupported(&'static str),
    /// Go `plannererrors.ErrBadField` (1054): a column path no visible
    /// schema resolves, carried AS WRITTEN (dot-joined). The clause name Go
    /// appends (`clauseMsg`, `planbuilder.go:132`) belongs to the resolving
    /// caller; renderers without one use Go's `expressionClause` spelling.
    UnknownColumn(String),
    /// Go `plannererrors.ErrBadField` (1054) with the clause the name was
    /// written in (`clauseMsg`), so the renderer prints
    /// `Unknown column 'x' in 'order clause'` rather than Go's
    /// `expressionClause` default.
    UnknownColumnInClause(String, &'static str),
    /// Go `expression.ErrFunctionNotExists` (1305).
    FunctionNotExists(String),
    /// Go `plannererrors.ErrNoDB` (1046), raised before 1305 when resolving an
    /// unknown function with no current database.
    NoDatabaseSelected,
    /// Go `expression.ErrOperandColumns` (1241): the right row operand does
    /// not contain the number of columns required by the left operand.
    OperandColumns(usize),
    /// Go `ErrWrongParamcountToNativeFct` (1582).
    WrongParameterCount(&'static str),
    /// Go `ErrWrongArguments` (1210), with the source-formatted argument
    /// description.
    IncorrectArguments(String),
    /// Go ErrInvalidGroupFuncUse (1111).
    InvalidGroupFuncUse,
    /// Go ErrInvalidNumberOfArgs (3601) for GROUPING's 64-argument limit.
    TooManyGroupingArguments,
    /// Go ErrFieldInGroupingNotGroupBy (3602), with zero-based argument index.
    FieldInGroupingNotGroupBy(usize),
    /// Go `types.ErrTooBigPrecision` (1426): a clock function's
    /// fractional-seconds argument exceeds `MaxFsp`, raised at evaluation
    /// time (`pkg/expression/builtin_time.go:2730` and siblings).
    TooBigFsp {
        /// The requested fractional-seconds precision.
        fsp: i64,
        /// The clock function's own name (`now`, `curtime`, ...).
        function: &'static str,
    },
    /// A source-owned advisory-lock error with its exact MySQL code/message.
    AdvisoryLock {
        /// MySQL error number (3057, 3058, or a backend error code).
        code: u16,
        /// Client-visible message.
        message: String,
    },
    /// Go `types.ErrOverflow` / MySQL 1690 for a builtin-owned range check.
    DataOutOfRange {
        /// The value class printed before "value is out of range".
        value: &'static str,
        /// The expression/function printed inside quotes.
        expression: String,
    },
    /// A binary operation reached the evaluator with an operand pair that no
    /// domain dispatch claims.
    ///
    /// This is deliberately an error rather than a panic. The catch-all it
    /// replaces asserted that the dispatches above it were exhaustive, and
    /// that assertion was FALSE TWICE in production paths -- once for
    /// `Float32` (a `FLOAT` column compared with an integer) and once for
    /// `Json` (`MIN` over a json column, TiDB issue 31640). Each time a
    /// single user query aborted the whole process, killing every other
    /// connection. A statement-level error is a far cheaper way to learn the
    /// same fact.
    ///
    /// Both kinds are carried because the identity of the unhandled kind is
    /// the entire diagnostic value; a fixed string names neither.
    UnsupportedOperandPair(tidb_datatype::DatumKind, tidb_datatype::DatumKind),
    /// Go `types.VectorFloat32` returns a value-domain error for an invalid
    /// vector operation (for example unequal dimensions or an elementwise
    /// overflow). The text is the source operation's diagnostic, which SQL
    /// exposes as a generic execution error rather than changing it into an
    /// unrelated arithmetic-overflow class.
    Vector(String),
    /// A Go error that is no `terror` (a `strconv` failure returned as is),
    /// which SQL reports as a generic execution error (1105) with its text.
    Raw(String),
    /// An integer literal did not fit the supported integer domain.
    IntOverflow,
    /// A floating-point arithmetic result overflowed to infinity.
    FloatOverflow,
    /// A fixed-point decimal operation exceeded MyDecimal's source buffer.
    DecimalOverflow,
    /// A `NEXTVAL`/`LASTVAL`/`SETVAL` failed at runtime. Both cases carry the
    /// sequence's qualified name because both of TiDB's messages print it.
    Sequence(SequenceEvalError),
    /// Go `ErrDivisionByZero` (1365) raised at error level.
    DivisionByZero,
    /// Go `errWarnAllowedPacketOverflowed` (1301) raised at ERROR level,
    /// which `handleAllowedPacketOverflowed` does for a statement with
    /// neither `TruncateAsWarning` nor `IgnoreTruncateErr` -- a strict
    /// `INSERT`. Carries the fully formatted message, which is the same text
    /// the warning spelling appends.
    AllowedPacketOverflowed(String),
    /// go raises `ErrNotSupportedYet` (1235) for functions whose classes are
    /// registered but refuse to build outside their hosting feature, and for
    /// the forms `CAST(... AS ... ARRAY)` declines, whose text names a type.
    NotImplemented(std::borrow::Cow<'static, str>),
    /// Go `types.ErrWrongValueForType` (1411): a builtin argument carries a
    /// value of the wrong shape for its type. The three fields render go's
    /// `Incorrect %s value: '%.200s' for function %s`.
    WrongValueForType {
        /// The value class go names (`uuid`, ...).
        value_class: &'static str,
        /// The offending source text.
        value: String,
        /// The builtin's own name.
        function: &'static str,
    },
    /// go `types.ErrTruncatedWrongVal` (1292) raised at error level, carrying
    /// the already-formatted message body. A SELECT never reaches this arm --
    /// `ResetContextOfStmt` gives it `WithTruncateAsWarning(true)` with no
    /// mode input -- but a strict `INSERT` does, so the condition needs an
    /// error spelling as well as a warning one.
    TruncatedWrongValue(String),
    /// An original datatype error, retaining its registered SQL identity.
    Conversion(tidb_terror::TerrorError),
    /// Go `expression.ErrCutValueGroupConcat` (1260) raised when
    /// `GROUP_CONCAT` exceeds `group_concat_max_len` in a statement whose
    /// truncate policy is `Error`. Reads and non-strict writes instead append
    /// the same error as a warning. Holds the argument's text.
    GroupConcatCut(String),
    /// A `json`-class error that carries its own MySQL error code.
    Json(JsonError),
    /// Go `exprctx.ErrParamIndexExceedParamCounts`, raised by GETPARAM when
    /// a plan-cache parameter index is outside the statement's parameter
    /// list. The error has no dynamic payload; its exact message is the
    /// package-level sentinel's whole contract.
    ParamIndexExceedParamCounts,
    /// Go `types.ErrWrongValue` (1292) / `ErrWrongValue2` (1525) raised while
    /// BUILDING a typed temporal literal (`DATE 'lit'`, `TIMESTAMP 'lit'`).
    /// Unlike the cast of the same text, these reject the whole statement --
    /// see `tidb_expr::time_literal` for the three ways the literal differs from
    /// the cast. The code is carried because this one syntax raises both.
    WrongTemporalLiteral {
        /// The MySQL error number, 1292 or 1525.
        code: u16,
        /// The fully formatted message body.
        message: String,
    },
    /// A source-owned MySQL error raised while validating an expression's
    /// declared type before evaluation (for example `DECIMAL(M,D)` or a
    /// temporal fractional precision). The code and text are both fixed by
    /// TiDB's preprocessing contract.
    InvalidTypeDeclaration {
        /// The MySQL error number.
        code: u16,
        /// The fully formatted message body.
        message: String,
    },
    /// Go `collate.ErrIllegalMix2Collation`/`ErrIllegalMix3Collation` (1267):
    /// the operands of one operation carry collations that cannot be
    /// aggregated, and no explicit `COLLATE` clause resolves the tie. Carries
    /// the fully formatted message, whose operand list is derived per call.
    IllegalMixCollation(String),
    /// Go `collate.ErrIllegalMixCollation` (1271): the same condition for an
    /// operation with an arity other than two or three, which MySQL reports
    /// WITHOUT naming the operands.
    IllegalMixCollationGeneric(String),
    /// Go `collate.ErrIllegalMix3Collation` (1270): three operands whose
    /// collations cannot be aggregated.
    IllegalMix3Collation(String),
    /// Go `charset.ErrUnknownCollation` (1273): a `COLLATE` clause naming a
    /// collation the registry does not know.
    UnknownCollation(String),
    /// Go `charset.ErrCollationCharsetMismatch` (1253): a `COLLATE` clause
    /// naming a collation that does not belong to the value's character set.
    CollationCharsetMismatch {
        /// The collation written after `COLLATE`.
        collation: String,
        /// The value's own character set.
        charset: String,
    },
}

/// Why a sequence builtin failed, with the code and message TiDB reports.
///
/// Reading past the end of a `NOCYCLE` sequence is the sequence table's
/// `table.ErrSequenceHasRunOut`, and a name the lookup cannot use is
/// `infoschema.GetSequenceByName`'s `ErrTableNotExists` / `ErrWrongObject`:
/// Go returns each as its producer raised it, and so does [`Self::Raised`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SequenceEvalError {
    /// The error the sequence table or the sequence lookup raised. Captured:
    /// `Sequence 'test.s4' has run out` (4135); `Table 'test.nosuch' doesn't
    /// exist` (1146) for `select nextval(nosuch)`; 1347 for a table or view
    /// named where the lookup requires `SEQUENCE`.
    Raised(tidb_terror::TerrorError),
    /// Go `errSequenceAccessDenied` (`ErrTableaccessDenied`, 1142): the
    /// builtin's own `RequestVerification` refused INSERT or SELECT on the
    /// sequence.
    AccessDenied {
        /// `INSERT` for `NEXTVAL` / `SETVAL`, `SELECT` for `LASTVAL`.
        privilege: &'static str,
        /// The authenticated user.
        user: String,
        /// The authenticated host.
        host: String,
        /// The sequence's name.
        sequence: String,
    },
}

/// The `json`-class errors the JSON builtins raise, each paired with the
/// `pkg/errno` code and `pkg/errno/errname.go` message TiDB reports for it.
///
/// These are separated from [`EvalError::Unsupported`] because they are
/// SQL-visible behavior, not porting boundaries: an application distinguishes
/// "your document is malformed" (3140) from "your path is malformed" (3143),
/// and both arrive on the wire with the code TiDB sends.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JsonError {
    /// Go ErrInvalidJSONCharset (3144) for binary document input.
    InvalidCharset,
    /// `ErrInvalidJSONText` (3140). Go's argument is `encoding/json`'s own
    /// message; every malformed document TiDB's `ParseBinaryJSONFromString`
    /// rejects reports the root-value variant, which is what this carries.
    InvalidText,
    /// `ErrInvalidJSONText` (3140) for the OTHER `encoding/json` message
    /// TiDB forwards: an argument that carries no value at all. Only the
    /// column write path can produce it -- a SQL string literal reaching a
    /// JSON builtin is never empty by the time it is parsed.
    EmptyText,
    /// `ErrInvalidJSONText` (3140) whose argument is the error Go met after the
    /// document passed `json.Valid`, such as a number outside float64.
    InvalidTextDetail(String),
    /// `ErrInvalidJSONTextInParam` (3141): an argument's JSON text is invalid,
    /// as `jsonSchemaValidFunctionClass.verifyArgs` reports an empty constant
    /// document while building the function.
    InvalidTextInParam {
        /// Go's 1-based argument index.
        argument: usize,
        /// The lowercase function name Go names in the message.
        function: &'static str,
        /// The parser's reason, quoted in the message.
        reason: &'static str,
        /// The byte position the reason refers to.
        position: usize,
    },
    /// `ErrInvalidJSONPath` (3143), with the 1-based rune position Go's
    /// `parseJSONPathExpr` reports (`jsonPathStream.pos`, or a literal 1 when
    /// the expression does not begin with `$`).
    InvalidPath(usize),
    /// `ErrInvalidJSONPathMultipleSelection` (3149): a wildcard or range leg
    /// in a position where TiDB requires a path selecting exactly one value.
    InvalidPathMultipleSelection,
    /// `ErrInvalidTypeForJSON` (3146): a non-JSON, non-string argument where
    /// the signature demands a JSON document.
    InvalidTypeForJson {
        /// Go's 1-based argument index.
        argument: usize,
        /// The lowercase function name Go names in the message.
        function: &'static str,
    },
    /// `ErrInvalidJSONType` (3853): a JSON value was supplied where a JSON
    /// object with a schema shape was required. `JSON_SCHEMA_VALID` uses this
    /// for a non-schema root and for a keyword whose value has the wrong JSON
    /// kind.
    InvalidJsonType {
        /// Go's 1-based argument index.
        argument: usize,
        /// The lowercase function name Go names in the message.
        function: &'static str,
        /// The object/type detail forwarded by the schema compiler.
        required: String,
    },
    /// `ErrIncorrectType` (3064): an argument of the wrong SQL type.
    IncorrectType {
        /// Go's 1-based argument index.
        argument: usize,
        /// The lowercase function name Go names in the message.
        function: &'static str,
    },
    /// `ErrJSONDocumentNULLKey` (3158): a NULL where an object key belongs.
    NullMemberName,
    /// `ErrJSONVacuousPath` (3153): the root path `$` where the mutation
    /// needs a path INTO the document (`JSON_REMOVE`'s only vacuous case).
    VacuousPath,
    /// `ErrInvalidJSONPathArrayCell` (3165): `JSON_ARRAY_INSERT`'s last leg
    /// is not an array index, so there is no cell to insert before.
    InvalidPathArrayCell,
    /// `ErrJSONBadOneOrAllArg` (3154): `JSON_CONTAINS_PATH`'s `one_or_all`
    /// argument is neither `'one'` nor `'all'`.
    BadOneOrAllArg {
        /// The lowercase function name Go names in the message.
        function: &'static str,
    },
    /// `ErrJSONDocumentTooDeep` (3157): a built document nests past Go's
    /// `maxJSONDepth` (100), which `CreateBinaryJSONWithCheck` refuses.
    DocumentTooDeep,
    /// `ErrJSONObjectKeyTooLong` (8129): an object key longer than
    /// `math.MaxUint16` bytes, which Go's binary encoders refuse.
    ObjectKeyTooLong,
}

/// Go `errctx.Level`: what a statement does with an error group it can also
/// tolerate. The default is Go's own zero value for a fresh statement
/// context, which warns.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ErrorLevel {
    /// The condition is neither reported nor recorded.
    Ignore,
    /// The condition becomes a warning and evaluation continues.
    #[default]
    Warn,
    /// The condition fails the statement.
    Error,
}

/// The session `time_zone` surfaced through [`Columns::time_zone`].
///
/// The type itself lives in `tidb-datatype` because the storage codecs need
/// it and sit below this crate, exactly as Go's `tablecodec` sits below
/// `sessionctx`; see [`tidb_datatype::SessionTimeZone`].
use tidb_datatype::SessionTimeZone;

/// The supported values of MySQL's `block_encryption_mode` session variable.
///
/// Go selects an immutable AES signature from this value while building the
/// expression. Rust carries the same validated statement snapshot through
/// [`Columns`], so every row of one statement uses one mode without reaching
/// back into mutable session state.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum BlockEncryptionMode {
    /// AES-128 ECB, TiDB's shipped default.
    #[default]
    Aes128Ecb,
    /// AES-192 ECB.
    Aes192Ecb,
    /// AES-256 ECB.
    Aes256Ecb,
    /// AES-128 CBC.
    Aes128Cbc,
    /// AES-192 CBC.
    Aes192Cbc,
    /// AES-256 CBC.
    Aes256Cbc,
    /// AES-128 OFB.
    Aes128Ofb,
    /// AES-192 OFB.
    Aes192Ofb,
    /// AES-256 OFB.
    Aes256Ofb,
    /// AES-128 CFB.
    Aes128Cfb,
    /// AES-192 CFB.
    Aes192Cfb,
    /// AES-256 CFB.
    Aes256Cfb,
}

impl BlockEncryptionMode {
    /// Parses one value already admitted by the system-variable catalog.
    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        Some(match value.to_ascii_lowercase().as_str() {
            "aes-128-ecb" => Self::Aes128Ecb,
            "aes-192-ecb" => Self::Aes192Ecb,
            "aes-256-ecb" => Self::Aes256Ecb,
            "aes-128-cbc" => Self::Aes128Cbc,
            "aes-192-cbc" => Self::Aes192Cbc,
            "aes-256-cbc" => Self::Aes256Cbc,
            "aes-128-ofb" => Self::Aes128Ofb,
            "aes-192-ofb" => Self::Aes192Ofb,
            "aes-256-ofb" => Self::Aes256Ofb,
            "aes-128-cfb" => Self::Aes128Cfb,
            "aes-192-cfb" => Self::Aes192Cfb,
            "aes-256-cfb" => Self::Aes256Cfb,
            _ => return None,
        })
    }

    /// MySQL's XOR-folded key width for this mode, in bytes.
    #[must_use]
    pub const fn key_size(self) -> usize {
        match self {
            Self::Aes128Ecb | Self::Aes128Cbc | Self::Aes128Ofb | Self::Aes128Cfb => 16,
            Self::Aes192Ecb | Self::Aes192Cbc | Self::Aes192Ofb | Self::Aes192Cfb => 24,
            Self::Aes256Ecb | Self::Aes256Cbc | Self::Aes256Ofb | Self::Aes256Cfb => 32,
        }
    }

    /// Whether the selected mode requires a third initialization-vector
    /// argument.
    #[must_use]
    pub const fn iv_required(self) -> bool {
        !matches!(self, Self::Aes128Ecb | Self::Aes192Ecb | Self::Aes256Ecb)
    }
}

/// The evaluated arguments of `TIDB_ENCODE_RECORD_KEY` (no `index`) and
/// `TIDB_ENCODE_INDEX_KEY`: the names, then the index values and the handle.
pub struct EncodeKeyArgs<'a> {
    /// The database name.
    pub db: &'a str,
    /// The table name, `table(partition)` for one partition.
    pub table: &'a str,
    /// The index name, for `TIDB_ENCODE_INDEX_KEY`.
    pub index: Option<&'a str>,
    /// The index values, then the handle's (the `_tidb_rowid` or the
    /// clustered primary key's values).
    pub values: &'a [tidb_datatype::Datum],
}

/// Why Go's `EncodeRecordKeyFromRow` / `EncodeIndexKeyFromRow` failed.
pub enum EncodeKeyError {
    /// Go `plannererrors.ErrSpecificAccessDenied`, whose arguments the
    /// builtin fills.
    SpecificAccessDenied,
    /// Any other error.
    Eval(EvalError),
}

/// Go master `planctx.MLogCommitTSEstimation`: the retained commit-ts window
/// of the materialized view log a FAST refresh plans its merge source over.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MLogCommitTSEstimation {
    /// Go `MLogTableID`.
    pub mlog_table_id: i64,
    /// Go `RetainedLowerTSO`.
    pub retained_lower_tso: u64,
    /// Go `RetainedUpperTSO`.
    pub retained_upper_tso: u64,
}

/// Resolves column and session state during evaluation.
pub trait Columns {
    /// Returns the referenced column, matched by its final name segment.
    fn get(&self, path: &[tidb_ast::Name]) -> Option<Datum>;

    /// Go master `SessionVars.InMViewMaintenance` of the statement's
    /// session (the planner's materialized view guards read it).
    fn in_mview_maintenance(&self) -> bool {
        false
    }

    /// Go `SessionVars.InRestrictedSQL` of the statement's session.
    fn in_restricted_sql(&self) -> bool {
        false
    }

    /// Go master `MLogCommitTSEstimationContext.GetMLogCommitTSEstimation`:
    /// the window a FAST refresh scopes over its merge-source planning.
    fn mlog_commit_ts_estimation(&self) -> Option<MLogCommitTSEstimation> {
        None
    }

    /// Go `SessionVars.User`'s `AuthUsername` and `AuthHostname`, when the
    /// statement has a user.
    fn auth_user(&self) -> Option<(String, String)> {
        None
    }

    /// Go `shouldRemoveColumnNumbers` (`expression/column.go:456`): an
    /// `EXPLAIN FORMAT='plan_tree'` statement renders a column with no
    /// `OrigName` as `Column` instead of `Column#<UniqueID>`.
    fn remove_column_numbers(&self) -> bool {
        false
    }

    /// Go `EvalContext.CtxID`, used by signature-local lazy caches. A context
    /// that has no statement lifetime uses zero, which keeps expression-only
    /// evaluation deterministic while live statement contexts override it.
    fn context_id(&self) -> u64 {
        0
    }

    /// Go BuildContext.IsUseCache at expression construction time.
    fn use_plan_cache(&self) -> bool {
        false
    }

    /// Go `BuildContext.SetSkipPlanCache` from expression construction; the
    /// statement owner ignores it unless the statement uses the plan cache.
    fn set_skip_plan_cache(&self, _reason: &str) {}

    /// Go `StmtCtx.SetForcePlanCache`: a forced plan cache (fix control
    /// 49736) ignores [`Columns::set_skip_plan_cache`] reasons.
    fn set_force_plan_cache(&self, _force: bool) {}

    /// Go `SessionVars.EnableAlternativeLogicalPlans`.
    fn enable_alternative_logical_plans(&self) -> bool {
        false
    }

    /// Go `SessionVars.TxnCtx.IsExplicit`.
    fn txn_is_explicit(&self) -> bool {
        false
    }

    /// Go `SessionVars.EnableRedactLog` (`EvalContext.GetTiDBRedactLog`);
    /// a context without a session has Go's default, `OFF`
    /// (`vardef.DefTiDBRedactLog`, as `exprstatic` starts with).
    fn tidb_redact_log(&self) -> String {
        "OFF".to_owned()
    }

    /// Borrows the redaction setting when the evaluation context stores it.
    fn tidb_redact_log_ref(&self) -> Cow<'_, str> {
        Cow::Owned(self.tidb_redact_log())
    }

    /// Go `StmtCtx.FTSFunctionIsUsed`.
    fn fts_function_is_used(&self) -> bool {
        false
    }

    /// The statement's alternative-logical-plan signals, which a context
    /// that plans no statement does not have.
    fn alternative_logical_plan_signals(&self) -> Option<&AlternativeLogicalPlanSignals> {
        None
    }

    /// Go `StmtCtx.DisableSkipScan = true`, which a context that plans no
    /// statement does not keep.
    fn set_disable_skip_scan(&self) {}

    /// Whether executor expression batches use Go's vectorized path.
    fn enable_vectorized_expression(&self) -> bool {
        true
    }

    /// Go `ParamValues.GetParamValue`: this execution's typed prepared value.
    /// Absence is an invalid/unbound marker, never SQL NULL or a cached value.
    fn param_value(&self, _order: usize) -> Result<Datum, EvalError> {
        Err(EvalError::Unsupported("unbound prepared parameter"))
    }

    /// Go `exprctx.ParamValues.GetParamValue`, used by the internal
    /// `GETPARAM()` builtin. A resolver with no plan-cache parameter list
    /// exposes Go's empty-list error by default; statement/session owners
    /// carrying prepared parameters override this method.
    fn get_param_value(&self, _idx: usize) -> Result<Datum, EvalError> {
        Err(EvalError::ParamIndexExceedParamCounts)
    }

    /// The statement's connection charset/collation used by implicit casts.
    /// Go reads this from `BuildContext.GetCharsetInfo`; keeping it on the
    /// evaluation context prevents a cast built for one session from silently
    /// using the process default in another.
    fn connection_charset_info(&self) -> (&str, &str) {
        ("utf8mb4", "utf8mb4_bin")
    }

    /// The charset/collation the statement was parsed with, which its string
    /// literals and `CAST(... AS CHAR)` keep, where they are not
    /// [`Self::connection_charset_info`].
    fn parser_charset_info(&self) -> Option<(&str, &str)> {
        None
    }

    /// Whether the statement's SQL mode forces integer subtraction to use a
    /// signed result even when an operand is unsigned.
    fn no_unsigned_subtraction(&self) -> bool {
        false
    }

    /// The statement's fixed `(utc_secs, nanos, tz_offset_seconds)` clock.
    fn now(&self) -> Option<(i64, u32, i32)> {
        None
    }

    /// Go `types.Context.Flags().CastTimeToYearThroughConcat`, used by the
    /// duration-to-YEAR compatibility path. The default statement context
    /// leaves this mode disabled.
    fn cast_time_to_year_through_concat(&self) -> bool {
        false
    }

    /// Whether `SYSDATE` is an alias of the statement-scoped `NOW`.
    fn sysdate_is_now(&self) -> bool {
        false
    }

    /// Go `SessionVars.CurrentDB`, which `DATABASE()`/`SCHEMA()` return.
    /// `None` is the no-database-selected state, where Go returns NULL.
    fn current_database(&self) -> Option<String> {
        None
    }

    /// Go `SessionVars.ConnectionID`, which `CONNECTION_ID()` reports as an
    /// unsigned `LongLong`. Go treats a missing `SessionVars` as an error
    /// rather than NULL (`builtinConnectionIDSig.evalInt`), but that case is
    /// unreachable from a real session; `None` here is only the no-session
    /// resolver (`NoColumns`), which reports NULL like `CURRENT_USER` does.
    fn connection_id(&self) -> Option<u64> {
        None
    }

    /// Go `SessionVars.OptimizerUseInvisibleIndexes`
    /// (`tidb_opt_use_invisible_indexes`), which `getPossibleAccessPaths`
    /// reads: invisible indexes become access paths.
    fn optimizer_use_invisible_indexes(&self) -> bool {
        false
    }

    /// Go `EvalContext.GetOptionalPropProvider`: the statement's provider
    /// of an optional property, `None` when the context has none.
    fn get_optional_prop_provider(
        &self,
        _key: crate::OptionalEvalPropKey,
    ) -> Option<std::sync::Arc<dyn crate::DynOptionalEvalPropProvider>> {
        None
    }

    /// Reads a supported system variable.
    fn sysvar(&self, scope: Option<tidb_ast::SysVarScope>, name: &str) -> Option<Datum> {
        let _ = (scope, name);
        None
    }

    /// The process identity returned by `TIDB_VERSION()`.
    ///
    /// Unlike ordinary information builtins, Go reads this from process-wide
    /// package and configuration state and does not require a session.
    fn tidb_info(&self) -> String {
        tidb_printer::get_tidb_info()
    }

    /// The statement snapshot of `@@block_encryption_mode`.
    fn block_encryption_mode(&self) -> BlockEncryptionMode {
        BlockEncryptionMode::default()
    }

    /// Go `errctx.ErrGroupDividedByZero`'s level for the running statement.
    ///
    /// Go sets `LevelWarn` for a query, and for `INSERT`/`UPDATE`/`DELETE`
    /// resolves it from the SQL mode: no `ERROR_FOR_DIVISION_BY_ZERO` ignores
    /// it entirely, a non-strict mode (or `IGNORE`) warns, and the default
    /// strict mode fails the statement.
    fn division_by_zero_level(&self) -> ErrorLevel {
        ErrorLevel::Warn
    }

    /// Go `types.Flags`'s truncation bits, collapsed to the three outcomes
    /// `types.Context.HandleTruncate` picks between: `IgnoreTruncateErr`
    /// discards, `TruncateAsWarning` warns, and neither fails the statement.
    ///
    /// `ResetContextOfStmt`'s `*ast.SelectStmt` arm sets
    /// `WithTruncateAsWarning(true)` with NO mode input, so a read warns in
    /// every SQL mode; `util.GetTypeFlagsForInsert` uses
    /// `!strictSQLMode || ignoreErr`, so the same condition fails a strict
    /// write. A resolver with no statement answers the read behaviour, which
    /// is Go's own zero value for a fresh `StmtCtx`.
    fn truncate_level(&self) -> ErrorLevel {
        ErrorLevel::Warn
    }
    /// Datatype flags for evaluation. Sessionless resolvers use SELECT's
    /// flags; statement contexts supply their own statement-class policy.
    fn type_flags(&self) -> tidb_datatype::ConversionFlags {
        tidb_datatype::DEFAULT_STATEMENT_FLAGS
            .with_ignore_truncate_err(self.truncate_level() == ErrorLevel::Ignore)
            .with_truncate_as_warning(self.truncate_level() == ErrorLevel::Warn)
            .with_ignore_zero_in_date_err(true)
            .with_ignore_invalid_date_err(self.date_modes().allow_invalid_dates)
    }

    /// Whether the session SQL mode contains either strict-mode flag.
    fn strict_sql_mode(&self) -> bool {
        true
    }


    /// Go `tc.HandleTruncate(err)` of an error other than
    /// `types.ErrTruncatedWrongVal`, which keeps its own class at either
    /// level.
    fn handle_truncate_error(&self, error: tidb_terror::TerrorError) -> Result<(), EvalError> {
        match self.truncate_level() {
            ErrorLevel::Ignore => Ok(()),
            ErrorLevel::Warn => {
                self.append_error_warning(&error.to_sql_error());
                Ok(())
            }
            ErrorLevel::Error => Err(EvalError::Conversion(error)),
        }
    }


    /// The `mysql.expr_pushdown_blacklist` image this statement converts
    /// expressions to coprocessor form under (Go `map[string]uint32`). Go
    /// reads the process-global `expression.DefaultExprPushDownBlacklist`;
    /// this tier captures each node's published image per statement, so the
    /// statement's context answers it. A context with none blocks nothing.
    fn expr_pushdown_blacklist(&self) -> &std::collections::HashMap<String, u32> {
        static EMPTY: std::sync::LazyLock<std::collections::HashMap<String, u32>> =
            std::sync::LazyLock::new(std::collections::HashMap::new);
        &EMPTY
    }

    /// Go `errctx.ErrGroupBadNull`'s level for the running statement, which
    /// `SLEEP(NULL)` and negative durations are handled at.
    fn bad_null_level(&self) -> ErrorLevel {
        ErrorLevel::Error
    }

    /// Records a statement warning, which Go appends to `StmtCtx.warnings`.
    fn append_warning(&self, code: u16, message: &str) {
        let _ = (code, message);
    }

    /// Records the planner's own advice, which Go appends with
    /// `StmtCtx.AppendWarning` rather than through the evaluation context's
    /// `EvalWarnAppender` (the difference matters to the redaction of a
    /// statement that reads a masked column).
    fn append_advice_warning(&self, code: u16, message: &str) {
        self.append_warning(code, message);
    }

    /// Go `StmtCtx.MaskingPolicyChecks = append(...)`: a masking policy that
    /// a plan built in this context depends on, to be checked again when a
    /// plan cache reuses the plan. A context that builds no cached plans
    /// keeps none.
    fn record_masking_policy_check(
        &self,
        _policy_id: i64,
        _table_id: i64,
        _column_id: i64,
        _operation: tidb_ast::MaskingPolicyRestrictOps,
    ) {
    }

    /// Go `StatementContext.AppendWarning` / `AppendNote` / `AppendError` of a whole
    /// warning; a context that keeps only codes records its level, code and
    /// message.
    fn append_sql_warn(&self, warning: tidb_context::SqlWarn) {
        match warning.warning_level() {
            tidb_context::WarningLevel::Note => {
                self.append_note(warning.code(), warning.message());
            }
            _ => self.append_warning(warning.code(), warning.message()),
        }
    }

    /// Go `StatementContext.AppendWarning(err)` of the Go error `error` itself, which
    /// a context that keeps warnings keeps with it; one that keeps only
    /// codes records [`Self::append_warning`].
    fn append_error_warning(&self, error: &tidb_mysql::errors::SqlError) {
        self.append_warning(error.code, &error.message);
    }

    /// Go `AppendWarning(proto.GenWithStackByArgs(...))`: a warning raised
    /// as the Go error `proto` with `message`.
    fn append_go_warning(&self, proto: &tidb_terror::TerrorError, message: &str) {
        self.append_error_warning(&proto.generate(message.to_owned()).to_sql_error());
    }

    /// Go `StatementContext.AppendNote(err)` of the Go error `error` itself (see
    /// [`Self::append_error_warning`]).
    fn append_error_note(&self, error: &tidb_mysql::errors::SqlError) {
        self.append_note(error.code, &error.message);
    }

    /// Go `AppendNote(proto.GenWithStackByArgs(...))`: a note raised as the
    /// Go error `proto` with `message`.
    fn append_go_note(&self, proto: &tidb_terror::TerrorError, message: &str) {
        self.append_error_note(&proto.generate(message.to_owned()).to_sql_error());
    }

    /// Records a statement note, preserving Go `StatementContext.AppendNote`'s level.
    fn append_note(&self, code: u16, message: &str) {
        let _ = (code, message);
    }

    /// Number of warnings currently held by the statement evaluator.
    ///
    /// Go's `NewFunctionTryFold` bookmarks this count before evaluating a
    /// constant candidate and restores the bookmark when evaluation warns.
    fn warning_count(&self) -> usize {
        0
    }

    /// Removes warnings at and after `bookmark`.
    fn truncate_warnings(&self, _bookmark: usize) {}

    /// Removes and returns the warnings at and after `bookmark`. The plan
    /// builder's fold uses this to RE-HOME fold-time diagnostics into the
    /// thread stash (`tidb_context::fold_warnings::record_fold_warning`): the
    /// stash survives the statement boundary's warning reset, while entries
    /// appended straight into the live list during PLANNING are cleared by
    /// it before execution reads them.
    fn take_warnings_since(&self, _bookmark: usize) -> Vec<tidb_context::SqlWarn> {
        Vec::new()
    }

    /// Go `EvalContext.GetMaxAllowedPacket`, which every result-sizing string
    /// builtin captures into its signature at BUILD time
    /// (`builtinSpaceSig.maxAllowedPacket` and friends).
    ///
    /// The default is Go's `DefMaxAllowedPacket`, 64 MiB -- the value a
    /// default server runs with, and the one this crate's string builtins
    /// were already hardcoding. A session-backed resolver overrides it; until
    /// one does, a server whose `max_allowed_packet` was lowered still sizes
    /// results by the default here.
    fn max_allowed_packet(&self) -> u64 {
        64 << 20
    }


    /// Go `SessionVars.SQLMode`'s three temporal bits, shared with the write
    /// path (`tidb_table::zero_date`) so one table decides what a zero,
    /// zero-in, or invalid date means on BOTH sides of a value.
    ///
    /// A resolver with no session answers TiDB's shipped `DefaultSQLMode`,
    /// which is the mode a folded constant would meet on a default server.
    fn date_modes(&self) -> tidb_datatype::DateModes {
        tidb_datatype::DateModes::TIDB_DEFAULT_SQL_MODE
    }


    /// Shared session owner used by the plan-aware user-variable rewriter.
    fn user_vars(&self) -> Option<&tidb_variable::user_vars::UserVars> {
        None
    }

    /// Go `planctx.PlanContext.BuiltinFunctionUsageInc`: counts one use of
    /// the builtin signature named `scalar_func_sig_name`. A context with no
    /// session behind it counts nothing, as Go's `mock.Context`.
    fn builtin_function_usage_inc(&self, scalar_func_sig_name: &'static str) {
        let _ = scalar_func_sig_name;
    }

    /// Go `BuildContext.IsReadonlyUserVar`: whether the statement only reads
    /// the user variable `name`.
    fn is_readonly_user_var(&self, name: &str) -> bool {
        let _ = name;
        false
    }

    /// Reads a case-insensitive user variable.
    fn get_uservar(&self, name: &str) -> Option<Datum> {
        let _ = name;
        None
    }

    /// TiDB's session `time_zone`. The default is the exact fixed zone the
    /// goeval oracle's mock session pins (`UTC+11`), so constant folding
    /// stays byte-comparable with the golden corpus; a real session
    /// overrides this.
    fn time_zone(&self) -> SessionTimeZone {
        SessionTimeZone::Fixed {
            name: "UTC+11".into(),
            offset_secs: 11 * 3600,
        }
    }

    /// The statement's implicit `LIKE` escape when `ESCAPE` is omitted.
    ///
    /// Ordinary contexts keep MySQL's historical backslash. A live session
    /// overrides this when both `NO_BACKSLASH_ESCAPES` and
    /// `tidb_enable_no_backslash_escapes_in_like` apply.
    fn like_default_escape(&self) -> u8 {
        b'\\'
    }

    /// TiDB's session `default_week_format`.
    fn default_week_format(&self) -> i64 {
        0
    }

    /// Go `AggFuncBuildContext.GetWindowingUseHighPrecision`: floating-point
    /// window SUM/AVG refold frames when enabled instead of inverse updates.
    fn windowing_use_high_precision(&self) -> bool {
        true
    }

    /// TiDB's session `div_precision_increment`.
    fn div_precision_increment(&self) -> u32 {
        4
    }

    /// Advances this session's `RAND()` generator.
    fn rand_next(&self) -> Option<f64> {
        None
    }

    /// Advances one statement-scoped constant `RAND(N)` occurrence.
    fn rand_seeded_next(&self, key: usize, seed: i64) -> Option<f64> {
        let _ = (key, seed);
        None
    }
}

/// A resolver with no columns or session state.
///
/// Its warning sink discards, which is what an evaluation outside a statement
/// -- a test, a DEFAULT expression folded at DDL time -- wants.
#[derive(Clone, Copy)]
pub struct NoColumns;

impl Columns for NoColumns {
    fn get(&self, _: &[tidb_ast::Name]) -> Option<Datum> {
        None
    }

    fn tidb_redact_log_ref(&self) -> Cow<'_, str> {
        Cow::Borrowed("OFF")
    }
}

/// [`NoColumns`] of a statement that uses the plan cache: it carries the
/// execution's parameter values, so a parameter marker stays mutable in the
/// expression built under it (Go `MaybeOverOptimized4PlanCache`).
#[derive(Clone, Copy)]
pub struct PlanCacheParams<'a>(pub &'a [Datum]);

impl Columns for PlanCacheParams<'_> {
    fn get(&self, _: &[tidb_ast::Name]) -> Option<Datum> {
        None
    }

    fn use_plan_cache(&self) -> bool {
        true
    }

    fn param_value(&self, order: usize) -> Result<Datum, EvalError> {
        self.0
            .get(order)
            .cloned()
            .ok_or(EvalError::Unsupported("unbound prepared parameter"))
    }
}

/// [`NoColumns`] carrying the session's `time_zone`.
///
/// The eval-time twin of `tidb_expr::column_resolver::ZonedNoResolver`, and it exists
/// for the same reason: [`NoColumns`] answers the trait's DEFAULT zone
/// (`UTC+11`, the goeval oracle's mock session), which is nobody's session.
/// Any evaluation that HAS a session behind it -- restoring a virtual
/// generated column on a read, most of all, since Go rebuilds that
/// expression in the reading session -- must carry that session's zone here
/// rather than inherit the oracle's.
pub struct ZonedNoColumns(pub SessionTimeZone);

impl Columns for ZonedNoColumns {
    fn get(&self, _: &[tidb_ast::Name]) -> Option<Datum> {
        None
    }

    fn time_zone(&self) -> SessionTimeZone {
        self.0.clone()
    }
}

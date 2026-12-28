// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0

//! Planner-owned EXPLAIN schemas and row/tree rendering.
//!
//! This is the Rust owner of the dependency-closed surface in
//! `pkg/planner/core/common_plans.go`.  The executor supplies already planned
//! operator metadata; it does not select columns or serialize a second plan.

use std::fmt;

use tidb_ast::{LoadDataFields, LoadDataLines};
use tidb_texttree::{indent_4_child, pretty_identifier};

use tidb_planner_core_access::AccessObject;
use tidb_sessionctx::explain_format::ExplainFormat;

/// `LineFieldsInfo` defaults and overrides shared by LOAD DATA/SELECT INTO.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LineFieldsInfo {
    /// Byte sequence separating adjacent input fields.
    pub fields_terminated_by: Vec<u8>,
    /// Optional byte sequence enclosing field contents.
    pub fields_enclosed_by: Vec<u8>,
    /// Byte sequence introducing escaped input characters.
    pub fields_escaped_by: Vec<u8>,
    /// Whether field enclosure is optional.
    pub fields_opt_enclosed: bool,
    /// Prefix required at the start of an input line.
    pub lines_starting_by: Vec<u8>,
    /// Byte sequence terminating an input line.
    pub lines_terminated_by: Vec<u8>,
}

impl Default for LineFieldsInfo {
    fn default() -> Self {
        Self {
            fields_terminated_by: b"\t".to_vec(),
            fields_enclosed_by: Vec::new(),
            fields_escaped_by: b"\\".to_vec(),
            fields_opt_enclosed: false,
            lines_starting_by: Vec::new(),
            lines_terminated_by: b"\n".to_vec(),
        }
    }
}

/// Exact translation of Go's `NewLineFieldsInfo` override order.
#[must_use]
pub fn new_line_fields_info(
    fields: Option<&LoadDataFields>,
    lines: Option<&LoadDataLines>,
) -> LineFieldsInfo {
    // The bytes the client wrote, which the syntax tree keeps as text.
    let bytes = |value: &String| tidb_hack::raw_bytes::str_to_bytes(value).into_owned();
    let mut info = LineFieldsInfo::default();
    if let Some(fields) = fields {
        if let Some(value) = &fields.terminated {
            info.fields_terminated_by = bytes(value);
        }
        if let Some(value) = &fields.enclosed {
            info.fields_enclosed_by = bytes(value);
        }
        if let Some(value) = &fields.escaped {
            info.fields_escaped_by = bytes(value);
        }
        info.fields_opt_enclosed = fields.optionally_enclosed;
    }
    if let Some(lines) = lines {
        if let Some(value) = &lines.starting {
            info.lines_starting_by = bytes(value);
        }
        if let Some(value) = &lines.terminated {
            info.lines_terminated_by = bytes(value);
        }
    }
    info
}

/// Statement-context fields mutated by Go before any operator ExplainInfo call.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ExplainContext {
    /// Whether the statement is currently being planned for EXPLAIN.
    pub in_explain_stmt: bool,
    /// Canonical EXPLAIN format exposed to planner operators.
    pub explain_format: String,
}

/// A flattened operator's task identity.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExplainTask {
    /// Execution in the TiDB root task.
    Root,
    /// Execution in a coprocessor task.
    Cop {
        /// Coprocessor request kind, such as `cop` or `mpp`.
        request: &'static str,
        /// Storage engine serving the request.
        store: &'static str,
    },
}

impl fmt::Display for ExplainTask {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Root => f.write_str("root"),
            Self::Cop { request, store } => write!(f, "{request}[{store}]"),
        }
    }
}

/// Planner metadata consumed by the source row renderer.
#[derive(Clone, Debug, PartialEq)]
pub struct ExplainOperator {
    /// Physical operator name.
    pub operator: String,
    /// Numeric plan-node identifier.
    pub id: i32,
    /// Suffix appended to the displayed operator identifier.
    pub label: &'static str,
    /// Optimizer-estimated output row count.
    pub estimated_rows: Option<f64>,
    /// Cost from the statement's physical-plan cost model; absent for logical nodes.
    pub estimated_cost: Option<f64>,
    /// go `costFormula` (`ExplainFormatCostTrace`): the traced cost
    /// decomposition this operator's pricing produced; absent unless the
    /// EXPLAIN priced with the trace flag.
    pub cost_formula: Option<String>,
    /// Rows produced by this physical operator during `EXPLAIN ANALYZE`.
    pub actual_rows: Option<u64>,
    /// Collected runtime information; absent when this operator was not metered.
    pub execution_info: Option<String>,
    /// Go `getRuntimeInfoStr`'s memory cell: the operator's memory tracker
    /// `FormatBytes(MaxConsumed())`, absent (`N/A`) without a tracker.
    pub memory_info: Option<String>,
    /// The disk cell, from the operator's disk tracker.
    pub disk_info: Option<String>,
    /// Task in which the operator executes.
    pub task: ExplainTask,
    /// Table, index, partition, or other accessed object.
    pub access_object: Option<AccessObject>,
    /// Operator-specific planning details.
    pub operator_info: String,
    /// Child operators in display order.
    pub children: Vec<ExplainOperator>,
    /// An identifier that overrides `operator_id` in every format, Go's
    /// `CTEDefinition.ExplainID` (`CTE_<IDForStorage>`, never suffix-stripped).
    pub fixed_id: Option<String>,
    /// Go `FlatOperator.NeedReverseDriverSide`: the children are in plan
    /// order, probe side first.
    pub need_reverse_driver_side: bool,
    /// The operator information without identifier suffixes, which Go's
    /// brief binary plan keeps beside the full one.
    pub brief_operator_info: String,
}

impl ExplainOperator {
    /// Creates a root-task operator with empty metadata and no children.
    #[must_use]
    pub fn new(operator: impl Into<String>, id: i32) -> Self {
        Self {
            operator: operator.into(),
            id,
            label: "",
            estimated_rows: None,
            estimated_cost: None,
            cost_formula: None,
            actual_rows: None,
            execution_info: None,
            memory_info: None,
            disk_info: None,
            task: ExplainTask::Root,
            access_object: None,
            operator_info: String::new(),
            children: Vec::new(),
            fixed_id: None,
            need_reverse_driver_side: false,
            brief_operator_info: String::new(),
        }
    }

    /// Pins the displayed identifier regardless of the format.
    #[must_use]
    pub fn with_fixed_id(mut self, id: impl Into<String>) -> Self {
        self.fixed_id = Some(id.into());
        self
    }

    /// Sets the optimizer-estimated output row count.
    #[must_use]
    pub fn with_estimated_rows(mut self, rows: f64) -> Self {
        self.estimated_rows = Some(rows);
        self
    }

    /// Sets the rows produced by this operator during `EXPLAIN ANALYZE`.
    #[must_use]
    pub const fn with_actual_rows(mut self, rows: u64) -> Self {
        self.actual_rows = Some(rows);
        self
    }

    /// Sets runtime information collected while executing this operator.
    #[must_use]
    pub fn with_execution_info(mut self, info: impl Into<String>) -> Self {
        self.execution_info = Some(info.into());
        self
    }

    /// Sets the operator's execution task.
    #[must_use]
    pub fn with_task(mut self, task: ExplainTask) -> Self {
        self.task = task;
        self
    }

    /// Sets the accessed-object description.
    #[must_use]
    pub fn with_access_object(mut self, value: AccessObject) -> Self {
        self.access_object = Some(value);
        self
    }

    /// Sets the operator-specific information column.
    #[must_use]
    pub fn with_operator_info(mut self, value: impl Into<String>) -> Self {
        self.operator_info = value.into();
        self
    }

    /// The operator's cost and, when it was traced, its formula.
    pub(crate) fn set_cost(&mut self, cost: Option<tidb_planner_costusage::CostVer2>) {
        self.estimated_cost = cost.as_ref().map(|cost| cost.value());
        self.cost_formula = cost.as_ref().and_then(|cost| cost.trace()).map(|trace| trace.formula().to_owned());
    }

    /// Replaces the operator's children in display order.
    #[must_use]
    pub fn with_children(mut self, children: impl IntoIterator<Item = Self>) -> Self {
        self.children = children.into_iter().collect();
        self
    }

    /// Go `ExplainID().String()` plus the flat operator's label: the brief
    /// form drops the `_N` suffix.
    #[must_use]
    pub fn explain_id(&self, brief: bool) -> String {
        format!("{}{}", self.name(brief), self.label)
    }

    /// Go `ExplainID().String()`.
    pub(crate) fn name(&self, brief: bool) -> String {
        match &self.fixed_id {
            Some(id) => id.clone(),
            None if brief => self.operator.clone(),
            None => format!("{}_{}", self.operator, self.id),
        }
    }
}

/// Planner-owned explain request and rendered rows.
#[derive(Clone, Debug, PartialEq)]
pub struct Explain {
    /// Requested output format.
    pub format: ExplainFormat,
    /// Whether child execution should collect runtime statistics.
    pub analyze: bool,
    /// Whether runtime statistics were requested independently of analyze.
    pub runtime_stats: bool,
    /// Root operator of the explained plan.
    pub target: ExplainOperator,
    /// Materialized EXPLAIN rows from the most recent rendering.
    pub rows: Vec<Vec<String>>,
}

impl Explain {
    /// Creates an EXPLAIN request for a planned operator tree.
    #[must_use]
    pub fn new(format: ExplainFormat, analyze: bool, target: ExplainOperator) -> Self {
        Self {
            format,
            analyze,
            runtime_stats: false,
            target,
            rows: Vec::new(),
        }
    }

    /// Go `Explain.prepareSchema`; initializes the statement context.
    pub fn prepare_schema(
        &self,
        context: &mut ExplainContext,
    ) -> Result<crate::show_schema::PlanSchema, ExplainError> {
        context.in_explain_stmt = true;
        if context.explain_format.is_empty() {
            context.explain_format = self.format.as_str().to_owned();
        }
        prepare_schema(self.format, self.analyze, self.runtime_stats)
    }

    /// Renders ROW/VERBOSE/BRIEF/PLAN_CACHE/PLAN_TREE from the retained physical tree.
    pub fn render_result(
        &mut self,
        context: &mut ExplainContext,
    ) -> Result<&[Vec<String>], ExplainError> {
        self.prepare_schema(context)?;
        if !matches!(
            self.format,
            ExplainFormat::Row
                | ExplainFormat::Verbose
                | ExplainFormat::Brief
                | ExplainFormat::PlanCache
                | ExplainFormat::PlanTree
                | ExplainFormat::CostTrace
                | ExplainFormat::TrueCardCost
        ) {
            return Err(ExplainError::RendererUnavailable(self.format));
        }
        self.rows.clear();
        render_operator(
            &self.target,
            self.format,
            self.analyze || self.runtime_stats,
            "",
            true,
            &mut self.rows,
        );
        Ok(&self.rows)
    }
}

/// Go `Explain.prepareSchema`: the columns of an EXPLAIN in `format`, whose
/// target ran under it (`analyze`) or has runtime statistics.
///
/// # Errors
/// A format Go refuses.
pub fn prepare_schema(
    format: ExplainFormat,
    analyze: bool,
    runtime_stats: bool,
) -> Result<crate::show_schema::PlanSchema, ExplainError> {
    let runtime = analyze || runtime_stats;
    let field_names: &[&str] = match (format, runtime) {
        (ExplainFormat::Row | ExplainFormat::Brief | ExplainFormat::PlanCache, false) => {
            &["id", "estRows", "task", "access object", "operator info"]
        }
        (ExplainFormat::PlanTree, false) => {
            &["id", "task", "access object", "operator info"]
        }
        (ExplainFormat::Verbose, false) => &[
            "id",
            "estRows",
            "estCost",
            "task",
            "access object",
            "operator info",
        ],
        (ExplainFormat::Verbose, true) => &[
            "id",
            "estRows",
            "estCost",
            "actRows",
            "task",
            "access object",
            "execution info",
            "operator info",
            "memory",
            "disk",
        ],
        (ExplainFormat::TrueCardCost, _) => &[
            "id",
            "estRows",
            "estCost",
            "costFormula",
            "actRows",
            "task",
            "access object",
            "execution info",
            "operator info",
            "memory",
            "disk",
        ],
        (ExplainFormat::CostTrace, false) => &[
            "id",
            "estRows",
            "estCost",
            "costFormula",
            "task",
            "access object",
            "operator info",
        ],
        (ExplainFormat::CostTrace, true) => &[
            "id",
            "estRows",
            "estCost",
            "costFormula",
            "actRows",
            "task",
            "access object",
            "execution info",
            "operator info",
            "memory",
            "disk",
        ],
        (ExplainFormat::Row | ExplainFormat::Brief | ExplainFormat::PlanCache, true) => &[
            "id",
            "estRows",
            "actRows",
            "task",
            "access object",
            "execution info",
            "operator info",
            "memory",
            "disk",
        ],
        (ExplainFormat::Dot, _) => &["dot contents"],
        (ExplainFormat::Hint, _) => &["hint"],
        (ExplainFormat::Binary, _) => &["binary plan"],
        (ExplainFormat::TidbJson, _) => &["TiDB_JSON"],
        // Go: `TODO: Populate RU-specific columns after per-operator RU
        // attribution is available.`
        (ExplainFormat::Ru, _) => &crate::common_plans::EXPLAIN_RU_FIELD_NAMES,
        (ExplainFormat::Vars, _) => &["type", "name", "value", "default"],
        (ExplainFormat::Json, _) => {
            return Err(ExplainError::UnsupportedFormat {
                format: format.as_str().to_owned(),
                analyze: analyze,
            });
        }
        (ExplainFormat::PlanTree, true) => {
            return Err(ExplainError::UnsupportedFormat {
                format: format.as_str().to_owned(),
                analyze: true,
            });
        }
    };
    Ok(crate::show_schema::explain_fields(field_names))
}

/// Go `Explain.prepareSchema`'s columns of EXPLAIN EXPLORE.
#[must_use]
pub fn explore_schema() -> crate::show_schema::PlanSchema {
    crate::show_schema::explain_fields(&[
        "statement",
        "binding_hint",
        "plan",
        "plan_digest",
        "avg_latency",
        "exec_times",
        "avg_scan_rows",
        "avg_returned_rows",
        "latency_per_returned_row",
        "scan_rows_per_returned_row",
        "recommend",
        "reason",
        "explain_analyze",
        "binding",
    ])
}

fn render_operator(
    operator: &ExplainOperator,
    format: ExplainFormat,
    runtime: bool,
    indent: &str,
    is_last: bool,
    rows: &mut Vec<Vec<String>>,
) {
    let brief = matches!(format, ExplainFormat::Brief | ExplainFormat::PlanTree);
    let id = pretty_identifier(&operator.explain_id(brief), indent, is_last)
        .as_utf8()
        .expect("EXPLAIN identifiers are valid UTF-8")
        .to_owned();

    let mut row = vec![id];
    if format != ExplainFormat::PlanTree {
        row.push(operator.estimated_rows.map_or_else(
            || "N/A".to_owned(),
            |estimated_rows| format!("{estimated_rows:.2}"),
        ));
    }
    if matches!(format, ExplainFormat::Verbose | ExplainFormat::CostTrace | ExplainFormat::TrueCardCost) {
        row.push(operator.estimated_cost.map_or_else(
            || "N/A".to_owned(),
            |cost| format!("{cost:.2}"),
        ));
    }
    if matches!(format, ExplainFormat::CostTrace | ExplainFormat::TrueCardCost) {
        // Go `getOperatorInfo`: `costFormula = "N/A"` unless the cost
        // carries a trace (a fast-path Point_Get's `ZeroCostVer2` has none).
        row.push(operator.cost_formula.clone().unwrap_or_else(|| "N/A".to_owned()));
    }
    if runtime {
        row.push(
            operator
                .actual_rows
                .map_or_else(|| "N/A".to_owned(), |rows| rows.to_string()),
        );
        row.extend([
            operator.task.to_string(),
            operator
                .access_object
                .as_ref()
                .map_or_else(String::new, ToString::to_string),
            // Go `getRuntimeInfoStr` under a `RuntimeStatsColl`: no execution
            // info until the plan's stats say otherwise.
            operator.execution_info.clone().unwrap_or_default(),
            operator.operator_info.clone(),
            operator
                .memory_info
                .clone()
                .unwrap_or_else(|| "N/A".to_owned()),
            operator
                .disk_info
                .clone()
                .unwrap_or_else(|| "N/A".to_owned()),
        ]);
    } else {
        row.extend([
            operator.task.to_string(),
            operator
                .access_object
                .as_ref()
                .map_or_else(String::new, ToString::to_string),
            operator.operator_info.clone(),
        ]);
    }
    rows.push(row);

    let child_count = operator.children.len();
    let child_indent = indent_4_child(indent, is_last)
        .as_utf8()
        .expect("EXPLAIN indentation is valid UTF-8")
        .to_owned();
    for (index, child) in operator.children.iter().enumerate() {
        let child_is_last = index + 1 == child_count;
        render_operator(child, format, runtime, &child_indent, child_is_last, rows);
    }
}

/// EXPLAIN validation/rendering error text follows Go's user-visible wording.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExplainError {
    /// The requested format or format/analyze combination is unsupported.
    UnsupportedFormat {
        /// User-requested canonical format spelling.
        format: String,
        /// Whether the request was EXPLAIN ANALYZE.
        analyze: bool,
    },
    /// The format is valid but its renderer has not been translated.
    RendererUnavailable(ExplainFormat),
    /// Runtime-statistics rendering has not been translated.
    RuntimeStatsUnavailable,
}

impl fmt::Display for ExplainError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnsupportedFormat {
                format,
                analyze: true,
            } => {
                write!(
                    f,
                    "explain format '{format}' with analyze is not supported now"
                )
            }
            Self::UnsupportedFormat {
                format,
                analyze: false,
            } => {
                write!(f, "explain format '{format}' is not supported now")
            }
            Self::RendererUnavailable(format) => write!(
                f,
                "explain format '{}' renderer is not translated",
                format.as_str()
            ),
            Self::RuntimeStatsUnavailable => {
                f.write_str("explain analyze runtime statistics are not translated")
            }
        }
    }
}

impl std::error::Error for ExplainError {}

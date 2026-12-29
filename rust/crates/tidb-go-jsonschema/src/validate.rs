//! Go `validation_state.go` and the `ValidateKeyword` of every keyword.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashSet};
use std::rc::Rc;
use std::sync::Arc;

use serde_json::{Map, Value as Json};

use crate::reference::{References, Scope};
use crate::schema::{Child, Items, Keyword, PatternSchema, Schema, SchemaType};
use crate::RuntimeError;

pub(crate) type Validation = Result<(), RuntimeError>;

/// Go `Schema.Validate`.
pub(crate) fn is_valid(
    root: &Arc<Schema>,
    references: Option<&References<'_>>,
    document: &Json,
) -> Result<bool, RuntimeError> {
    let valid = Cell::new(true);
    let mut state = State {
        references,
        valid: &valid,
        scope: Scope::new(root),
        evaluated_names: Rc::default(),
        last_evaluated_index: -1,
        contained: None,
        if_result: None,
    };
    root.validate(&mut state, Instance::Value(document))?;
    Ok(valid.get())
}

/// The value under validation: a member of the document, or the name of one.
#[derive(Clone, Copy)]
pub(crate) enum Instance<'d> {
    Value(&'d Json),
    /// `propertyNames`: a member's name, at the location of its value.
    Name(&'d str, &'d Json),
}

impl<'d> Instance<'d> {
    /// Go `InstanceLocation`: within one document an address and a path name
    /// the same values.
    pub(crate) fn location(self) -> *const Json {
        let (Self::Value(value) | Self::Name(_, value)) = self;
        value
    }

    fn as_str(self) -> Option<&'d str> {
        match self {
            Self::Value(value) => value.as_str(),
            Self::Name(name, _) => Some(name),
        }
    }

    fn as_f64(self) -> Option<f64> {
        match self {
            Self::Value(value) => value.as_f64(),
            Self::Name(..) => None,
        }
    }

    fn as_array(self) -> Option<&'d [Json]> {
        match self {
            Self::Value(value) => value.as_array().map(Vec::as_slice),
            Self::Name(..) => None,
        }
    }

    fn as_object(self) -> Option<&'d Map<String, Json>> {
        match self {
            Self::Value(value) => value.as_object(),
            Self::Name(..) => None,
        }
    }

    /// Go `reflect.DeepEqual(other, data)`.
    fn equals(self, other: &Json) -> bool {
        match self {
            Self::Value(value) => deep_equal(value, other),
            Self::Name(name, _) => other.as_str() == Some(name),
        }
    }

    /// Go `DataType`.
    fn data_type(self) -> &'static str {
        match self {
            Self::Name(..) | Self::Value(Json::String(_)) => "string",
            Self::Value(Json::Null) => "null",
            Self::Value(Json::Bool(_)) => "boolean",
            Self::Value(Json::Array(_)) => "array",
            Self::Value(Json::Object(_)) => "object",
            Self::Value(Json::Number(_)) => {
                if self.as_f64().is_some_and(is_integral) {
                    "integer"
                } else {
                    "number"
                }
            }
        }
    }
}

/// Go `float64(int(v)) == v`.
fn is_integral(value: f64) -> bool {
    (value as i64) as f64 == value
}

/// `reflect.DeepEqual` over decoded JSON, whose numbers are all doubles.
fn deep_equal(left: &Json, right: &Json) -> bool {
    match (left, right) {
        (Json::Number(left), Json::Number(right)) => left.as_f64() == right.as_f64(),
        (Json::Array(left), Json::Array(right)) => {
            left.len() == right.len()
                && left.iter().zip(right).all(|(left, right)| deep_equal(left, right))
        }
        (Json::Object(left), Json::Object(right)) => {
            left.len() == right.len()
                && left.iter().all(|(key, left)| {
                    right.get(key).is_some_and(|right| deep_equal(left, right))
                })
        }
        _ => left == right,
    }
}

/// Go `ValidationState`. The errors are reduced to whether there is one. Go's
/// `Local…` twins of the evaluated names and index never differ from them.
#[derive(Clone)]
pub(crate) struct State<'d, 'e> {
    pub(crate) references: Option<&'e References<'e>>,
    /// Go `Errs`: shared with the parent state or fresh.
    valid: &'e Cell<bool>,
    pub(crate) scope: Scope,
    /// Go `EvaluatedPropertyNames`: shared until [`State::clear`].
    evaluated_names: Rc<RefCell<HashSet<&'d str>>>,
    last_evaluated_index: i64,
    /// Go `Misc["containsCount"]`.
    contained: Option<i64>,
    /// Go `Misc["ifResult"]`.
    if_result: Option<bool>,
}

impl<'d, 'e> State<'d, 'e> {
    /// Go `NewSubState`.
    pub(crate) fn sub_state(&self) -> Self {
        Self { contained: None, if_result: None, ..self.clone() }
    }

    /// Go `NewSubState` and `ClearState`.
    pub(crate) fn cleared_sub_state(&self) -> Self {
        Self {
            evaluated_names: Rc::default(),
            contained: None,
            if_result: None,
            ..self.clone()
        }
    }

    /// Go `ClearState`, which keeps the evaluated index.
    fn clear(&mut self) {
        self.evaluated_names = Rc::default();
        self.contained = None;
        self.if_result = None;
    }

    /// Go `AddError`.
    pub(crate) fn add_error(&self) {
        self.valid.set(false);
    }

    fn set_evaluated_name(&self, name: &'d str) {
        self.evaluated_names.borrow_mut().insert(name);
    }

    fn is_evaluated_name(&self, name: &str) -> bool {
        self.evaluated_names.borrow().contains(name)
    }

    /// Go `UpdateEvaluatedPropsAndItems`.
    pub(crate) fn update_evaluated(&mut self, sub_state: &State<'d, '_>) {
        if !Rc::ptr_eq(&self.evaluated_names, &sub_state.evaluated_names) {
            self.evaluated_names.borrow_mut().extend(sub_state.evaluated_names.borrow().iter());
        }
        self.last_evaluated_index = self.last_evaluated_index.max(sub_state.last_evaluated_index);
    }
}

/// Go `(*Schema)(nil).ValidateKeyword` is an error like any other.
pub(crate) fn validate_child<'d>(
    schema: Option<&Arc<Schema>>,
    state: &mut State<'d, '_>,
    data: Instance<'d>,
) -> Validation {
    match schema {
        Some(schema) => schema.validate(state, data),
        None => {
            state.add_error();
            Ok(())
        }
    }
}

/// How much stack one level of schemas may need, and what to grow by.
const RED_ZONE: usize = 32 << 10;
const STACK_SEGMENT: usize = 256 << 10;

impl Schema {
    /// Go `Schema.ValidateKeyword`.
    pub(crate) fn validate<'d>(
        self: &Arc<Self>,
        state: &mut State<'d, '_>,
        data: Instance<'d>,
    ) -> Validation {
        match self.kind {
            SchemaType::True => return Ok(()),
            SchemaType::False => {
                state.add_error();
                return Ok(());
            }
            SchemaType::Object => {}
        }
        if let Some(references) = state.references {
            references.enter(self, &mut state.scope)?;
        }
        tidb_goruntime::proc::maybe_grow(RED_ZONE, STACK_SEGMENT, || {
            for (_, keyword) in &self.keywords {
                keyword.validate(self, state, data)?;
            }
            Ok(())
        })
    }
}

impl Keyword {
    /// Go `Keyword.ValidateKeyword`; `local` is Go `currentState.Local`.
    fn validate<'d>(
        &self,
        local: &Arc<Schema>,
        state: &mut State<'d, '_>,
        data: Instance<'d>,
    ) -> Validation {
        let valid = match self {
            Self::Ref(reference) => {
                return reference.validate(local, false, state, data);
            }
            Self::RecursiveRef(reference) => {
                return reference.validate(local, true, state, data);
            }
            Self::RecursiveAnchor(_) => {
                state.scope.recursive_anchor.get_or_insert_with(|| local.clone());
                true
            }
            Self::Defs(_) => true,
            Self::Type(types) => is_one_of_types(types, data)?,
            Self::Enum(values) => {
                let found = values.iter().any(|value| data.equals(value));
                if !found && values.is_empty() {
                    return Err(empty_list());
                }
                found
            }
            Self::Const(value) => data.equals(value),
            Self::MultipleOf(divisor) => {
                data.as_f64().is_none_or(|number| is_integral(number / divisor))
            }
            Self::Maximum(limit) => data.as_f64().is_none_or(|number| number <= *limit),
            Self::ExclusiveMaximum(limit) => data.as_f64().is_none_or(|number| number < *limit),
            Self::Minimum(limit) => data.as_f64().is_none_or(|number| number >= *limit),
            Self::ExclusiveMinimum(limit) => data.as_f64().is_none_or(|number| number > *limit),
            Self::MaxLength(limit) => {
                data.as_str().is_none_or(|text| length(text.chars().count()) <= *limit)
            }
            Self::MinLength(limit) => {
                data.as_str().is_none_or(|text| length(text.chars().count()) >= *limit)
            }
            Self::Pattern(re) => data.as_str().is_none_or(|text| re.is_match(text)),
            Self::AllOf(schemas) => return all_of(schemas, state, data),
            Self::AnyOf(schemas) => return any_of(schemas, state, data),
            Self::OneOf(schemas) => return one_of(schemas, state, data),
            Self::Not(schema) => return not(schema, state, data),
            Self::PatternProperties(patterns) => return pattern_properties(patterns, state, data),
            Self::Required(names) => data
                .as_object()
                .is_none_or(|object| names.iter().all(|name| object.contains_key(name))),
            Self::PropertyNames(schema) => return property_names(schema, state, data),
            Self::MaxProperties(limit) => {
                data.as_object().is_none_or(|object| length(object.len()) <= *limit)
            }
            Self::MinProperties(limit) => {
                data.as_object().is_none_or(|object| length(object.len()) >= *limit)
            }
            Self::DependentSchemas(schemas) => return dependent_schemas(schemas, state, data),
            // Go tests `obj[name] == nil`: a null member counts as missing.
            Self::DependentRequired(required) => data.as_object().is_none_or(|object| {
                let present = |name: &String| object.get(name).is_some_and(|v| !v.is_null());
                required.iter().all(|(name, dependencies)| {
                    !present(name) || dependencies.iter().all(present)
                })
            }),
            Self::Items(schemas) => return items(schemas, state, data),
            Self::MaxItems(limit) => {
                data.as_array().is_none_or(|elements| length(elements.len()) <= *limit)
            }
            Self::MinItems(limit) => {
                data.as_array().is_none_or(|elements| length(elements.len()) >= *limit)
            }
            Self::UniqueItems => data.as_array().is_none_or(|elements| {
                elements.iter().enumerate().all(|(index, element)| {
                    !elements[..index].iter().any(|earlier| deep_equal(earlier, element))
                })
            }),
            Self::Contains(schema) => return contains(schema, state, data),
            Self::MaxContains(limit) => match (data.as_array(), state.contained) {
                (Some(_), Some(contained)) => contained <= *limit,
                _ => true,
            },
            Self::MinContains(limit) => match (data.as_array(), state.contained) {
                (Some(_), Some(contained)) => contained >= *limit,
                _ => true,
            },
            Self::If(schema) => {
                if local.has_keyword("then") || local.has_keyword("else") {
                    let valid = Cell::new(true);
                    let mut sub_state = State { valid: &valid, ..state.cleared_sub_state() };
                    schema.validate(&mut sub_state, data)?;
                    state.if_result = Some(valid.get());
                }
                true
            }
            Self::Then(schema) => {
                if state.if_result == Some(true) {
                    let mut sub_state = state.sub_state();
                    schema.validate(&mut sub_state, data)?;
                    state.update_evaluated(&sub_state);
                }
                true
            }
            Self::Else(schema) => {
                if state.if_result == Some(false) {
                    schema.validate(&mut state.sub_state(), data)?;
                }
                true
            }
            Self::Format(format) => data.as_str().is_none_or(|text| format.is_valid(text)),
            Self::Properties(schemas) => return properties(schemas, state, data),
            Self::AdditionalProperties(schema) => return additional_properties(schema, state, data),
            Self::AdditionalItems(schema) => return additional_items(schema, state, data),
            Self::UnevaluatedProperties(schema) => return unevaluated_properties(schema, state, data),
            Self::UnevaluatedItems(schema) => return unevaluated_items(schema, state, data),
        };
        if !valid {
            state.add_error();
        }
        Ok(())
    }
}

/// Go `Not.ValidateKeyword`.
fn not<'d>(schema: &Arc<Schema>, state: &mut State<'d, '_>, data: Instance<'d>) -> Validation {
    let valid = Cell::new(true);
    let mut sub_state = State { valid: &valid, ..state.sub_state() };
    schema.validate(&mut sub_state, data)?;
    if valid.get() {
        state.add_error();
    }
    Ok(())
}

/// Go `PatternProperties.ValidateKeyword`.
fn pattern_properties<'d>(patterns: &[PatternSchema], state: &mut State<'d, '_>, data: Instance<'d>) -> Validation {
    for (key, value) in data.as_object().into_iter().flatten() {
        for pattern in patterns {
            if !pattern.re.is_match(key) {
                continue;
            }
            state.set_evaluated_name(key);
            let valid = Cell::new(true);
            let mut sub_state = State { valid: &valid, ..state.sub_state() };
            let schema = pattern.schema.as_ref();
            validate_child(schema, &mut sub_state, Instance::Value(value))?;
            if valid.get() {
                state.update_evaluated(&sub_state);
            } else {
                state.add_error();
            }
        }
    }
    Ok(())
}

/// Go `PropertyNames.ValidateKeyword`.
fn property_names<'d>(schema: &Arc<Schema>, state: &mut State<'d, '_>, data: Instance<'d>) -> Validation {
    for (key, value) in data.as_object().into_iter().flatten() {
        schema.validate(&mut state.sub_state(), Instance::Name(key, value))?;
    }
    Ok(())
}

/// Go `DependentSchemas.ValidateKeyword`.
fn dependent_schemas<'d>(schemas: &BTreeMap<String, Child>, state: &mut State<'d, '_>, data: Instance<'d>) -> Validation {
    if let Some(object) = data.as_object() {
        for (name, schema) in schemas {
            if object.contains_key(name) {
                validate_child(schema.as_ref(), &mut state.sub_state(), data)?;
            }
        }
    }
    Ok(())
}

/// Go `Items.ValidateKeyword`.
fn items<'d>(items: &Items, state: &mut State<'d, '_>, data: Instance<'d>) -> Validation {
    let elements = data.as_array().unwrap_or_default();
    let mut sub_state = state.sub_state();
    for (index, element) in elements.iter().enumerate() {
        let schema = items.schemas.get(if items.single { 0 } else { index });
        let Some(schema) = schema else { break };
        sub_state.clear();
        validate_child(schema.as_ref(), &mut sub_state, Instance::Value(element))?;
        sub_state.last_evaluated_index = length(index);
        state.update_evaluated(&sub_state);
    }
    Ok(())
}

/// Go `Contains.ValidateKeyword`.
fn contains<'d>(schema: &Arc<Schema>, state: &mut State<'d, '_>, data: Instance<'d>) -> Validation {
    let Some(elements) = data.as_array() else { return Ok(()) };
    let mut matched = 0;
    let valid = Cell::new(true);
    let mut sub_state = State { valid: &valid, ..state.sub_state() };
    for element in elements {
        sub_state.clear();
        valid.set(true);
        schema.validate(&mut sub_state, Instance::Value(element))?;
        matched += i64::from(valid.get());
    }
    if matched > 0 {
        state.contained = Some(matched);
    } else {
        state.add_error();
    }
    Ok(())
}

/// Go `Properties.ValidateKeyword`.
fn properties<'d>(schemas: &BTreeMap<String, Child>, state: &mut State<'d, '_>, data: Instance<'d>) -> Validation {
    let Some(object) = data.as_object() else { return Ok(()) };
    let valid = Cell::new(true);
    let mut sub_state = State { valid: &valid, ..state.sub_state() };
    for (name, schema) in schemas {
        let Some((key, value)) = object.get_key_value(name) else { continue };
        state.set_evaluated_name(key);
        sub_state.clear();
        valid.set(true);
        validate_child(schema.as_ref(), &mut sub_state, Instance::Value(value))?;
        if valid.get() {
            state.update_evaluated(&sub_state);
        } else {
            state.add_error();
        }
    }
    Ok(())
}

/// Go `AdditionalProperties.ValidateKeyword`.
fn additional_properties<'d>(schema: &Arc<Schema>, state: &mut State<'d, '_>, data: Instance<'d>) -> Validation {
    let mut sub_state = state.cleared_sub_state();
    for (key, value) in data.as_object().into_iter().flatten() {
        if state.is_evaluated_name(key) {
            continue;
        }
        if schema.kind == SchemaType::False {
            state.add_error();
            break;
        }
        state.set_evaluated_name(key);
        sub_state.clear();
        schema.validate(&mut sub_state, Instance::Value(value))?;
        state.update_evaluated(&sub_state);
    }
    Ok(())
}

/// Go `AdditionalItems.ValidateKeyword`.
fn additional_items<'d>(schema: &Arc<Schema>, state: &mut State<'d, '_>, data: Instance<'d>) -> Validation {
    let elements = data.as_array().unwrap_or_default();
    if state.last_evaluated_index < 0 {
        return Ok(());
    }
    let first = usize::try_from(state.last_evaluated_index).unwrap_or(0) + 1;
    for (index, element) in elements.iter().enumerate().skip(first) {
        if schema.kind == SchemaType::False {
            state.add_error();
            break;
        }
        let mut sub_state = state.cleared_sub_state();
        sub_state.last_evaluated_index = length(index);
        schema.validate(&mut sub_state, Instance::Value(element))?;
        state.update_evaluated(&sub_state);
    }
    Ok(())
}

/// Go `UnevaluatedProperties.ValidateKeyword`.
fn unevaluated_properties<'d>(schema: &Arc<Schema>, state: &mut State<'d, '_>, data: Instance<'d>) -> Validation {
    let mut sub_state = state.cleared_sub_state();
    for (key, value) in data.as_object().into_iter().flatten() {
        if !state.is_evaluated_name(key) {
            schema.validate(&mut sub_state, Instance::Value(value))?;
        }
    }
    Ok(())
}

/// Go `UnevaluatedItems.ValidateKeyword`.
fn unevaluated_items<'d>(schema: &Arc<Schema>, state: &mut State<'d, '_>, data: Instance<'d>) -> Validation {
    let first = usize::try_from(state.last_evaluated_index + 1).unwrap_or(0);
    for element in data.as_array().unwrap_or_default().iter().skip(first) {
        schema.validate(&mut state.cleared_sub_state(), Instance::Value(element))?;
    }
    Ok(())
}

fn length(count: usize) -> i64 {
    i64::try_from(count).unwrap_or(i64::MAX)
}

/// Go joins the wanted values for the message and cuts the last separator,
/// which an empty list does not have.
fn empty_list() -> RuntimeError {
    RuntimeError("runtime error: slice bounds out of range [:-1]".to_owned())
}

/// Go `Type.ValidateKeyword`.
fn is_one_of_types(types: &[String], data: Instance<'_>) -> Result<bool, RuntimeError> {
    let actual = data.data_type();
    for wanted in types {
        if actual == wanted || (actual == "integer" && wanted == "number") {
            return Ok(true);
        }
        // Go `DataTypeWithHint`: text `strconv.ParseBool` reads is a boolean.
        if wanted == "boolean"
            && data.as_str().is_some_and(|text| tidb_go_strconv::parse_bool(text).is_ok())
        {
            return Ok(true);
        }
    }
    if types.is_empty() {
        return Err(empty_list());
    }
    Ok(false)
}

fn all_of<'d>(
    schemas: &[Option<Arc<Schema>>],
    state: &mut State<'d, '_>,
    data: Instance<'d>,
) -> Validation {
    let mut evaluated = state.cleared_sub_state();
    let mut all_valid = true;
    for schema in schemas {
        let valid = Cell::new(true);
        let mut sub_state = State { valid: &valid, ..state.cleared_sub_state() };
        validate_child(schema.as_ref(), &mut sub_state, data)?;
        evaluated.update_evaluated(&sub_state);
        all_valid &= valid.get();
    }
    if all_valid {
        state.update_evaluated(&evaluated);
    } else {
        state.add_error();
    }
    Ok(())
}

fn any_of<'d>(
    schemas: &[Option<Arc<Schema>>],
    state: &mut State<'d, '_>,
    data: Instance<'d>,
) -> Validation {
    for schema in schemas {
        let valid = Cell::new(true);
        let mut sub_state = State { valid: &valid, ..state.cleared_sub_state() };
        validate_child(schema.as_ref(), &mut sub_state, data)?;
        if valid.get() {
            state.update_evaluated(&sub_state);
            return Ok(());
        }
    }
    state.add_error();
    Ok(())
}

fn one_of<'d>(
    schemas: &[Option<Arc<Schema>>],
    state: &mut State<'d, '_>,
    data: Instance<'d>,
) -> Validation {
    let mut evaluated = state.cleared_sub_state();
    let mut matched = false;
    for schema in schemas {
        let valid = Cell::new(true);
        let mut sub_state = State { valid: &valid, ..state.cleared_sub_state() };
        validate_child(schema.as_ref(), &mut sub_state, data)?;
        evaluated.update_evaluated(&sub_state);
        if valid.get() {
            if matched {
                state.add_error();
                return Ok(());
            }
            matched = true;
        }
    }
    if matched {
        state.update_evaluated(&evaluated);
    } else {
        state.add_error();
    }
    Ok(())
}

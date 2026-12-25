//! Go `schema.go` and the `UnmarshalJSON` of every keyword.

use std::collections::BTreeMap;
use std::sync::Arc;

use serde_json::Value as Json;
use tidb_go_regexp::{compile_predicate, RegexpPredicate};

use crate::format::Format;
use crate::reference::is_local_schema_id;
use crate::ParseError;

/// A schema-valued member. A JSON `null` where Go holds a `*Schema` leaves the
/// pointer nil.
pub(crate) type Child = Option<Arc<Schema>>;

/// Go `Schema`.
#[derive(Debug, Default)]
pub(crate) struct Schema {
    pub(crate) kind: SchemaType,
    pub(crate) id: String,
    pub(crate) anchor: Option<String>,
    /// In evaluation order.
    pub(crate) keywords: Vec<(&'static str, Keyword)>,
}

/// Go `schemaType`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum SchemaType {
    #[default]
    Object,
    False,
    True,
}

/// The keywords that take part in validation or in references.
#[derive(Debug)]
pub(crate) enum Keyword {
    Ref(Reference),
    RecursiveRef(Reference),
    RecursiveAnchor(Arc<Schema>),
    Defs(BTreeMap<String, Child>),
    Type(Vec<String>),
    Enum(Vec<Json>),
    Const(Json),
    MultipleOf(f64),
    Maximum(f64),
    ExclusiveMaximum(f64),
    Minimum(f64),
    ExclusiveMinimum(f64),
    MaxLength(i64),
    MinLength(i64),
    Pattern(RegexpPredicate),
    AllOf(Vec<Child>),
    AnyOf(Vec<Child>),
    OneOf(Vec<Child>),
    Not(Arc<Schema>),
    PatternProperties(Vec<PatternSchema>),
    Required(Vec<String>),
    PropertyNames(Arc<Schema>),
    MaxProperties(i64),
    MinProperties(i64),
    DependentSchemas(BTreeMap<String, Child>),
    DependentRequired(BTreeMap<String, Vec<String>>),
    Items(Items),
    MaxItems(i64),
    MinItems(i64),
    /// Go never looks at the keyword's value: `false` asks for unique items
    /// too.
    UniqueItems,
    Contains(Arc<Schema>),
    If(Arc<Schema>),
    Format(Format),
    Properties(BTreeMap<String, Child>),
    MaxContains(i64),
    MinContains(i64),
    Then(Arc<Schema>),
    Else(Arc<Schema>),
    AdditionalProperties(Arc<Schema>),
    AdditionalItems(Arc<Schema>),
    UnevaluatedProperties(Arc<Schema>),
    UnevaluatedItems(Arc<Schema>),
}

/// Go `Ref.reference` and `RecursiveRef.reference`.
#[derive(Debug)]
pub(crate) struct Reference(pub(crate) String);

/// Go `patternSchema`.
#[derive(Debug)]
pub(crate) struct PatternSchema {
    pub(crate) key: String,
    pub(crate) re: RegexpPredicate,
    pub(crate) schema: Child,
}

/// Go `Items`.
#[derive(Debug)]
pub(crate) struct Items {
    pub(crate) single: bool,
    pub(crate) schemas: Vec<Child>,
}

/// The keywords `LoadDraft2019_09` registers, in evaluation order: by
/// `GetKeywordOrder`, then by registration. Those that only annotate are
/// parsed for their errors.
const KEYWORDS: &[&str] = &[
    "$ref",
    "$recursiveRef",
    "$schema",
    "$id",
    "description",
    "title",
    "$comment",
    "examples",
    "readOnly",
    "writeOnly",
    "$anchor",
    "$recursiveAnchor",
    "$defs",
    "default",
    "type",
    "enum",
    "const",
    "multipleOf",
    "maximum",
    "exclusiveMaximum",
    "minimum",
    "exclusiveMinimum",
    "maxLength",
    "minLength",
    "pattern",
    "allOf",
    "anyOf",
    "oneOf",
    "not",
    "patternProperties",
    "required",
    "propertyNames",
    "maxProperties",
    "minProperties",
    "dependentSchemas",
    "dependentRequired",
    "items",
    "maxItems",
    "minItems",
    "uniqueItems",
    "contains",
    "if",
    "format",
    "properties",
    "maxContains",
    "minContains",
    "then",
    "else",
    "additionalProperties",
    "additionalItems",
    "unevaluatedProperties",
    "unevaluatedItems",
];

impl Schema {
    /// Go `Schema.UnmarshalJSON`.
    pub(crate) fn parse(value: &Json) -> Result<Self, ParseError> {
        let object = match value {
            Json::Bool(true) => return Ok(Self { kind: SchemaType::True, ..Self::default() }),
            // `null` leaves Go's bool as it was: false.
            Json::Bool(false) | Json::Null => {
                return Ok(Self { kind: SchemaType::False, ..Self::default() })
            }
            Json::Object(object) => object,
            _ => return Err(type_error(value, "jsonschema._schema")),
        };
        let id = match object.get("$id") {
            None | Some(Json::Null) => String::new(),
            Some(Json::String(id)) => id.clone(),
            Some(id) => {
                return Err(ParseError::Type(format!(
                    "json: cannot unmarshal {} into Go struct field _schema.$id of type string",
                    kind_name(id)
                )))
            }
        };
        let mut schema = Self { id, ..Self::default() };
        for &name in KEYWORDS {
            let Some(value) = object.get(name) else { continue };
            let keyword = schema.parse_keyword(name, value).map_err(|error| {
                ParseError::Keyword(format!("error unmarshaling {name} from json: {error}"))
            })?;
            if let Some(keyword) = keyword {
                schema.keywords.push((name, keyword));
            }
        }
        Ok(schema)
    }

    fn parse_keyword(
        &mut self,
        name: &str,
        value: &Json,
    ) -> Result<Option<Keyword>, ParseError> {
        let schema = || Schema::parse(value).map(Arc::new);
        Ok(Some(match name {
            "$schema" | "$id" | "description" | "title" | "$comment" => {
                let ty = match name {
                    "$schema" => "jsonschema.SchemaURI",
                    "$id" => "jsonschema.ID",
                    "description" => "jsonschema.Description",
                    "title" => "jsonschema.Title",
                    _ => "jsonschema.Comment",
                };
                string(value, ty)?;
                return Ok(None);
            }
            "$anchor" => {
                self.anchor = Some(string(value, "jsonschema.Anchor")?);
                return Ok(None);
            }
            "examples" => {
                array(value, "jsonschema.Examples")?;
                return Ok(None);
            }
            "readOnly" => {
                boolean(value, "jsonschema.ReadOnly")?;
                return Ok(None);
            }
            "writeOnly" => {
                boolean(value, "jsonschema.WriteOnly")?;
                return Ok(None);
            }
            "default" => return Ok(None),
            "$ref" => {
                let reference = string(value, "string")?;
                // Go drops the error and keeps the empty string beside it.
                let reference = tidb_go_url::query_unescape(reference.as_bytes())
                    .map(|bytes| String::from_utf8_lossy(&bytes).into_owned())
                    .unwrap_or_default();
                Keyword::Ref(Reference(reference))
            }
            "$recursiveRef" => Keyword::RecursiveRef(Reference(string(value, "string")?)),
            "$recursiveAnchor" => Keyword::RecursiveAnchor(schema()?),
            "$defs" => Keyword::Defs(schema_map(value, "jsonschema.Defs")?),
            "type" => Keyword::Type(types(value)?),
            "enum" => Keyword::Enum(array(value, "jsonschema.Enum")?.to_vec()),
            "const" => Keyword::Const(value.clone()),
            "multipleOf" => Keyword::MultipleOf(double(value, "jsonschema.MultipleOf")?),
            "maximum" => Keyword::Maximum(double(value, "jsonschema.Maximum")?),
            "exclusiveMaximum" => {
                Keyword::ExclusiveMaximum(double(value, "jsonschema.ExclusiveMaximum")?)
            }
            "minimum" => Keyword::Minimum(double(value, "jsonschema.Minimum")?),
            "exclusiveMinimum" => {
                Keyword::ExclusiveMinimum(double(value, "jsonschema.ExclusiveMinimum")?)
            }
            "maxLength" => Keyword::MaxLength(integer(value, "jsonschema.MaxLength")?),
            "minLength" => Keyword::MinLength(integer(value, "jsonschema.MinLength")?),
            "pattern" => Keyword::Pattern(pattern(&string(value, "string")?)?),
            "allOf" => Keyword::AllOf(schemas(value, "jsonschema.AllOf")?),
            "anyOf" => Keyword::AnyOf(schemas(value, "jsonschema.AnyOf")?),
            "oneOf" => Keyword::OneOf(schemas(value, "jsonschema.OneOf")?),
            "not" => Keyword::Not(schema()?),
            "patternProperties" => {
                let schemas = schema_map(value, "map[string]*jsonschema.Schema")?;
                let mut patterns = Vec::with_capacity(schemas.len());
                for (key, schema) in schemas {
                    let re = pattern(&key).map_err(|error| {
                        ParseError::Keyword(format!("invalid pattern: {key}: {error}"))
                    })?;
                    patterns.push(PatternSchema { key, re, schema });
                }
                Keyword::PatternProperties(patterns)
            }
            "required" => Keyword::Required(strings(value, "jsonschema.Required", "Required")?),
            "propertyNames" => Keyword::PropertyNames(schema()?),
            "maxProperties" => Keyword::MaxProperties(integer(value, "jsonschema.MaxProperties")?),
            "minProperties" => Keyword::MinProperties(integer(value, "jsonschema.MinProperties")?),
            "dependentSchemas" => {
                // The members are Go values, not pointers: `null` is `false`.
                let mut schemas = BTreeMap::new();
                for (key, value) in members(value, "jsonschema._dependentSchemas")? {
                    schemas.insert(key.clone(), Some(Arc::new(Schema::parse(value)?)));
                }
                Keyword::DependentSchemas(schemas)
            }
            "dependentRequired" => {
                let mut required = BTreeMap::new();
                for (key, value) in members(value, "jsonschema._dependentRequired")? {
                    let place = format!("_dependentRequired.{key}");
                    if !value.is_array() && !value.is_null() {
                        return Err(ParseError::Type(format!(
                            "json: cannot unmarshal {} into Go struct field {place} of type []string",
                            kind_name(value)
                        )));
                    }
                    required.insert(key.clone(), strings(value, "[]string", &place)?);
                }
                Keyword::DependentRequired(required)
            }
            "items" => Keyword::Items(match Schema::parse(value) {
                Ok(schema) => Items { single: true, schemas: vec![Some(Arc::new(schema))] },
                Err(_) => {
                    Items { single: false, schemas: schemas(value, "[]*jsonschema.Schema")? }
                }
            }),
            "maxItems" => Keyword::MaxItems(integer(value, "jsonschema.MaxItems")?),
            "minItems" => Keyword::MinItems(integer(value, "jsonschema.MinItems")?),
            "uniqueItems" => {
                boolean(value, "jsonschema.UniqueItems")?;
                Keyword::UniqueItems
            }
            "contains" => Keyword::Contains(schema()?),
            "if" => Keyword::If(schema()?),
            "format" => Keyword::Format(Format::new(&string(value, "jsonschema.Format")?)),
            "properties" => Keyword::Properties(schema_map(value, "jsonschema.Properties")?),
            "maxContains" => Keyword::MaxContains(integer(value, "jsonschema.MaxContains")?),
            "minContains" => Keyword::MinContains(integer(value, "jsonschema.MinContains")?),
            "then" => Keyword::Then(schema()?),
            "else" => Keyword::Else(schema()?),
            "additionalProperties" => Keyword::AdditionalProperties(schema()?),
            "additionalItems" => Keyword::AdditionalItems(schema()?),
            "unevaluatedProperties" => Keyword::UnevaluatedProperties(schema()?),
            "unevaluatedItems" => Keyword::UnevaluatedItems(schema()?),
            _ => unreachable!("every name in KEYWORDS is parsed"),
        }))
    }

    /// Go `Schema.HasKeyword`.
    pub(crate) fn has_keyword(&self, name: &str) -> bool {
        self.keyword(name).is_some()
    }

    pub(crate) fn keyword(&self, name: &str) -> Option<&Keyword> {
        self.keywords.iter().find(|(key, _)| *key == name).map(|(_, keyword)| keyword)
    }

    /// The schemas the keywords' `Register` methods pass on to.
    pub(crate) fn children(&self) -> impl Iterator<Item = Option<&Arc<Schema>>> {
        self.keywords.iter().flat_map(|(_, keyword)| keyword.children())
    }

    /// Whether validation needs the reference registry; see
    /// [`crate::JsonSchema`].
    pub(crate) fn has_references(&self) -> bool {
        is_local_schema_id(&self.id)
            || self.has_keyword("$ref")
            || self.has_keyword("$recursiveRef")
            || self.children().any(|child| child.is_none_or(|child| child.has_references()))
    }
}

impl Keyword {
    fn children(&self) -> Vec<Option<&Arc<Schema>>> {
        match self {
            Self::Defs(schemas) | Self::Properties(schemas) | Self::DependentSchemas(schemas) => {
                schemas.values().map(Option::as_ref).collect()
            }
            Self::PatternProperties(patterns) => {
                patterns.iter().map(|pattern| pattern.schema.as_ref()).collect()
            }
            Self::AllOf(schemas)
            | Self::AnyOf(schemas)
            | Self::OneOf(schemas)
            | Self::Items(Items { schemas, .. }) => schemas.iter().map(Option::as_ref).collect(),
            _ => self.schema().map(Some).into_iter().collect(),
        }
    }

    /// The schema of a keyword that is one itself.
    pub(crate) fn schema(&self) -> Option<&Arc<Schema>> {
        match self {
            Self::RecursiveAnchor(schema)
            | Self::Not(schema)
            | Self::PropertyNames(schema)
            | Self::Contains(schema)
            | Self::If(schema)
            | Self::Then(schema)
            | Self::Else(schema)
            | Self::AdditionalProperties(schema)
            | Self::AdditionalItems(schema)
            | Self::UnevaluatedProperties(schema)
            | Self::UnevaluatedItems(schema) => Some(schema),
            _ => None,
        }
    }
}

fn kind_name(value: &Json) -> &'static str {
    match value {
        Json::Null => "null",
        Json::Bool(_) => "bool",
        Json::Number(_) => "number",
        Json::String(_) => "string",
        Json::Array(_) => "array",
        Json::Object(_) => "object",
    }
}

fn cannot_unmarshal(value: &str, ty: &str) -> ParseError {
    ParseError::Type(format!("json: cannot unmarshal {value} into Go value of type {ty}"))
}

fn type_error(value: &Json, ty: &str) -> ParseError {
    cannot_unmarshal(kind_name(value), ty)
}

// Go's decoder leaves a target at its zero value for a JSON `null`.

fn string(value: &Json, ty: &str) -> Result<String, ParseError> {
    match value {
        Json::Null => Ok(String::new()),
        Json::String(text) => Ok(text.clone()),
        _ => Err(type_error(value, ty)),
    }
}

fn boolean(value: &Json, ty: &str) -> Result<(), ParseError> {
    match value {
        Json::Null | Json::Bool(_) => Ok(()),
        _ => Err(type_error(value, ty)),
    }
}

fn double(value: &Json, ty: &str) -> Result<f64, ParseError> {
    match value {
        Json::Null => Ok(0.0),
        Json::Number(number) => Ok(number.as_f64().unwrap_or(f64::NAN)),
        _ => Err(type_error(value, ty)),
    }
}

fn integer(value: &Json, ty: &str) -> Result<i64, ParseError> {
    match value {
        Json::Null => Ok(0),
        Json::Number(number) => number
            .as_i64()
            .ok_or_else(|| cannot_unmarshal(&format!("number {}", number_text(number)), ty)),
        _ => Err(type_error(value, ty)),
    }
}

/// The text TiDB hands to Go's decoder for a JSON number
/// (`BinaryJSON.marshalFloat64To`).
fn number_text(number: &serde_json::Number) -> String {
    let Some(value) = number.as_f64().filter(|_| number.is_f64()) else {
        return number.to_string();
    };
    let magnitude = value.abs();
    if magnitude != 0.0 && !(1e-15..1e15).contains(&magnitude) {
        return format!("{value:e}");
    }
    let text = value.to_string();
    if text.contains('.') { text } else { text + ".0" }
}

fn array<'a>(value: &'a Json, ty: &str) -> Result<&'a [Json], ParseError> {
    match value {
        Json::Null => Ok(&[]),
        Json::Array(items) => Ok(items),
        _ => Err(type_error(value, ty)),
    }
}

fn members<'a>(
    value: &'a Json,
    ty: &str,
) -> Result<impl Iterator<Item = (&'a String, &'a Json)>, ParseError> {
    match value {
        Json::Null => Ok(None.into_iter().flatten()),
        Json::Object(object) => Ok(Some(object.iter()).into_iter().flatten()),
        _ => Err(type_error(value, ty)),
    }
}

/// `place` is how Go's decoder names the list in the error of an element.
fn strings(value: &Json, ty: &str, place: &str) -> Result<Vec<String>, ParseError> {
    let element = |(index, item): (usize, &Json)| match item {
        Json::Null => Ok(String::new()),
        Json::String(text) => Ok(text.clone()),
        _ => Err(ParseError::Type(format!(
            "json: cannot unmarshal {} into {place}.{index} of type string",
            kind_name(item)
        ))),
    };
    array(value, ty)?.iter().enumerate().map(element).collect()
}

fn child(value: &Json) -> Result<Child, ParseError> {
    if value.is_null() {
        return Ok(None);
    }
    Schema::parse(value).map(|schema| Some(Arc::new(schema)))
}

fn schemas(value: &Json, ty: &str) -> Result<Vec<Child>, ParseError> {
    array(value, ty)?.iter().map(child).collect()
}

fn schema_map(value: &Json, ty: &str) -> Result<BTreeMap<String, Child>, ParseError> {
    members(value, ty)?.map(|(key, value)| Ok((key.clone(), child(value)?))).collect()
}

fn pattern(text: &str) -> Result<RegexpPredicate, ParseError> {
    compile_predicate(text, false, false, false)
        .map_err(|error| ParseError::Keyword(tidb_go_regexp::error_text(text, &error)))
}

/// Go `Type.UnmarshalJSON`.
fn types(value: &Json) -> Result<Vec<String>, ParseError> {
    let names = match string(value, "string") {
        Ok(name) => vec![name],
        Err(_) => strings(value, "[]string", "")?,
    };
    for name in &names {
        if !matches!(
            name.as_str(),
            "null" | "boolean" | "object" | "array" | "number" | "string" | "integer"
        ) {
            return Err(ParseError::Keyword(format!("\"{name}\" is not a valid type")));
        }
    }
    Ok(names)
}

//! Go `schema_registry.go`, `util.go`, and `$ref` and `$recursiveRef` of
//! `keywords_core.go`: how a validation finds the schemas its references name.

use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::rc::Rc;
use std::sync::{Arc, Mutex, PoisonError};

use serde_json::Value as Json;
use tidb_go_url::{parse, URL};

use crate::schema::{Child, Items, Keyword, Reference, Schema};
use crate::validate::{validate_child, Instance, State, Validation};
use crate::RuntimeError;

/// The documents fetched for external references. A failure is not kept: the
/// next validation tries again.
#[derive(Debug, Default)]
pub(crate) struct FetchedSchemas(Mutex<HashMap<String, Arc<Schema>>>);

impl FetchedSchemas {
    fn get(&self, uri: &str) -> Option<Arc<Schema>> {
        let known = |schemas: &Self| {
            schemas.0.lock().unwrap_or_else(PoisonError::into_inner).get(uri).cloned()
        };
        if let Some(schema) = known(self) {
            return Some(schema);
        }
        let schema = Arc::new(fetch_schema(uri)?);
        // The document that came first stays: its schemas may be in use.
        let mut schemas = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        Some(schemas.entry(uri.to_owned()).or_insert(schema).clone())
    }

    fn get_known(&self, uri: &str) -> Option<Arc<Schema>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner).get(uri).cloned()
    }
}

/// Go `FetchSchema`.
fn fetch_schema(uri: &str) -> Option<Schema> {
    let url = parse(uri).ok()?;
    let body = match url.scheme.as_slice() {
        b"http" | b"https" => {
            let client = reqwest::blocking::Client::builder().no_proxy().build().ok()?;
            client.get(url.string()).send().ok()?.bytes().ok()?.to_vec()
        }
        b"file" => std::fs::read(String::from_utf8(url.path).ok()?).ok()?,
        _ => return None,
    };
    Schema::parse(&serde_json::from_slice(&body).ok()?).ok()
}

/// The part of Go `ValidationState` that only references read.
#[derive(Clone)]
pub(crate) struct Scope {
    root: Arc<Schema>,
    base_uri: Rc<str>,
    pub(crate) recursive_anchor: Option<Arc<Schema>>,
}

impl Scope {
    pub(crate) fn new(root: &Arc<Schema>) -> Self {
        Self { root: root.clone(), base_uri: Rc::from(""), recursive_anchor: None }
    }
}

/// What Go `Ref` and `RecursiveRef` keep once resolved.
#[derive(Clone, Default)]
struct Resolved {
    schema: Option<Arc<Schema>>,
    root: Option<Arc<Schema>>,
}

/// One validation's view of the schemas by name. The addresses it keys by
/// belong to documents that live as long as the validation.
pub(crate) struct References<'a> {
    fetched: &'a FetchedSchemas,
    registry: RefCell<Registry>,
    resolved: RefCell<HashMap<*const Reference, Resolved>>,
    /// The references being followed, with the location each applies to.
    active: RefCell<HashSet<(*const Reference, *const Json)>>,
}

#[derive(Default)]
struct Registry {
    /// Go `Schema.docPath`.
    doc_paths: HashMap<*const Schema, String>,
    /// Go `Schema.hasRegistered`.
    registered: HashSet<*const Schema>,
    /// Go `SchemaRegistry.schemaLookup`, by document address.
    documents: HashMap<String, Arc<Schema>>,
    /// Go `SchemaRegistry.contextLookup` of the local registry, a nil map
    /// until the first anchor.
    local: Option<HashMap<String, Arc<Schema>>>,
}

fn nil_pointer() -> RuntimeError {
    RuntimeError("runtime error: invalid memory address or nil pointer dereference".to_owned())
}

impl Registry {
    fn doc_path(&self, schema: &Arc<Schema>) -> &str {
        self.doc_paths.get(&Arc::as_ptr(schema)).map_or("", String::as_str)
    }

    /// Go `Schema.Register`.
    fn register(&mut self, schema: Option<&Arc<Schema>>, uri: &str) -> Validation {
        let schema = schema.ok_or_else(nil_pointer)?;
        if !self.registered.insert(Arc::as_ptr(schema)) {
            return Ok(());
        }
        self.register_local(schema)?;
        let mut address = schema.id.clone();
        if !uri.is_empty() && !address.is_empty() {
            address = safe_resolve_url(uri, &address);
        }
        let mut uri = uri.to_owned();
        if self.doc_path(schema).is_empty() && !address.is_empty() && !address.starts_with('#') {
            uri = match parse(&address) {
                Ok(url) => url.string(),
                Err(_) => safe_resolve_url("https://qri.io", &address),
            };
            if !uri.is_empty() {
                self.doc_paths.insert(Arc::as_ptr(schema), uri.clone());
                self.documents.insert(uri.clone(), schema.clone());
            }
        }
        for child in schema.children() {
            self.register(child, &uri)?;
        }
        Ok(())
    }

    /// Go `SchemaRegistry.RegisterLocal`.
    fn register_local(&mut self, schema: &Arc<Schema>) -> Validation {
        if is_local_schema_id(&schema.id) {
            let Some(local) = &mut self.local else {
                return Err(RuntimeError("assignment to entry in nil map".to_owned()));
            };
            local.insert(schema.id.clone(), schema.clone());
        }
        if let Some(anchor) = &schema.anchor {
            let address = format!("{}#{anchor}", self.doc_path(schema));
            self.local.get_or_insert_default().insert(address, schema.clone());
        }
        Ok(())
    }

    /// Go `SchemaRegistry.GetLocal`.
    fn get_local(&self, uri: &str) -> Option<Arc<Schema>> {
        self.local.as_ref()?.get(uri.trim_end_matches('#')).cloned()
    }

    /// Go `Schema.Resolve`: walks the pointer and gives the schema it ends at
    /// its document address.
    fn resolve(
        &mut self,
        schema: &Arc<Schema>,
        pointer: &[String],
        uri: &str,
    ) -> Result<Option<Arc<Schema>>, RuntimeError> {
        let Some((head, tail)) = pointer.split_first() else {
            let doc_path = match self.doc_path(schema) {
                "" => uri.to_owned(),
                doc_path => safe_resolve_url(uri, doc_path),
            };
            self.doc_paths.insert(Arc::as_ptr(schema), doc_path);
            return Ok(Some(schema.clone()));
        };
        let mut uri = uri.to_owned();
        if !schema.id.is_empty() {
            match parse(&schema.id) {
                Ok(id) if id.is_abs() => uri.clone_from(&schema.id),
                Ok(_) => uri = safe_resolve_url(&uri, &schema.id),
                Err(_) => {}
            }
        }
        match schema.keyword(head) {
            Some(keyword) => self.resolve_keyword(keyword, tail, &uri),
            None => Ok(None),
        }
    }

    /// Go `Keyword.Resolve`.
    fn resolve_keyword(
        &mut self,
        keyword: &Keyword,
        pointer: &[String],
        uri: &str,
    ) -> Result<Option<Arc<Schema>>, RuntimeError> {
        // Go resolves nothing inside `if`.
        if matches!(keyword, Keyword::If(_)) {
            return Ok(None);
        }
        if let Some(schema) = keyword.schema() {
            return self.resolve(schema, pointer, uri);
        }
        let Some((head, tail)) = pointer.split_first() else { return Ok(None) };
        let child: Option<&Child> = match keyword {
            Keyword::Defs(schemas)
            | Keyword::Properties(schemas)
            | Keyword::DependentSchemas(schemas) => schemas.get(head),
            Keyword::PatternProperties(patterns) => {
                let pattern = patterns.iter().find(|pattern| pattern.key == *head);
                // Go goes on with the nil schema of an empty `patternSchema`.
                Some(&pattern.ok_or_else(nil_pointer)?.schema)
            }
            Keyword::AllOf(schemas)
            | Keyword::AnyOf(schemas)
            | Keyword::OneOf(schemas)
            | Keyword::Items(Items { schemas, .. }) => {
                head.parse().ok().and_then(|index: usize| schemas.get(index))
            }
            _ => None,
        };
        match child {
            Some(child) => self.resolve(child.as_ref().ok_or_else(nil_pointer)?, tail, uri),
            None => Ok(None),
        }
    }
}

impl<'a> References<'a> {
    pub(crate) fn new(fetched: &'a FetchedSchemas) -> Self {
        Self {
            fetched,
            registry: RefCell::default(),
            resolved: RefCell::default(),
            active: RefCell::default(),
        }
    }

    /// The start of Go `Schema.ValidateKeyword`: registers the schema and
    /// moves the base address to its document.
    pub(crate) fn enter(&self, schema: &Arc<Schema>, scope: &mut Scope) -> Validation {
        let mut registry = self.registry.borrow_mut();
        registry.register(Some(schema), "")?;
        registry.register_local(schema)?;
        if !schema.has_keyword("$ref") {
            let doc_path = registry.doc_path(schema);
            if scope.base_uri.is_empty() {
                scope.base_uri = Rc::from(doc_path);
            } else if !doc_path.is_empty() {
                match parse(doc_path) {
                    Ok(url) if url.is_abs() => scope.base_uri = Rc::from(doc_path),
                    Ok(_) => {
                        scope.base_uri = Rc::from(safe_resolve_url(&scope.base_uri, doc_path));
                    }
                    Err(_) => {}
                }
            }
        }
        if scope.base_uri.ends_with('#') {
            scope.base_uri = Rc::from(scope.base_uri.trim_end_matches('#'));
        }
        Ok(())
    }

    /// Go `SchemaRegistry.Get`.
    fn get(&self, uri: &str) -> Option<Arc<Schema>> {
        let uri = uri.trim_end_matches('#');
        if let Some(schema) = self.registry.borrow().documents.get(uri) {
            return Some(schema.clone());
        }
        let schema = self.fetched.get(uri)?;
        let mut registry = self.registry.borrow_mut();
        registry.doc_paths.insert(Arc::as_ptr(&schema), uri.to_owned());
        registry.documents.insert(uri.to_owned(), schema.clone());
        Some(schema)
    }

    /// Go `SchemaRegistry.GetKnown`.
    fn get_known(&self, uri: &str) -> Option<Arc<Schema>> {
        let uri = uri.trim_end_matches('#');
        let known = self.registry.borrow().documents.get(uri).cloned();
        known.or_else(|| self.fetched.get_known(uri))
    }

    /// Go `Ref._resolveRef`, and `RecursiveRef._resolveRef` when `recursive`.
    fn resolve(
        &self,
        reference: &str,
        recursive: bool,
        mut root: Option<Arc<Schema>>,
        local: &Schema,
        state: &State<'_, '_>,
    ) -> Result<Resolved, RuntimeError> {
        let scope = &state.scope;
        if recursive {
            if let Some(anchor) = &scope.recursive_anchor {
                if scope.base_uri.is_empty() {
                    state.add_error();
                    return Ok(Resolved { schema: None, root });
                }
                let base = self.get(&scope.base_uri);
                if base.is_some_and(|base| base.has_keyword("$recursiveAnchor")) {
                    root = Some(anchor.clone());
                }
            }
        } else {
            root = None;
        }
        if is_local_schema_id(reference) {
            if let Some(schema) = self.registry.borrow().get_local(reference) {
                return Ok(Resolved { schema: Some(schema), root });
            }
        }

        let mut doc_path = scope.base_uri.to_string();
        if let Some(root) = &root {
            let registry = self.registry.borrow();
            if !registry.doc_path(root).is_empty() {
                doc_path = registry.doc_path(root).to_owned();
            }
        }
        let mut parts = reference.split('#');
        let mut address = parts.next().unwrap_or("").to_owned();
        let fragment = parts.next().unwrap_or("");
        if address.trim().is_empty() {
            address = if recursive { &doc_path } else { before_fragment(&doc_path) }.to_owned();
        }
        // `$ref` reads `#name` as `#/name`; `$recursiveRef` reads it as `#`.
        let named = !recursive && !fragment.is_empty() && !fragment.starts_with('/');
        let pointer = match fragment.strip_prefix('/') {
            Some(pointer) => tokens(pointer),
            None if named => tokens(fragment),
            None => Vec::new(),
        };

        if root.is_none() {
            root = if address.is_empty() {
                Some(scope.root.clone())
            } else {
                if parse(&address).is_ok_and(|url| !url.is_abs()) {
                    address = format!("{}{address}", local.id);
                    if !doc_path.is_empty() {
                        address = safe_resolve_url(&folder(&doc_path, recursive), &address);
                    }
                }
                self.get(&address)
            };
        }
        let Some(root) = root else { return Ok(Resolved::default()) };
        if let Some(schema) = self.get_known(reference) {
            return Ok(Resolved { schema: Some(schema), root: Some(root) });
        }

        let mut registry = self.registry.borrow_mut();
        let mut uri = scope.base_uri.to_string();
        if !registry.doc_path(&root).is_empty() {
            uri = registry.doc_path(&root).to_owned();
            if let Some(name) = pointer.first().filter(|_| named) {
                if let Some(schema) = registry.get_local(&format!("#{name}")) {
                    return Ok(Resolved { schema: Some(schema), root: Some(root) });
                }
            }
        }
        // Go `_resolveLocalRef`.
        let schema = if pointer.is_empty() {
            Some(root.clone())
        } else {
            registry.resolve(&root, &pointer, &uri)?
        };
        Ok(Resolved { schema, root: Some(root) })
    }
}

impl Reference {
    /// Go `Ref.ValidateKeyword`, and `RecursiveRef.ValidateKeyword` when
    /// `recursive`.
    pub(crate) fn validate<'d>(
        &self,
        local: &Arc<Schema>,
        recursive: bool,
        state: &mut State<'d, '_>,
        data: Instance<'d>,
    ) -> Validation {
        let references = state.references.expect("a schema with a reference has a registry");
        let step = (std::ptr::from_ref(self), data.location());
        if references.active.borrow().contains(&step) {
            // `$recursiveRef` stops at a location it is already validating.
            // `$ref` does not, and Go's stack overflows.
            if recursive {
                return Ok(());
            }
            return Err(RuntimeError(format!("$ref {} leads back to itself", self.0)));
        }

        let known = references.resolved.borrow().get(&step.0).cloned().unwrap_or_default();
        let resolved = if known.schema.is_some() {
            known
        } else {
            let resolved = references.resolve(&self.0, recursive, known.root, local, state)?;
            references.resolved.borrow_mut().insert(step.0, resolved.clone());
            resolved
        };
        let mut sub_state = state.cleared_sub_state();
        if let Some(root) = resolved.root {
            sub_state.scope.base_uri = Rc::from(references.registry.borrow().doc_path(&root));
            sub_state.scope.root = root;
        }
        references.active.borrow_mut().insert(step);
        validate_child(resolved.schema.as_ref(), &mut sub_state, data)?;
        references.active.borrow_mut().remove(&step);
        state.update_evaluated(&sub_state);
        Ok(())
    }
}

/// Go `jsonpointer.Parse` past the leading `/`.
fn tokens(pointer: &str) -> Vec<String> {
    pointer.split('/').map(|token| token.replace("~1", "/").replace("~0", "~")).collect()
}

fn before_fragment(uri: &str) -> &str {
    uri.split('#').next().unwrap_or("")
}

/// The folder a relative address of the document is relative to. Go forgets
/// the last `/` for `$recursiveRef`.
fn folder(doc_path: &str, recursive: bool) -> String {
    if doc_path.ends_with('/') {
        return doc_path.to_owned();
    }
    let folder = before_fragment(doc_path).rsplit_once('/').map_or("", |(folder, _)| folder);
    if recursive { folder.to_owned() } else { format!("{folder}/") }
}

/// Go `SafeResolveURL`, whose callers go on with the empty string after an
/// error.
fn safe_resolve_url(context: &str, resource: &str) -> String {
    let resolve = || -> Option<URL> {
        let context = parse(context).ok()?;
        let resolved = context.resolve_reference(&parse(resource).ok()?);
        (resolved.scheme != b"file" || context.scheme == b"file").then_some(resolved)
    };
    resolve().map(|url| url.string()).unwrap_or_default()
}

/// Go `IsLocalSchemaID`.
pub(crate) fn is_local_schema_id(id: &str) -> bool {
    id.starts_with('#') && id != "#" && !id.starts_with("#/")
}

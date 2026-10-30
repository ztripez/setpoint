//! Bounded descriptor validation, with offline JSON Schema compilation.
use crate::{FORMAT_VERSION, SettingsDefinition, SettingsGroup};
use serde_json::Value;
use std::collections::BTreeSet;

const DESCRIPTION_LIMIT: usize = 256 * 1024;
const MAX_DEPTH: usize = 32;

/// An unsupported or internally inconsistent settings contribution.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// Descriptor metadata or field references violate the presentation contract.
    #[error("invalid settings description: {0}")]
    Description(String),
    /// JSON Schema cannot be compiled safely using local references only.
    #[error("invalid settings schema: {0}")]
    Schema(String),
    /// A complete desired spec does not satisfy its owner's canonical schema.
    #[error("invalid settings value: {0}")]
    Value(String),
    /// JSON encoding failed while checking the contribution size.
    #[error(transparent)]
    Json(#[from] serde_json::Error),
}

impl SettingsDefinition {
    /// Validate metadata, field pointers, selectors and the complete JSON Schema.
    ///
    /// Descriptions are bounded to 256 KiB and 32 levels of schema/ref nesting.
    /// Only local JSON Pointer references are supported. Templates may omit fields
    /// users must supply, but must contain every fixed selector value.
    /// # Errors
    /// Rejects unsupported versions, duplicates, invalid pointers, unresolvable or
    /// recursive references, external references, invalid schemas and oversized input.
    pub fn validate(&self) -> Result<(), Error> {
        if self.format_version != FORMAT_VERSION {
            return Err(description("unsupported settings format version"));
        }
        if serde_json::to_vec(self)?.len() > DESCRIPTION_LIMIT {
            return Err(description("description exceeds 256 KiB"));
        }
        for (name, value) in [
            ("id", &self.id),
            ("owner", &self.owner),
            ("title", &self.title),
            ("kind", &self.kind),
        ] {
            if value.trim().is_empty() {
                return Err(description(format!("{name} must not be empty")));
            }
        }
        if !self.template.is_object() {
            return Err(description("template must be an object"));
        }
        validate_presentation(&self.schema, &self.groups)?;
        validate_template(&self.schema, &self.template)?;
        let mut selectors = BTreeSet::new();
        for selector in &self.selectors {
            field_schema(&self.schema, &selector.path)?;
            if !selectors.insert(&selector.path) {
                return Err(description("selector paths must be unique"));
            }
            if self.template.pointer(&selector.path) != Some(&selector.value) {
                return Err(description("template does not contain the selector value"));
            }
        }
        Ok(())
    }
}

/// Validate a package-owned object schema and its grouped field presentation.
///
/// This accepts the guest's settings object before a host wraps it in a durable
/// resource spec. It enforces exactly the same schema/field contract used by
/// [`SettingsDefinition::validate`], without inventing a temporary resource kind.
/// # Errors
/// Rejects oversized inputs, invalid schemas, missing field paths, duplicate
/// group/field identities, unsupported references or invalid picker kind names.
pub fn validate_presentation(schema: &Value, groups: &[SettingsGroup]) -> Result<(), Error> {
    if serde_json::to_vec(&(schema, groups))?.len() > DESCRIPTION_LIMIT {
        return Err(description("schema and presentation exceed 256 KiB"));
    }
    validate_schema(schema)?;
    if resolve(schema, schema, 0)?.get("type") != Some(&Value::from("object")) {
        return Err(description("desired-spec schema must describe an object"));
    }
    let mut group_ids = BTreeSet::new();
    let mut paths = BTreeSet::new();
    for group in groups {
        if group.id.trim().is_empty()
            || group.title.trim().is_empty()
            || !group_ids.insert(&group.id)
        {
            return Err(description(
                "group id/title must be nonempty and ids unique",
            ));
        }
        for field in &group.fields {
            if field.title.trim().is_empty() || !paths.insert(&field.path) {
                return Err(description(
                    "field titles must be nonempty and paths unique",
                ));
            }
            field_schema(schema, &field.path)?;
            if field.reference_kinds.as_ref().is_some_and(|kinds| {
                kinds.iter().any(|kind| kind.trim().is_empty())
                    || kinds.iter().collect::<BTreeSet<_>>().len() != kinds.len()
            }) {
                return Err(description(
                    "reference kind names must be nonempty and unique",
                ));
            }
        }
    }
    Ok(())
}

/// Validate authored initial values without requiring fields an operator must supply.
///
/// Templates must be objects. This checks supplied values against a copy of the
/// canonical schema with `required` constraints removed from real subschemas;
/// other constraints are retained. Fully valid templates are accepted unchanged.
/// Partial templates using `oneOf`, `not`, `if` or `contains` are unsupported because
/// removing requirements can change branch selection or match counts.
/// It never fills defaults or changes the schema
/// used for admission. Module-owned semantic validation applies when the operator
/// submits the complete desired spec, not while installing a partial template.
/// # Errors
/// Rejects unsupported schemas, non-object templates and invalid supplied values.
pub fn validate_template(schema: &Value, template: &Value) -> Result<(), Error> {
    if !template.is_object() {
        return Err(description("template must be an object"));
    }
    let validator = validate_schema(schema)?;
    if validator.is_valid(template) {
        return Ok(());
    }
    let mut partial = schema.clone();
    let mut unsupported = false;
    transform_schema(&mut partial, &mut |node| {
        unsupported |= ["oneOf", "not", "if", "contains"]
            .iter()
            .any(|key| node.contains_key(*key));
        node.remove("required");
    });
    if unsupported {
        return Err(description(
            "partial templates with oneOf, not, if or contains require a fully valid authored template",
        ));
    }
    validate_spec(&partial, template)
}

/// Validate a complete desired spec against an offline canonical JSON Schema.
///
/// This is structural validation only. The owning controller or WASM component
/// must still enforce semantic constraints and reject secrets in public fields.
/// # Errors
/// Returns unsupported or invalid schema errors and field-specific value errors.
pub fn validate_spec(schema: &Value, value: &Value) -> Result<(), Error> {
    let validator = validate_schema(schema)?;
    validator
        .validate(value)
        .map_err(|error| Error::Value(format!("{}: {error}", error.instance_path())))
}

fn description(message: impl Into<String>) -> Error {
    Error::Description(message.into())
}

fn validate_schema(schema: &Value) -> Result<jsonschema::Validator, Error> {
    if serde_json::to_vec(schema)?.len() > DESCRIPTION_LIMIT {
        return Err(description("schema exceeds 256 KiB"));
    }
    let mut remaining = 16_384;
    inspect_schema(schema, schema, 0, &mut remaining)?;
    jsonschema::options()
        .offline()
        .should_validate_formats(true)
        .build(schema)
        .map_err(|error| Error::Schema(error.to_string()))
}

fn inspect_schema(
    root: &Value,
    value: &Value,
    depth: usize,
    remaining: &mut usize,
) -> Result<(), Error> {
    if *remaining == 0 {
        return Err(description("schema expansion exceeds 16384 nodes"));
    }
    *remaining -= 1;
    if depth > MAX_DEPTH {
        return Err(description(
            "schema nesting or reference chain exceeds 32 levels",
        ));
    }
    if let Value::Object(map) = value {
        if map.contains_key("$id") || map.contains_key("id") {
            return Err(description(
                "schema resource ids are unsupported; use root-local references",
            ));
        }
        if map.contains_key("$dynamicRef") || map.contains_key("$recursiveRef") {
            return Err(description(
                "dynamic and recursive references are unsupported",
            ));
        }
        if let Some(reference) = map.get("$ref") {
            inspect_schema(
                root,
                reference_target(root, reference)?,
                depth + 1,
                remaining,
            )?;
        }
        for (key, child) in map {
            match children_kind(key) {
                Children::Map => {
                    if let Value::Object(children) = child {
                        for schema in children.values().filter(|value| !value.is_array()) {
                            inspect_schema(root, schema, depth + 1, remaining)?;
                        }
                    }
                }
                Children::Array => {
                    if let Value::Array(children) = child {
                        for schema in children {
                            inspect_schema(root, schema, depth + 1, remaining)?;
                        }
                    }
                }
                Children::Items => {
                    if let Value::Array(children) = child {
                        for schema in children {
                            inspect_schema(root, schema, depth + 1, remaining)?;
                        }
                    } else {
                        inspect_schema(root, child, depth + 1, remaining)?;
                    }
                }
                Children::Single => inspect_schema(root, child, depth + 1, remaining)?,
                Children::None => {}
            }
        }
    }
    Ok(())
}

// JSON Schema locations containing subschemas. Property maps themselves are not
// schemas: a property literally named "$ref" must remain ordinary authored data.
enum Children {
    Map,
    Array,
    Items,
    Single,
    None,
}
fn children_kind(keyword: &str) -> Children {
    match keyword {
        "$defs" | "definitions" | "properties" | "patternProperties" | "dependentSchemas"
        | "dependencies" => Children::Map,
        "allOf" | "anyOf" | "oneOf" | "prefixItems" => Children::Array,
        "items" => Children::Items,
        "additionalProperties"
        | "additionalItems"
        | "unevaluatedProperties"
        | "unevaluatedItems"
        | "contains"
        | "propertyNames"
        | "not"
        | "if"
        | "then"
        | "else"
        | "contentSchema" => Children::Single,
        _ => Children::None,
    }
}

/// Relocate root-local schema references before embedding beneath another schema.
///
/// `prefix` is the RFC 6901 location where the schema will be embedded. Only
/// schema reference keywords are rewritten; defaults, constants, examples, enum
/// values and property names are preserved exactly. This uses the same bounded
/// schema vocabulary as description validation.
/// # Errors
/// Rejects invalid prefixes, unsupported references or invalid source schemas.
pub fn relocate_schema_refs(schema: &mut Value, prefix: &str) -> Result<(), Error> {
    pointer_parts(prefix)?;
    validate_schema(schema)?;
    transform_schema(schema, &mut |node| {
        if let Some(Value::String(reference)) = node.get_mut("$ref") {
            reference.insert_str(1, prefix);
        }
    });
    Ok(())
}

fn transform_schema(
    value: &mut Value,
    visit: &mut impl FnMut(&mut serde_json::Map<String, Value>),
) {
    if let Value::Object(map) = value {
        visit(map);
        for (key, child) in map {
            match children_kind(key) {
                Children::Map => {
                    if let Value::Object(children) = child {
                        for schema in children.values_mut().filter(|value| !value.is_array()) {
                            transform_schema(schema, visit);
                        }
                    }
                }
                Children::Array => {
                    if let Value::Array(children) = child {
                        for schema in children {
                            transform_schema(schema, visit);
                        }
                    }
                }
                Children::Items => {
                    if let Value::Array(children) = child {
                        for schema in children {
                            transform_schema(schema, visit);
                        }
                    } else {
                        transform_schema(child, visit);
                    }
                }
                Children::Single => transform_schema(child, visit),
                Children::None => {}
            }
        }
    }
}

fn reference_target<'a>(root: &'a Value, reference: &Value) -> Result<&'a Value, Error> {
    let Some(pointer) = reference.as_str().and_then(|value| value.strip_prefix('#')) else {
        return Err(description(
            "only local JSON Pointer schema references are supported",
        ));
    };
    if !pointer.is_empty() {
        pointer_parts(pointer)?;
    }
    root.pointer(pointer)
        .ok_or_else(|| description("schema reference target does not exist"))
}

fn resolve<'a>(root: &'a Value, node: &'a Value, depth: usize) -> Result<&'a Value, Error> {
    if depth > MAX_DEPTH {
        return Err(description("schema reference chain exceeds 32 levels"));
    }
    match node.get("$ref") {
        Some(reference) => resolve(root, reference_target(root, reference)?, depth + 1),
        None => Ok(node),
    }
}

fn field_schema<'a>(schema: &'a Value, path: &str) -> Result<&'a Value, Error> {
    let mut node = schema;
    for part in pointer_parts(path)? {
        node = resolve(schema, node, 0)?;
        node = node
            .get("properties")
            .and_then(|properties| properties.get(&part))
            .ok_or_else(|| description(format!("field path {path} is absent from schema")))?;
    }
    resolve(schema, node, 0)
}

fn pointer_parts(path: &str) -> Result<Vec<String>, Error> {
    let Some(path) = path.strip_prefix('/') else {
        return Err(description(
            "field paths must be non-root RFC 6901 pointers",
        ));
    };
    path.split('/')
        .map(|part| {
            let mut chars = part.chars();
            let mut decoded = String::new();
            while let Some(character) = chars.next() {
                match character {
                    '~' => match chars.next() {
                        Some('0') => decoded.push('~'),
                        Some('1') => decoded.push('/'),
                        _ => return Err(description("invalid RFC 6901 escape")),
                    },
                    _ => decoded.push(character),
                }
            }
            Ok(decoded)
        })
        .collect()
}

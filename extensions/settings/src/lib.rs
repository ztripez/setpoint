//! Presentation descriptions for canonical resource specs, independent of UI technology.
//!
//! Owners supply the schema, labels, task groups and initial fields. Clients edit a
//! complete desired spec through normal resource admission. Descriptions never
//! introduce a second settings store or a universal inheritance algorithm.
//! Disable default features for pure serialization in a WASM guest.

use serde::{Deserialize, Serialize};
use serde_json::Value;

#[cfg(feature = "validation")]
mod validation;
#[cfg(feature = "validation")]
pub use validation::{
    Error, relocate_schema_refs, validate_presentation, validate_spec, validate_template,
};
#[cfg(feature = "validation")]
mod effective;
#[cfg(feature = "validation")]
pub use effective::{EffectiveSettings, EffectiveSettingsResolver, ResolvedSetting, SettingSource};

/// Settings presentation protocol supported by this crate.
pub const FORMAT_VERSION: u32 = 1;

/// Where the owning controller applies this settings resource.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SettingsScope {
    /// Runtime-wide operator configuration.
    Host,
    /// A configured instance of a controller or integration.
    Controller,
    /// Defaults owned by one application domain.
    Domain,
    /// A reusable policy referenced by other resources.
    Profile,
    /// Preferences attached to one domain entity.
    Entity,
}

/// A versioned, data-only presentation of one canonical resource spec.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SettingsDefinition {
    /// Must equal [`FORMAT_VERSION`].
    pub format_version: u32,
    /// Unique installed contribution identity, stable across frontend releases.
    pub id: String,
    /// Owning package or controller, never inferred from labels by the client.
    pub owner: String,
    /// Human-facing name of this settings task.
    pub title: String,
    /// Human-facing explanation of what these preferences affect.
    pub description: String,
    /// Authored scope; it does not imply a merge or inheritance order.
    pub scope: SettingsScope,
    /// Canonical Setpoint resource kind persisted by normal CRUD.
    pub kind: String,
    /// Complete canonical desired-spec JSON Schema, with local references only.
    pub schema: Value,
    /// Ordered tasks containing field references and presentation hints.
    pub groups: Vec<SettingsGroup>,
    /// Owner-authored initial spec fields, including any fixed package identity.
    pub template: Value,
    /// All selectors must match a resource for this description to apply.
    pub selectors: Vec<Selector>,
}

/// One task within a settings view.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SettingsGroup {
    /// Stable identity unique within this description.
    pub id: String,
    /// Human-facing task name.
    pub title: String,
    /// Explanation presented before its fields.
    pub description: String,
    /// Whether clients should initially collapse this task as an advanced option.
    pub advanced: bool,
    /// Ordered pointers into the complete spec, not a second field type model.
    pub fields: Vec<SettingsField>,
}

/// Presentation hints for one existing schema field.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SettingsField {
    /// RFC 6901 pointer into the complete desired spec.
    pub path: String,
    /// Human-facing field label.
    pub title: String,
    /// What changing this field does; the owner must explain technical concepts.
    pub description: String,
    /// Display-only unit. Stored values and scaling remain defined by the schema.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unit: Option<String>,
    /// Kinds eligible for a reference picker; empty means none, absent means unrestricted.
    /// Admission remains authoritative.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reference_kinds: Option<Vec<String>>,
}

/// An exact value constraint selecting which resources use a description.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Selector {
    /// RFC 6901 pointer into the complete desired spec.
    pub path: String,
    /// Exact required JSON value; no executable predicates are supported.
    pub value: Value,
}

impl SettingsDefinition {
    /// Whether all owner-authored selectors match the supplied complete spec.
    pub fn matches(&self, spec: &Value) -> bool {
        self.selectors
            .iter()
            .all(|selector| spec.pointer(&selector.path) == Some(&selector.value))
    }
}

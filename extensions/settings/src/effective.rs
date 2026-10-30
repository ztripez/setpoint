//! Owner-resolved effective values; this module deliberately performs no merging.
use serde::{Deserialize, Serialize};
use serde_json::Value;
use setpoint::{ResourceId, ResourceRef, async_trait};

/// Effective values resolved against one authoritative subject snapshot.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EffectiveSettings {
    /// Subject revision used for this resolution, so clients can reject stale data.
    pub revision: u64,
    /// Values and provenance supplied by the owning controller.
    pub fields: Vec<ResolvedSetting>,
}

/// One effective field with explicit provenance and override status.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResolvedSetting {
    /// RFC 6901 pointer matching a described spec field.
    pub path: String,
    /// Owner-resolved value; clients must not derive a competing value by merging.
    pub value: Value,
    /// Whether clearing a local override restores an externally supplied value.
    pub inherited: bool,
    /// The authority that supplied this value.
    pub source: SettingSource,
}

/// Public provenance for an effective value; secrets must never be included.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SettingSource {
    /// Human-facing explanation, such as "TV defaults" or "This request".
    pub label: String,
    /// Optional canonical resource supplying the value.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reference: Option<ResourceRef>,
    /// Revision of the referenced source snapshot, when available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision: Option<u64>,
    /// Safe public desired fields that help explain the selected policy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settings: Option<Value>,
}

/// Reads authoritative state using the same resolution rules as reconciliation.
#[async_trait]
pub trait EffectiveSettingsResolver: Send + Sync + 'static {
    /// The caller's storage or domain error type.
    type Error: std::error::Error + Send + Sync + 'static;

    /// Resolve effective fields for an existing resource snapshot.
    /// # Errors
    /// Returns missing resources, invalid references, storage failures or domain errors.
    async fn resolve(&self, uid: ResourceId) -> Result<EffectiveSettings, Self::Error>;
}

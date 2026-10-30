//! Durable module instance settings and guest-owned admission outside the kernel.
use crate::{Error, Invocation, Modules};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use setpoint::{Resource, ResourceId, ResourceRef, ResourceSpec, Store, async_trait};
use setpoint_module_protocol::{Description, Operation, Request, ResultData};
use setpoint_server::{Admission, Error as AdmissionError};
use setpoint_settings::{
    EffectiveSettings, EffectiveSettingsResolver, ResolvedSetting, Selector, SettingSource,
    SettingsDefinition, SettingsScope,
};
use setpoint_wasm::Host;
use std::sync::Arc;

/// Complete desired configuration for one independently named module instance.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ModuleSettings {
    /// Installed module alias, selected by the operator.
    pub module: String,
    /// Component identity to which these fields and their meaning belong.
    pub sha256: String,
    /// Guest-owned complete settings, structurally and semantically admitted.
    pub values: Value,
}
impl ResourceSpec for ModuleSettings {
    const KIND: &'static str = "setpoint/ModuleSettings.v1alpha1";
    type Status = ();
}

/// Exact settings source used by a completed invocation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SettingsSnapshot {
    /// Configured instance that supplied these settings.
    pub reference: ResourceRef,
    /// Source revision at execution; dependency changes invalidate this result.
    pub revision: u64,
}

pub(crate) struct SettingsAdmission {
    pub modules: Modules,
    pub host: Host,
}
#[async_trait]
impl Admission<ModuleSettings> for SettingsAdmission {
    async fn prepare(&self, spec: ModuleSettings) -> Result<ModuleSettings, AdmissionError> {
        let entry = self.modules.pinned_module(&spec.module, &spec.sha256)?;
        let description = entry
            .description
            .as_ref()
            .ok_or_else(|| AdmissionError::Invalid("module has no settings contract".into()))?;
        setpoint_settings::validate_spec(&description.schema, &spec.values)
            .map_err(|error| AdmissionError::Invalid(error.to_string()))?;
        let payload = Request::encode(Operation::Validate {
            settings: spec.values.clone(),
        })
        .map_err(|error| AdmissionError::Invalid(error.to_string()))?;
        if payload.len() > setpoint_wasm::PAYLOAD_LIMIT {
            return Err(AdmissionError::Invalid(
                "module settings exceed the 64 KiB protocol payload limit".into(),
            ));
        }
        setpoint_module::validate(&entry.path, &spec.sha256, &self.host, spec.values.clone())
            .await
            .map_err(|error| match error {
                setpoint_module::Error::Wasm(setpoint_wasm::Error::Guest(message)) => {
                    AdmissionError::Invalid(message)
                }
                error => AdmissionError::Module(Box::new(error)),
            })?;
        Ok(spec)
    }
}

pub(crate) struct InvocationAdmission {
    pub modules: Modules,
    pub settings: Arc<dyn Store<ModuleSettings>>,
}
#[async_trait]
impl Admission<Invocation> for InvocationAdmission {
    async fn prepare(&self, spec: Invocation) -> Result<Invocation, AdmissionError> {
        self.modules.admit(&spec)?;
        if let Some(settings) = self.modules.snapshot(&spec, self.settings.as_ref()).await? {
            let payload = Request::encode(Operation::Execute {
                settings: settings.spec.values,
                input: spec.input.clone(),
            })
            .map_err(|error| AdmissionError::Invalid(error.to_string()))?;
            if payload.len() > setpoint_wasm::PAYLOAD_LIMIT {
                return Err(AdmissionError::Invalid(
                    "configured invocation exceeds the 64 KiB protocol payload limit".into(),
                ));
            }
        }
        Ok(spec)
    }
}

impl Modules {
    pub(crate) fn pinned_module(
        &self,
        alias: &str,
        digest: &str,
    ) -> Result<&crate::invocation::Loaded, AdmissionError> {
        let entry = self
            .0
            .get(alias)
            .ok_or_else(|| AdmissionError::Invalid("unknown module alias".into()))?;
        if entry.info.manifest.component.sha256 != digest {
            return Err(AdmissionError::Invalid(
                "module digest does not match the configured bundle".into(),
            ));
        }
        Ok(entry)
    }

    pub(crate) async fn snapshot(
        &self,
        invocation: &Invocation,
        store: &dyn Store<ModuleSettings>,
    ) -> Result<Option<Resource<ModuleSettings>>, AdmissionError> {
        let entry = self.pinned_module(&invocation.module, &invocation.sha256)?;
        match (&entry.description, &invocation.settings) {
            (None, None) => Ok(None),
            (None, Some(_)) => Err(AdmissionError::Invalid(
                "pure byte module does not accept settings".into(),
            )),
            (Some(_), None) => Err(AdmissionError::Invalid(
                "this module requires a saved settings instance".into(),
            )),
            (Some(_), Some(reference)) => {
                if reference.kind != ModuleSettings::KIND {
                    return Err(AdmissionError::Invalid(
                        "settings reference has the wrong resource kind".into(),
                    ));
                }
                let resource = store.get(reference.uid).await?.ok_or_else(|| {
                    AdmissionError::Invalid("saved module settings no longer exist".into())
                })?;
                if resource.metadata.deletion_timestamp.is_some()
                    || resource.spec.module != invocation.module
                    || resource.spec.sha256 != invocation.sha256
                {
                    return Err(AdmissionError::Invalid(
                        "saved settings do not belong to this exact module digest".into(),
                    ));
                }
                Ok(Some(resource))
            }
        }
    }

    pub(crate) fn definitions(&self) -> Result<Vec<SettingsDefinition>, AdmissionError> {
        self.0
            .values()
            .filter_map(|entry| {
                entry
                    .description
                    .as_ref()
                    .map(|description| (entry, description))
            })
            .map(|(entry, description)| {
                definition(&entry.info.alias, &entry.info.manifest, description)
            })
            .collect()
    }

    pub(crate) async fn execute(
        &self,
        spec: &Invocation,
        settings: Option<&Resource<ModuleSettings>>,
        host: &Host,
    ) -> Result<Vec<u8>, Error> {
        let path = self.path(spec)?;
        if let Some(settings) = settings {
            let result = setpoint_module::call(
                path,
                &spec.sha256,
                host,
                Operation::Execute {
                    settings: settings.spec.values.clone(),
                    input: spec.input.clone(),
                },
            )
            .await?;
            let ResultData::Executed { output } = result else {
                return Err(Error::Config(
                    "module returned the wrong execution response".into(),
                ));
            };
            if output.len() > setpoint_wasm::PAYLOAD_LIMIT {
                return Err(setpoint_wasm::Error::Limit("output").into());
            }
            Ok(output)
        } else {
            Ok(host.run(path, &spec.sha256, spec.input.clone()).await?)
        }
    }
}

pub(crate) fn stamp(resource: &Resource<ModuleSettings>) -> SettingsSnapshot {
    SettingsSnapshot {
        reference: resource.reference(),
        revision: resource.metadata.revision,
    }
}

fn definition(
    alias: &str,
    manifest: &setpoint_module::Manifest,
    description: &Description,
) -> Result<SettingsDefinition, AdmissionError> {
    let mut schema = schemars::schema_for!(ModuleSettings).to_value();
    let mut values_schema = description.schema.clone();
    setpoint_settings::relocate_schema_refs(&mut values_schema, "/properties/values")
        .map_err(|error| AdmissionError::Invalid(error.to_string()))?;
    schema["properties"]["values"] = values_schema;
    let mut groups = description.groups.clone();
    for field in groups.iter_mut().flat_map(|group| &mut group.fields) {
        field.path.insert_str(0, "/values");
    }
    let definition = SettingsDefinition {
        format_version: 1,
        id: format!("wasm:{alias}:{}", manifest.component.sha256),
        owner: format!("{} {}", manifest.name, manifest.version),
        title: description.title.clone(),
        description: description.description.clone(),
        scope: SettingsScope::Controller,
        kind: ModuleSettings::KIND.into(),
        schema,
        groups,
        template: json!({"module":alias,"sha256":manifest.component.sha256,"values":description.template}),
        selectors: vec![
            Selector {
                path: "/module".into(),
                value: json!(alias),
            },
            Selector {
                path: "/sha256".into(),
                value: json!(manifest.component.sha256),
            },
        ],
    };
    definition
        .validate()
        .map_err(|error| AdmissionError::Invalid(error.to_string()))?;
    Ok(definition)
}

pub(crate) struct SettingsResolver {
    pub store: Arc<dyn Store<ModuleSettings>>,
    pub definition: SettingsDefinition,
    pub modules: Modules,
}
#[async_trait]
impl EffectiveSettingsResolver for SettingsResolver {
    type Error = AdmissionError;
    async fn resolve(&self, uid: ResourceId) -> Result<EffectiveSettings, AdmissionError> {
        let resource = self
            .store
            .get(uid)
            .await?
            .ok_or(setpoint::StoreError::NotFound(uid))?;
        self.modules
            .pinned_module(&resource.spec.module, &resource.spec.sha256)?;
        let spec = serde_json::to_value(&resource.spec)?;
        if !self.definition.matches(&spec) {
            return Err(AdmissionError::Invalid(
                "settings resource does not match this installed module".into(),
            ));
        }
        let source = SettingSource {
            label: "This module instance".into(),
            reference: Some(resource.reference()),
            revision: Some(resource.metadata.revision),
            settings: None,
        };
        Ok(EffectiveSettings {
            revision: resource.metadata.revision,
            fields: self
                .definition
                .groups
                .iter()
                .flat_map(|group| &group.fields)
                .map(|field| ResolvedSetting {
                    path: field.path.clone(),
                    value: spec.pointer(&field.path).cloned().unwrap_or(Value::Null),
                    inherited: false,
                    source: source.clone(),
                })
                .collect(),
        })
    }
}

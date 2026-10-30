//! Durable, pure calls to an explicitly configured module catalog.
use crate::settings::stamp;
use crate::{Error, ModuleSettings, SettingsSnapshot};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use setpoint::{
    Action, Event, EventLevel, Mutation, Reconciler, Resource, ResourceSpec, Store, async_trait,
};
use setpoint_module::{COMPONENT_FILE, Manifest};
use setpoint_server::Error as AdmissionError;
use setpoint_wasm::{Host, PAYLOAD_LIMIT};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::Arc,
};

/// Desired pure invocation; module identity and input are immutable until a spec edit.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Invocation {
    /// Host-configured module alias from `/api/v1/modules`.
    pub module: String,
    /// Required component SHA-256, copied from that catalog entry.
    pub sha256: String,
    /// Raw bytes for the module's consumer-defined contract, at most 64 KiB.
    pub input: Vec<u8>,
    /// Saved module instance; required only by packages declaring settings.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settings: Option<setpoint::ResourceRef>,
}
impl ResourceSpec for Invocation {
    const KIND: &'static str = "setpoint/Invocation.v1alpha1";
    type Status = InvocationStatus;
}
/// Latest observation; compare the envelope's observed generation before using it.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "phase", rename_all = "snake_case")]
pub enum InvocationStatus {
    /// No completed attempt yet.
    #[default]
    Pending,
    /// Output from the requested exact component bytes.
    Ready {
        /// Raw result bytes, at most 64 KiB.
        output: Vec<u8>,
        /// Component used for this observation.
        sha256: String,
        /// Exact settings snapshot used; absent for existing pure byte invocations.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        settings: Option<SettingsSnapshot>,
    },
    /// Visible failure, retried through the normal durable scheduler.
    Blocked {
        /// Host or guest diagnostic.
        message: String,
    },
}
/// Public module discovery, preserving the canonical bundle manifest.
#[derive(Clone, Debug, Serialize)]
pub struct ModuleInfo {
    /// Alias selected by the operator, not a filesystem path supplied by HTTP clients.
    pub alias: String,
    /// Validated bundle descriptor.
    pub manifest: Manifest,
}
pub(crate) struct Loaded {
    pub info: ModuleInfo,
    pub path: PathBuf,
    pub description: Option<setpoint_module_protocol::Description>,
}
/// Immutable startup catalog; only explicitly configured bundles may execute.
#[derive(Clone, Default)]
pub struct Modules(pub(crate) Arc<BTreeMap<String, Loaded>>);
impl Modules {
    /// Verify and load operator-selected module aliases from local bundles.
    /// # Errors
    /// Rejects duplicate/empty aliases, invalid bundles, unavailable paths, and host errors.
    pub async fn load(
        entries: impl IntoIterator<Item = (String, PathBuf)>,
        host: &Host,
    ) -> Result<Self, Error> {
        let mut modules = BTreeMap::new();
        for (alias, directory) in entries {
            if alias.trim().is_empty() || modules.contains_key(&alias) {
                return Err(Error::Config("duplicate or empty module alias".into()));
            }
            let directory = tokio::fs::canonicalize(directory).await?;
            let (manifest, description) =
                setpoint_module::verify_with_settings(&directory, host).await?;
            let path = directory.join(COMPONENT_FILE);
            modules.insert(
                alias.clone(),
                Loaded {
                    info: ModuleInfo { alias, manifest },
                    path,
                    description,
                },
            );
        }
        Ok(Self(Arc::new(modules)))
    }
    /// Validated catalog entries in alias order; local paths remain private.
    pub fn infos(&self) -> Vec<ModuleInfo> {
        self.0.values().map(|entry| entry.info.clone()).collect()
    }
    pub(crate) fn admit(&self, spec: &Invocation) -> Result<(), AdmissionError> {
        self.pinned_module(&spec.module, &spec.sha256)?;
        if spec.input.len() > PAYLOAD_LIMIT {
            return Err(AdmissionError::Invalid(
                "module input exceeds 64 KiB".into(),
            ));
        }
        Ok(())
    }
    pub(crate) fn path(&self, spec: &Invocation) -> Result<&Path, AdmissionError> {
        self.admit(spec)?;
        self.0
            .get(&spec.module)
            .map(|entry| entry.path.as_path())
            .ok_or_else(|| AdmissionError::Invalid("unknown module alias".into()))
    }
}
pub(crate) struct InvocationController {
    pub host: Host,
    pub modules: Modules,
    pub settings: Arc<dyn Store<ModuleSettings>>,
}
#[async_trait]
impl Reconciler<Invocation> for InvocationController {
    type Error = Error;
    async fn reconcile(
        &self,
        mut resource: Resource<Invocation>,
        store: Arc<dyn Store<Invocation>>,
    ) -> Result<Action, Error> {
        if resource.metadata.deletion_timestamp.is_some() {
            return Ok(Action::AwaitChange);
        }
        // Existing byte-transform observations are historical results until the
        // desired spec changes. Configured invocations additionally depend on a
        // live settings instance and must check its identity/revision below.
        if resource.spec.settings.is_none()
            && resource.status.observed_generation == resource.metadata.generation
            && matches!(
                resource.status.data,
                InvocationStatus::Ready { settings: None, .. }
            )
        {
            return Ok(Action::AwaitChange);
        }
        // Check configured identity and dependency revision before accepting any
        // previously Ready result, including the initial rescan after a restart.
        let snapshot = self
            .modules
            .snapshot(&resource.spec, self.settings.as_ref())
            .await;
        let settings_stamp = snapshot
            .as_ref()
            .ok()
            .and_then(|value| value.as_ref().map(stamp));
        if snapshot.is_ok()
            && resource.status.observed_generation == resource.metadata.generation
            && matches!(&resource.status.data, InvocationStatus::Ready { sha256, settings, .. }
                if sha256 == &resource.spec.sha256 && settings == &settings_stamp)
        {
            return Ok(Action::AwaitChange);
        }
        let result = match snapshot {
            Ok(settings) => {
                let result = self
                    .modules
                    .execute(&resource.spec, settings.as_ref(), &self.host)
                    .await;
                // A dependency can change while the bounded guest is running. Do
                // not commit a fresh-looking result for a superseded snapshot.
                match self
                    .modules
                    .snapshot(&resource.spec, self.settings.as_ref())
                    .await
                {
                    Ok(current) if current.as_ref().map(stamp) == settings_stamp => result,
                    Ok(_) => return Ok(Action::RequeueNow),
                    // A missing/invalid dependency or failed store read is a
                    // current failure. Record it and use durable backoff rather
                    // than hiding the error in an immediate requeue loop.
                    Err(error) => Err(error.into()),
                }
            }
            Err(error) => Err(error.into()),
        };
        let (data, reason, message, level) = match &result {
            Ok(output) => (
                InvocationStatus::Ready {
                    output: output.clone(),
                    sha256: resource.spec.sha256.clone(),
                    settings: settings_stamp,
                },
                "Succeeded",
                "Module invocation completed".into(),
                EventLevel::Normal,
            ),
            Err(error) => (
                InvocationStatus::Blocked {
                    message: error.to_string(),
                },
                "Failed",
                error.to_string(),
                EventLevel::Warning,
            ),
        };
        let observed_generation = if result.is_ok() {
            resource.metadata.generation
        } else {
            resource.status.observed_generation
        };
        if resource.status.data != data
            || resource.status.observed_generation != observed_generation
        {
            resource.status.data = data;
            resource.status.observed_generation = observed_generation;
            let mut event = Event::new(resource.reference(), "module-invocations", reason, message);
            event.level = level;
            store
                .mutate(
                    resource.metadata.uid,
                    resource.metadata.revision,
                    Mutation::StatusWithEvent {
                        status: resource.status,
                        event,
                    },
                )
                .await?;
        }
        result?;
        Ok(Action::AwaitChange)
    }
}

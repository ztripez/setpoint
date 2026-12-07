// @locus component: setpoint.daemon
// @locus depends: setpoint.module

//! Durable, pure calls to an explicitly configured module catalog.
use crate::Error;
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
struct Loaded {
    info: ModuleInfo,
    path: PathBuf,
}
/// Immutable startup catalog; only explicitly configured bundles may execute.
#[derive(Clone, Default)]
pub struct Modules(Arc<BTreeMap<String, Loaded>>);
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
            let manifest = setpoint_module::verify(&directory, host).await?;
            let path = directory.join(COMPONENT_FILE);
            modules.insert(
                alias.clone(),
                Loaded {
                    info: ModuleInfo { alias, manifest },
                    path,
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
        let entry = self
            .0
            .get(&spec.module)
            .ok_or_else(|| AdmissionError::Invalid("unknown module alias".into()))?;
        if entry.info.manifest.component.sha256 != spec.sha256 {
            return Err(AdmissionError::Invalid(
                "module digest does not match the configured bundle".into(),
            ));
        }
        if spec.input.len() > PAYLOAD_LIMIT {
            return Err(AdmissionError::Invalid(
                "module input exceeds 64 KiB".into(),
            ));
        }
        Ok(())
    }
    fn path(&self, spec: &Invocation) -> Result<&Path, AdmissionError> {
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
}
#[async_trait]
impl Reconciler<Invocation> for InvocationController {
    type Error = Error;
    async fn reconcile(
        &self,
        mut resource: Resource<Invocation>,
        store: Arc<dyn Store<Invocation>>,
    ) -> Result<Action, Error> {
        if resource.metadata.deletion_timestamp.is_some()
            || (resource.status.observed_generation == resource.metadata.generation
                && matches!(resource.status.data, InvocationStatus::Ready { .. }))
        {
            return Ok(Action::AwaitChange);
        }
        let result = match self.modules.path(&resource.spec) {
            Ok(path) => self
                .host
                .run(path, &resource.spec.sha256, resource.spec.input.clone())
                .await
                .map_err(Error::from),
            Err(error) => Err(error.into()),
        };
        let (data, reason, message, level) = match &result {
            Ok(output) => (
                InvocationStatus::Ready {
                    output: output.clone(),
                    sha256: resource.spec.sha256.clone(),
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

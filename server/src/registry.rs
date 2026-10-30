//! Typed store registration with a generic JSON boundary for application clients.

use schemars::JsonSchema;
use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value;
use setpoint::{Mutation, ResourceId, ResourceSpec, Store, async_trait};
use setpoint_settings::{EffectiveSettings, EffectiveSettingsResolver, SettingsDefinition};
use std::{any::Any, collections::BTreeMap, sync::Arc};

/// Registration, admission, storage, and host execution failures.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// Invalid selection, resource kind, or module-owned input.
    #[error("invalid input: {0}")]
    Invalid(String),
    /// An implementation module failed admission or initialization.
    #[error("module failed: {0}")]
    Module(#[source] Box<dyn std::error::Error + Send + Sync>),
    /// Submitted JSON cannot be decoded into the registered type.
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    /// Resource storage or optimistic concurrency failed.
    #[error(transparent)]
    Store(#[from] setpoint::StoreError),
    /// Runtime infrastructure failed.
    #[error(transparent)]
    Runtime(#[from] setpoint::RuntimeError),
    /// Filesystem access failed.
    #[error(transparent)]
    Io(#[from] std::io::Error),
}

/// Decode input, rejecting ignored fields including inside references.
/// # Errors
/// Returns malformed/type-invalid JSON or paths of unrecognized fields.
pub fn decode<T: DeserializeOwned>(input: Value) -> Result<T, Error> {
    let mut ignored = Vec::new();
    let decoded = serde_ignored::deserialize(input, |path| ignored.push(path.to_string()))?;
    if !ignored.is_empty() {
        return Err(Error::Invalid(format!(
            "unrecognized fields: {}",
            ignored.join(", ")
        )));
    }
    Ok(decoded)
}

/// Module-owned validation and normalization before persisting a spec.
#[async_trait]
pub trait Admission<S: ResourceSpec>: Send + Sync + 'static {
    /// Validate/normalize desired state without writing resources or acquiring outputs.
    /// # Errors
    /// Returns a visible rejection; no resource mutation is then performed.
    async fn prepare(&self, spec: S) -> Result<S, Error>;
}

#[async_trait]
impl<S, F> Admission<S> for F
where
    S: ResourceSpec,
    F: Fn(S) -> Result<S, Error> + Send + Sync + 'static,
{
    async fn prepare(&self, spec: S) -> Result<S, Error> {
        self(spec)
    }
}

/// Discovery information supplied by the resource's owning module.
#[derive(Clone, Debug, Serialize)]
pub struct Kind {
    /// Stable Setpoint kind, also used as the CLI selector.
    pub kind: &'static str,
    /// Module-supplied explanation of desired state.
    pub description: &'static str,
}

/// Generic client access backed by exactly one registered typed store.
///
/// Clients can change specs and request deletion. Status/finalizer writes remain
/// controller operations and are never accepted as input here.
#[async_trait]
pub trait ResourceAccess: Send + Sync {
    /// Describe the resource kind.
    fn kind(&self) -> Kind;
    /// Produce JSON Schema from the canonical Rust spec type.
    fn schema(&self) -> Value;
    /// Typed-store recovery used by [`Registry::store`].
    fn as_any(&self) -> &dyn Any;
    /// List authoritative envelopes, including deleting resources.
    /// # Errors
    /// Returns store or serialization errors.
    async fn list(&self) -> Result<Value, Error>;
    /// Read durable events in insertion order, including subjects already deleted.
    /// # Errors
    /// Returns authoritative event-store failures.
    async fn events(&self, uid: Option<ResourceId>) -> Result<Vec<setpoint::Event>, Error>;
    /// Subscribe to invalidations before reading snapshots; lag requires a resync.
    /// # Errors
    /// Returns store failures while opening the watch.
    async fn watch(&self) -> Result<setpoint::Watch, Error>;
    /// Read one authoritative resource envelope.
    /// # Errors
    /// Returns missing-resource, store, or serialization errors.
    async fn get(&self, uid: ResourceId) -> Result<Value, Error>;
    /// Admit a spec and create one resource with store-assigned identity.
    /// # Errors
    /// Returns decoding, admission, store, or serialization errors.
    async fn create(&self, spec: Value, name: Option<String>) -> Result<Value, Error>;
    /// Admit a complete replacement spec and mutate at the supplied revision.
    /// # Errors
    /// Returns decoding, admission, conflict, lifecycle, or store errors.
    async fn update(&self, uid: ResourceId, revision: u64, spec: Value) -> Result<Value, Error>;
    /// Request deletion, retaining finalizer obligations.
    /// # Errors
    /// Returns conflict, missing-resource, or store errors.
    async fn delete(&self, uid: ResourceId, revision: u64) -> Result<Value, Error>;
}

struct Entry<S: ResourceSpec, T> {
    store: Arc<T>,
    admission: Arc<dyn Admission<S>>,
    description: &'static str,
}

#[async_trait]
impl<S: ResourceSpec + JsonSchema, T: Store<S>> ResourceAccess for Entry<S, T> {
    fn kind(&self) -> Kind {
        Kind {
            kind: S::KIND,
            description: self.description,
        }
    }
    fn schema(&self) -> Value {
        schemars::schema_for!(S).to_value()
    }
    fn as_any(&self) -> &dyn Any {
        &self.store
    }
    async fn list(&self) -> Result<Value, Error> {
        Ok(serde_json::to_value(self.store.list().await?)?)
    }
    async fn events(&self, uid: Option<ResourceId>) -> Result<Vec<setpoint::Event>, Error> {
        Ok(self.store.events(uid).await?)
    }
    async fn watch(&self) -> Result<setpoint::Watch, Error> {
        Ok(self.store.watch().await?)
    }
    async fn get(&self, uid: ResourceId) -> Result<Value, Error> {
        let resource = self
            .store
            .get(uid)
            .await?
            .ok_or(setpoint::StoreError::NotFound(uid))?;
        Ok(serde_json::to_value(resource)?)
    }
    async fn create(&self, spec: Value, name: Option<String>) -> Result<Value, Error> {
        let spec = self.admission.prepare(decode(spec)?).await?;
        Ok(serde_json::to_value(self.store.create(spec, name).await?)?)
    }
    async fn update(&self, uid: ResourceId, revision: u64, spec: Value) -> Result<Value, Error> {
        let spec = self.admission.prepare(decode(spec)?).await?;
        Ok(serde_json::to_value(
            self.store
                .mutate(uid, revision, Mutation::Spec(spec))
                .await?,
        )?)
    }
    async fn delete(&self, uid: ResourceId, revision: u64) -> Result<Value, Error> {
        Ok(serde_json::to_value(
            self.store.mutate(uid, revision, Mutation::Delete).await?,
        )?)
    }
}

/// One authoritative registration per kind, shared by HTTP and application clients.
#[derive(Clone, Default)]
pub struct Registry {
    entries: BTreeMap<&'static str, Arc<dyn ResourceAccess>>,
    settings: BTreeMap<String, SettingsEntry>,
}
#[derive(Clone)]
struct SettingsEntry {
    definition: SettingsDefinition,
    resolver: Arc<dyn EffectiveSettingsResolver<Error = Error>>,
}

impl Registry {
    /// Register a validated settings contribution and its owner-specific resolution.
    ///
    /// Registration never creates storage or changes admission. The resource kind
    /// must already be registered, and each contribution id must be unique.
    /// # Errors
    /// Rejects invalid descriptions, unregistered kinds and duplicate ids.
    pub fn register_settings(
        &mut self,
        definition: SettingsDefinition,
        resolver: impl EffectiveSettingsResolver<Error = Error>,
    ) -> Result<(), Error> {
        definition
            .validate()
            .map_err(|error| Error::Invalid(error.to_string()))?;
        if !self.contains(&definition.kind) {
            return Err(Error::Invalid(format!(
                "settings kind is not registered: {}",
                definition.kind
            )));
        }
        if self.settings.contains_key(&definition.id) {
            return Err(Error::Invalid(format!(
                "duplicate settings definition: {}",
                definition.id
            )));
        }
        self.settings.insert(
            definition.id.clone(),
            SettingsEntry {
                definition,
                resolver: Arc::new(resolver),
            },
        );
        Ok(())
    }

    /// Installed settings contributions in stable identifier order.
    pub fn settings(&self) -> Vec<SettingsDefinition> {
        self.settings
            .values()
            .map(|entry| entry.definition.clone())
            .collect()
    }

    /// Resolve an installed contribution using the owning controller's rules.
    ///
    /// The selected resource must match its owner's selectors. The resolver is
    /// responsible for reporting the exact subject snapshot revision it used.
    /// # Errors
    /// Returns missing definitions, resource errors, selector mismatch or resolver errors.
    pub async fn effective_settings(
        &self,
        id: &str,
        uid: ResourceId,
    ) -> Result<EffectiveSettings, Error> {
        let entry = self
            .settings
            .get(id)
            .ok_or_else(|| Error::Invalid(format!("unknown settings definition: {id}")))?;
        let resource = self.resource(&entry.definition.kind)?.get(uid).await?;
        if !entry.definition.matches(&resource["spec"]) {
            return Err(Error::Invalid(
                "resource does not match settings definition".into(),
            ));
        }
        let effective = entry.resolver.resolve(uid).await?;
        // Selectors can change between the generic read and an owner's read.
        // Returning a mixed snapshot would misattribute values to a package.
        if resource["metadata"]["revision"].as_u64() != Some(effective.revision) {
            return Err(Error::Store(setpoint::StoreError::Conflict {
                uid,
                expected: resource["metadata"]["revision"]
                    .as_u64()
                    .ok_or_else(|| Error::Invalid("resource revision missing".into()))?,
                actual: effective.revision,
            }));
        }
        Ok(effective)
    }
    /// Register an existing typed store with its description and admission policy.
    ///
    /// The caller owns storage creation and controller wiring. Registration never
    /// opens a second store or copies resources. Admission also applies to generic
    /// non-HTTP clients using [`Self::resource`].
    /// # Errors
    /// Rejects duplicate or empty kinds while retaining an existing registration.
    pub fn register<S: ResourceSpec + JsonSchema>(
        &mut self,
        store: Arc<impl Store<S>>,
        description: &'static str,
        admission: impl Admission<S>,
    ) -> Result<(), Error> {
        if S::KIND.trim().is_empty() || self.contains(S::KIND) {
            return Err(Error::Invalid(format!(
                "empty or duplicate resource kind: {}",
                S::KIND
            )));
        }
        self.entries.insert(
            S::KIND,
            Arc::new(Entry {
                store,
                admission: Arc::new(admission),
                description,
            }),
        );
        Ok(())
    }
    /// Whether this registry contains a resource kind.
    #[must_use]
    pub fn contains(&self, kind: &str) -> bool {
        self.entries.contains_key(kind)
    }
    /// Discover module-supplied descriptions in deterministic kind order.
    #[must_use]
    pub fn kinds(&self) -> Vec<Kind> {
        self.entries.values().map(|entry| entry.kind()).collect()
    }
    /// Resolve authoritative operations by exact kind.
    /// # Errors
    /// Rejects unregistered kinds; never opens a fallback store.
    pub fn resource(&self, kind: &str) -> Result<&dyn ResourceAccess, Error> {
        self.entries
            .get(kind)
            .map(AsRef::as_ref)
            .ok_or_else(|| Error::Invalid(format!("unregistered resource kind: {kind}")))
    }
    /// Recover the same concrete store registered for controller wiring.
    /// # Errors
    /// Returns missing-kind or store-type mismatches.
    pub fn store<S: ResourceSpec, T: Store<S>>(&self) -> Result<Arc<T>, Error> {
        self.resource(S::KIND)?
            .as_any()
            .downcast_ref::<Arc<T>>()
            .cloned()
            .ok_or_else(|| {
                Error::Invalid(format!(
                    "registered store type differs for kind {}",
                    S::KIND
                ))
            })
    }
}

#[async_trait]
impl setpoint_inputs::ResourceReader for Registry {
    type Context = ();
    fn context(&self) -> &Self::Context {
        &()
    }
    type Error = Error;
    fn invalid(message: String) -> Error {
        Error::Invalid(message)
    }
    fn contains(&self, kind: &str) -> bool {
        self.contains(kind)
    }
    async fn get_raw(&self, reference: &setpoint::ResourceRef) -> Result<Option<Value>, Error> {
        match self.resource(&reference.kind)?.get(reference.uid).await {
            Ok(value) => Ok(Some(value)),
            Err(Error::Store(setpoint::StoreError::NotFound(_))) => Ok(None),
            Err(error) => Err(error),
        }
    }
    async fn list_raw(&self, kind: &str) -> Result<Value, Error> {
        self.resource(kind)?.list().await
    }
}

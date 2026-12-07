// @locus component: setpoint.inputs

//! Versioned, read-only access to authoritative registered resources.

use crate::{InputVersion, ResourceReader};
use setpoint::{Metadata, Resource, ResourceRef, ResourceSpec};

/// Records authoritative dependencies without exposing mutation access to readers.
pub struct Inputs<'a, R: ResourceReader> {
    resolver: &'a R,
    observations: Vec<Observation>,
    changed: bool,
    collections: Vec<(&'static str, Vec<setpoint::ResourceId>)>,
}
struct Observation {
    version: InputVersion,
    retained: bool,
}
impl<'a, R: ResourceReader> Inputs<'a, R> {
    /// Start an evaluation against the application's authoritative registered stores.
    #[must_use]
    pub fn new(resolver: &'a R) -> Self {
        Self {
            resolver,
            observations: Vec::new(),
            changed: false,
            collections: Vec::new(),
        }
    }
    /// Borrow read-only host configuration without exposing the resource resolver.
    #[must_use]
    pub fn context(&self) -> &'a R::Context {
        self.resolver.context()
    }
    fn record(&mut self, reference: &ResourceRef, revision: Option<u64>, retained: bool) {
        if let Some(old) = self
            .observations
            .iter_mut()
            .find(|item| item.version.resource == *reference)
        {
            self.changed |= old.version.revision != revision;
            old.retained |= retained;
        } else {
            self.observations.push(Observation {
                version: InputVersion {
                    resource: reference.clone(),
                    revision,
                },
                retained,
            });
        }
    }
    /// Read the canonical typed snapshot and record its revision, including absence.
    /// # Errors
    /// Returns invalid reference kinds, storage failures, or registration/type mismatches.
    pub async fn read<S: ResourceSpec>(
        &mut self,
        reference: &ResourceRef,
    ) -> Result<Option<Resource<S>>, R::Error> {
        self.snapshot(reference, true).await
    }
    /// Observe a live gate input without freezing its revision into a durable decision.
    ///
    /// The revision, including absence, participates in `current()` coherence checks.
    /// Callers must reevaluate the gate before side effects; an explicit `read` retains it.
    /// # Errors
    /// Returns invalid reference kinds, storage failures, or registration/type mismatches.
    pub async fn observe<S: ResourceSpec>(
        &mut self,
        reference: &ResourceRef,
    ) -> Result<Option<Resource<S>>, R::Error> {
        self.snapshot(reference, false).await
    }
    async fn snapshot<S: ResourceSpec>(
        &mut self,
        reference: &ResourceRef,
        retained: bool,
    ) -> Result<Option<Resource<S>>, R::Error> {
        if reference.kind != S::KIND {
            return Err(R::invalid(format!(
                "expected {}, received {}",
                S::KIND,
                reference.kind
            )));
        }
        let value = if self.resolver.contains(S::KIND) {
            self.resolver.read::<S>(reference).await?
        } else {
            None
        };
        self.record(
            reference,
            value.as_ref().map(|item| item.metadata.revision),
            retained,
        );
        Ok(value)
    }
    /// Read a typed collection, recording member revisions and membership, including an empty collection.
    /// # Errors
    /// Returns registration mismatches or storage failures.
    pub async fn list<S: ResourceSpec>(&mut self) -> Result<Vec<Resource<S>>, R::Error> {
        self.collection::<S>(true).await
    }
    /// Observe a live collection gate without freezing its members into a durable decision.
    ///
    /// Membership and every member revision still participate in `current()` coherence checks.
    /// Callers must reevaluate this gate before side effects; explicitly `read` any selected
    /// member whose revision must also remain part of the durable decision.
    /// # Errors
    /// Returns registration mismatches or storage failures.
    pub async fn observe_collection<S: ResourceSpec>(
        &mut self,
    ) -> Result<Vec<Resource<S>>, R::Error> {
        self.collection::<S>(false).await
    }
    /// Observe a registered collection without interpreting its adapter-owned spec.
    ///
    /// Membership and revisions participate in `current()`, including empty collections.
    /// This is a live gate; observations are not retained as frozen decision inputs.
    /// # Errors
    /// Returns unregistered-kind, storage, or malformed resource metadata errors.
    pub async fn observe_resources(
        &mut self,
        kind: &'static str,
    ) -> Result<Vec<serde_json::Value>, R::Error> {
        let serde_json::Value::Array(values) = self.resolver.list_raw(kind).await? else {
            return Err(R::invalid("resource collection is not an array".into()));
        };
        let mut ids = Vec::with_capacity(values.len());
        for value in &values {
            let metadata: Metadata = serde_json::from_value(value["metadata"].clone())?;
            ids.push(metadata.uid);
            self.record(
                &ResourceRef {
                    kind: kind.into(),
                    uid: metadata.uid,
                },
                Some(metadata.revision),
                false,
            );
        }
        self.membership(kind, ids);
        Ok(values)
    }
    fn membership(&mut self, kind: &'static str, mut ids: Vec<setpoint::ResourceId>) {
        ids.sort_unstable();
        if let Some((_, old)) = self
            .collections
            .iter()
            .find(|(observed, _)| *observed == kind)
        {
            self.changed |= old != &ids;
        } else {
            self.collections.push((kind, ids));
        }
    }
    async fn collection<S: ResourceSpec>(
        &mut self,
        retained: bool,
    ) -> Result<Vec<Resource<S>>, R::Error> {
        let values = if self.resolver.contains(S::KIND) {
            self.resolver.list::<S>().await?
        } else {
            Vec::new()
        };
        self.membership(S::KIND, values.iter().map(|r| r.metadata.uid).collect());
        for value in &values {
            self.record(&value.reference(), Some(value.metadata.revision), retained);
        }
        Ok(values)
    }
    /// Require an existing, non-deleting typed input.
    /// # Errors
    /// Returns a visible invalid-input error for missing/deleting resources, or read failures.
    pub async fn require<S: ResourceSpec>(
        &mut self,
        reference: &ResourceRef,
    ) -> Result<Resource<S>, R::Error> {
        self.read(reference)
            .await?
            .filter(|item| item.metadata.deletion_timestamp.is_none())
            .ok_or_else(|| {
                R::invalid(format!(
                    "input is missing, disabled, or deleting: {} {}",
                    reference.kind, reference.uid
                ))
            })
    }
    async fn metadata(&self, reference: &ResourceRef) -> Result<Option<Metadata>, R::Error> {
        if !self.resolver.contains(&reference.kind) {
            return Ok(None);
        }
        self.resolver
            .get_raw(reference)
            .await?
            .map(|value| serde_json::from_value(value["metadata"].clone()).map_err(Into::into))
            .transpose()
    }
    /// Read canonical metadata without interpreting an adapter's spec, recording its revision.
    /// # Errors
    /// Returns storage or malformed metadata failures; missing or disabled kinds yield no metadata.
    pub async fn read_metadata(
        &mut self,
        reference: &ResourceRef,
    ) -> Result<Option<Metadata>, R::Error> {
        let metadata = self.metadata(reference).await?;
        self.record(reference, metadata.as_ref().map(|item| item.revision), true);
        Ok(metadata)
    }
    /// Check source existence without interpreting its implementation-owned spec.
    /// # Errors
    /// Returns storage or malformed metadata failures.
    pub async fn exists(&mut self, reference: &ResourceRef) -> Result<bool, R::Error> {
        let metadata = self.read_metadata(reference).await?;
        Ok(metadata.is_some_and(|item| item.deletion_timestamp.is_none()))
    }
    /// Verify that recorded inputs still have the observed revisions.
    ///
    /// This is a read check, not a cross-resource transaction. A future consumer
    /// must also validate the opinion's versions before authorizing side effects.
    /// # Errors
    /// Returns failures reading current metadata.
    pub async fn current(&self) -> Result<bool, R::Error> {
        if self.changed {
            return Ok(false);
        }
        for (kind, expected) in &self.collections {
            let mut ids = Vec::new();
            if self.resolver.contains(kind) {
                let values = self.resolver.list_raw(kind).await?;
                for value in values
                    .as_array()
                    .ok_or_else(|| R::invalid("resource collection is not an array".into()))?
                {
                    let metadata: Metadata = serde_json::from_value(value["metadata"].clone())?;
                    ids.push(metadata.uid);
                }
            }
            ids.sort_unstable();
            if &ids != expected {
                return Ok(false);
            }
        }
        for observation in &self.observations {
            let input = &observation.version;
            if self
                .metadata(&input.resource)
                .await?
                .map(|item| item.revision)
                != input.revision
            {
                return Ok(false);
            }
        }
        Ok(true)
    }
    /// Return only retained revisions; transient gates still participate in `current()`.
    #[must_use]
    pub fn versions(&self) -> Vec<InputVersion> {
        self.observations
            .iter()
            .filter(|o| o.retained)
            .map(|o| o.version.clone())
            .collect()
    }
}

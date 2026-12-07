// @locus component: setpoint.content
// @locus depends: setpoint.api

//! Canonical content contracts; existing persisted kind names remain stable.
use serde::{Deserialize, Serialize};
use setpoint::{ResourceRef, ResourceSpec};

/// A concrete representation of content, independent of domain identity and host paths.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct Artifact {
    /// Location owned and interpreted by an application-selected adapter.
    pub location: ResourceRef,
}

impl ResourceSpec for Artifact {
    const KIND: &'static str = "arr/Artifact.v1alpha1";
    type Status = ArtifactStatus;
}

/// Availability derived from the selected location's current observations.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "snake_case")]
pub enum ArtifactStatus {
    /// Location availability has not converged for the current intent.
    #[default]
    Pending,
    /// The adapter reports an available representation.
    Ready {
        /// Authoritative location revision establishing availability.
        location_revision: u64,
    },
    /// The location is missing, unsupported, or reports a failure.
    Blocked {
        /// Explanation for the unavailable representation.
        message: String,
    },
}

/// A consumer's request to materialize one authored provider source.
///
/// The consumer owns this request's lifetime. Published artifacts are independent
/// resources and survive request deletion. Providers interpret `source`; domains
/// decide whether the resulting artifact satisfies their technical constraints.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct Acquisition {
    /// Domain resource that requested the representation.
    pub consumer: ResourceRef,
    /// Consumer intent generation for which the request was created.
    pub consumer_generation: u64,
    /// Authored source interpreted by the selected acquisition implementation.
    pub source: ResourceRef,
}
impl ResourceSpec for Acquisition {
    const KIND: &'static str = "arr/Acquisition.v1alpha1";
    type Status = AcquisitionStatus;
}

/// Provider outcome; readiness does not establish domain identity or suitability.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "snake_case")]
pub enum AcquisitionStatus {
    /// Materialization or artifact observation is still in progress.
    #[default]
    Pending,
    /// An independently managed artifact is available for domain evaluation.
    Ready {
        /// Published representation, retained after this request is deleted.
        artifact: ResourceRef,
    },
    /// Progress is blocked; this outcome does not authorize another source's external work.
    Blocked {
        /// Actionable diagnostic retained until the provider resolves the obstacle.
        message: String,
    },
    /// The provider explicitly permits trying another source while this source is unavailable.
    /// Use `Blocked` when unresolved effects or an outage make that decision uncertain.
    Unavailable {
        /// Actionable provider diagnostic; later observations may recover.
        message: String,
    },
}

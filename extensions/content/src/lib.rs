// @locus component: setpoint.content

//! Optional, domain-neutral content controllers built on Setpoint.
//!
//! Providers own transport work; applications own suitability and selection policy.
//! Persisted `arr/*` kind names are retained because deployed resources use them.
//! This package has no dependency on ARR, a registry, HTTP serving or media schemas.
mod acquisition;
mod artifact;
mod contracts;
/// Shared Ready-condition/event checkpointing, preserving revision checks.
pub mod status;
pub use acquisition::{AcquisitionAdapter, AcquisitionController, Release};
pub use artifact::{ArtifactController, LocationReader};
pub use contracts::{Acquisition, AcquisitionStatus, Artifact, ArtifactStatus};

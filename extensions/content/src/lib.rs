// @locus component: setpoint.content

//! Optional, domain-neutral content controllers built on Setpoint.
//!
//! Providers own transport work; applications own suitability and selection policy.
//! Use the declared kind constants when reading or writing persisted resources.
mod acquisition;
mod artifact;
mod contracts;
/// Shared Ready-condition/event checkpointing, preserving revision checks.
pub mod status;
pub use acquisition::{AcquisitionAdapter, AcquisitionController, Release};
pub use artifact::{ArtifactController, LocationReader};
pub use contracts::{Acquisition, AcquisitionStatus, Artifact, ArtifactStatus};

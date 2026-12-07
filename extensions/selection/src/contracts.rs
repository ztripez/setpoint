// @locus component: setpoint.selection

//! Provisional candidate evidence and independent recommendation exchange.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use setpoint::{ResourceRef, ResourceSpec};
use setpoint_inputs::InputVersion;

/// One reported numeric claim; units and meaning belong to the named measurement.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct Measurement {
    /// Explicit metric name, such as `priority` or `size.bytes`.
    pub name: String,
    /// Reported value. Missing measurements remain absent, never zero-filled.
    pub value: i64,
}

/// Authored evidence about a source, independent of ranking opinions and transfers.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct Candidate {
    /// Acquisition implementation's source resource; registration starts no work.
    pub source: ResourceRef,
    /// Attribution for these claims, such as an indexer identity or an author's name.
    pub reported_by: String,
    /// Time the attributed claims were observed, not a freshness guarantee.
    #[schemars(with = "String")]
    pub reported_at: DateTime<Utc>,
    /// Reported claims only; these are not independently verified properties.
    pub measurements: Vec<Measurement>,
    /// Optional independently inspected representation; observations stay on that artifact.
    pub artifact: Option<ResourceRef>,
}
impl ResourceSpec for Candidate {
    const KIND: &'static str = "arr/Candidate.v1alpha1";
    type Status = ();
}

/// An authored hard exclusion that ranking preferences cannot override.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct Exclusion {
    /// Candidate excluded from this opinion.
    pub candidate: ResourceRef,
    /// User's reason for excluding it.
    pub reason: String,
}

/// Request an independent opinion for an intent; this resource cannot submit work.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct Ranking {
    /// Optional controller owner; its lifecycle is managed by that controller, not the ranker.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<ResourceRef>,
    /// Domain intent evaluated by its registered eligibility implementation.
    pub intent: ResourceRef,
    /// Authored candidate associations; membership does not establish domain identity.
    pub candidates: Vec<ResourceRef>,
    /// Implementation-owned profile, or the installation's configured default.
    pub profile: Option<ResourceRef>,
    /// Optional secondary profile used only inside ties explicitly declared by the primary ranker.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tie_breaker: Option<ResourceRef>,
    /// Hard exclusions specific to this opinion.
    #[serde(default)]
    pub exclusions: Vec<Exclusion>,
}
impl ResourceSpec for Ranking {
    const KIND: &'static str = "arr/Ranking.v1alpha1";
    type Status = RankingStatus;
}

/// Domain preflight result; eligibility is not inspected publication or acquisition authority.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum Eligibility {
    /// Current evidence passes preflight; further inspection may still be required.
    Eligible {
        /// Evidence supporting eligibility.
        reason: String,
    },
    /// A hard condition excludes this candidate regardless of ranking score.
    Rejected {
        /// Failed requirement or explicit exclusion.
        reason: String,
    },
    /// Required evidence is absent; the candidate cannot enter the ordered recommendation.
    Unknown {
        /// Missing evidence that prevents a decision.
        reason: String,
    },
}

/// Eligibility decision retained for every requested candidate.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Assessment {
    /// Candidate evaluated at the revision recorded in the opinion's inputs.
    pub candidate: ResourceRef,
    /// Domain decision or explicit authored exclusion.
    pub eligibility: Eligibility,
}

/// One eligible candidate in recommendation order.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RankedCandidate {
    /// Canonical evidence; claims are not copied into every opinion.
    pub candidate: ResourceRef,
    /// Optional implementation-scoped score, comparable only under this profile.
    pub score: Option<i64>,
    /// Implementation-owned explanations, including unknown evidence and tie policy.
    pub reasons: Vec<String>,
}

/// An opinion about versioned inputs, never permission to start acquisition.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "snake_case")]
pub enum RankingStatus {
    /// The request has not been evaluated.
    #[default]
    Pending,
    /// Evaluation completed; an empty ordering means no candidate passed preflight.
    Ready {
        /// Profile actually used, including when selected by installation configuration.
        profile: ResourceRef,
        /// All authoritative reads used by the evaluation.
        inputs: Vec<InputVersion>,
        /// Ordered eligible references and implementation-specific reasons.
        ordered: Vec<RankedCandidate>,
        /// All hard eligibility decisions, including unknown and rejected candidates.
        assessments: Vec<Assessment>,
    },
    /// Intent, profile, or implementation is unavailable/invalid.
    Blocked {
        /// Actionable explanation; storage failures instead use runtime retries.
        message: String,
        /// Inputs read before evaluation was blocked.
        inputs: Vec<InputVersion>,
    },
}

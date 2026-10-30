//! Optional explained ranking over revision-tracked Setpoint resource inputs.
//! Applications supply eligibility and ranking policies; this package never acquires content.
mod contracts;
mod controller;
pub use contracts::{
    Assessment, Candidate, Eligibility, Exclusion, Measurement, RankedCandidate, Ranking,
    RankingStatus,
};
pub use controller::{
    EligibilityGate, ProfileOrigin, Ranker, RankingController, compose, resolve_profile,
    validate_order,
};

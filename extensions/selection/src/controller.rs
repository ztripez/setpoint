//! Independent opinion lifecycle over host-provided dependency reads.
use crate::contracts::{
    Assessment, Candidate, Eligibility, RankedCandidate, Ranking, RankingStatus,
};
use setpoint::{Action, ConditionStatus, Reconciler, Resource, ResourceRef, Store, async_trait};
use setpoint_content::status::save;
use setpoint_inputs::{Inputs, ResourceReader};
use std::{collections::BTreeSet, sync::Arc};
/// Application-owned preflight policy. Eligibility is never acquisition authority.
#[async_trait]
pub trait EligibilityGate<R: ResourceReader>: Send + Sync {
    /// Intent resource kind interpreted by this gate.
    fn intent_kind(&self) -> &'static str;
    /// Assess one candidate, tracking all authoritative inputs.
    /// # Errors
    /// Returns host validation or operational failures.
    async fn assess(
        &self,
        intent: &ResourceRef,
        candidate: &Candidate,
        inputs: &mut Inputs<'_, R>,
    ) -> Result<Eligibility, R::Error>;
}
/// Independently implemented ordering policy with its own profile schema.
#[async_trait]
pub trait Ranker<R: ResourceReader>: Send + Sync {
    /// Kind of the implementation-owned profile resource.
    fn profile_kind(&self) -> &'static str;
    /// Order each eligible candidate once for the supplied intent, tracking domain reads.
    /// # Errors
    /// Returns unavailable/invalid profiles, arithmetic failures, or input read failures.
    async fn rank(
        &self,
        profile: &ResourceRef,
        intent: &ResourceRef,
        candidates: &[Resource<Candidate>],
        inputs: &mut Inputs<'_, R>,
    ) -> Result<Vec<RankedCandidate>, R::Error> {
        Ok(self
            .rank_groups(profile, intent, candidates, inputs)
            .await?
            .into_iter()
            .flatten()
            .collect())
    }

    /// Return ordered, nonempty groups of candidates equal under every substantive criterion.
    /// Candidate identity may order members inside a group, but is not a substantive criterion.
    /// Implementations that expose only a total ordering cannot be used with a secondary profile.
    /// # Errors
    /// Returns unsupported tie composition, invalid profiles or authoritative input failures.
    async fn rank_groups(
        &self,
        _profile: &ResourceRef,
        _intent: &ResourceRef,
        _candidates: &[Resource<Candidate>],
        _inputs: &mut Inputs<'_, R>,
    ) -> Result<Vec<Vec<RankedCandidate>>, R::Error> {
        Err(R::invalid(format!(
            "ranker {} does not declare ties; choose a primary ranker supporting secondary profiles",
            self.profile_kind()
        )))
    }
}

/// Reconciles versioned opinions without submitting, publishing or deleting content.
pub struct RankingController<R: ResourceReader> {
    /// Stable source used for Ready-condition history.
    pub event_source: &'static str,
    /// Host error classifier: return a visible rejection, or None for operational retry.
    pub blocked_reason: fn(&R::Error) -> Option<String>,
    /// Host providing the same authoritative stores used by application controllers.
    pub registry: R,
    /// Explicit ranking implementations; the host rejects duplicate profile kinds.
    pub rankers: Vec<Arc<dyn Ranker<R>>>,
    /// Application preflight gates; these cannot authorize external work.
    pub domains: Vec<Arc<dyn EligibilityGate<R>>>,
    /// Authored fallback profile; absence does not invent a ranking preference.
    pub default_profile: Option<ResourceRef>,
}

/// Origin of the selected profile, shared by reconciliation and settings inspection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProfileOrigin {
    /// The request explicitly selects a profile.
    Request,
    /// The host supplied an installation default.
    Installation,
}

/// Resolve the authored request override before the installation default.
///
/// Absence remains absence: this does not invent a profile or merge profile fields.
pub fn resolve_profile<'a>(
    requested: Option<&'a ResourceRef>,
    default: Option<&'a ResourceRef>,
) -> Option<(&'a ResourceRef, ProfileOrigin)> {
    requested
        .map(|profile| (profile, ProfileOrigin::Request))
        .or_else(|| default.map(|profile| (profile, ProfileOrigin::Installation)))
}
impl<R: ResourceReader> RankingController<R> {
    async fn order(
        &self,
        request: &Ranking,
        profile: &ResourceRef,
        ranker: &dyn Ranker<R>,
        eligible: &[Resource<Candidate>],
        inputs: &mut Inputs<'_, R>,
    ) -> Result<Vec<RankedCandidate>, R::Error> {
        if let Some(secondary_profile) = &request.tie_breaker {
            let secondary = self
                .rankers
                .iter()
                .find(|item| item.profile_kind() == secondary_profile.kind)
                .ok_or_else(|| {
                    R::invalid(format!(
                        "ranking implementation unavailable for secondary profile kind: {}",
                        secondary_profile.kind
                    ))
                })?;
            let groups = ranker
                .rank_groups(profile, &request.intent, eligible, inputs)
                .await?;
            compose(
                groups,
                eligible,
                secondary.as_ref(),
                secondary_profile,
                &request.intent,
                inputs,
            )
            .await
        } else {
            ranker
                .rank(profile, &request.intent, eligible, inputs)
                .await
        }
    }

    async fn evaluate(
        &self,
        request: &Ranking,
        inputs: &mut Inputs<'_, R>,
    ) -> Result<RankingStatus, R::Error> {
        let (profile, _) = resolve_profile(request.profile.as_ref(), self.default_profile.as_ref())
            .ok_or_else(|| {
                R::invalid("choose a ranking profile or configure ranking.default_profile".into())
            })?;
        let ranker = self
            .rankers
            .iter()
            .find(|ranker| ranker.profile_kind() == profile.kind)
            .ok_or_else(|| {
                R::invalid(format!(
                    "ranking implementation unavailable for profile kind: {}",
                    profile.kind
                ))
            })?;
        let domain = self
            .domains
            .iter()
            .find(|domain| domain.intent_kind() == request.intent.kind)
            .ok_or_else(|| {
                R::invalid(format!(
                    "eligibility implementation unavailable for intent kind: {}",
                    request.intent.kind
                ))
            })?;
        // Track intent even for an empty candidate set.
        if !inputs.exists(&request.intent).await? {
            return Err(R::invalid(
                "ranking intent is missing, disabled, or deleting".into(),
            ));
        }
        let mut eligible = Vec::new();
        let mut assessments = Vec::new();
        for reference in &request.candidates {
            let candidate = inputs.read::<Candidate>(reference).await?;
            let eligibility = if let Some(exclusion) = request
                .exclusions
                .iter()
                .find(|item| item.candidate == *reference)
            {
                Eligibility::Rejected {
                    reason: exclusion.reason.clone(),
                }
            } else if let Some(candidate) = &candidate {
                if candidate.metadata.deletion_timestamp.is_some()
                    || !inputs.exists(&candidate.spec.source).await?
                {
                    Eligibility::Unknown {
                        reason: "candidate or source is unavailable".into(),
                    }
                } else {
                    domain
                        .assess(&request.intent, &candidate.spec, inputs)
                        .await?
                }
            } else {
                Eligibility::Unknown {
                    reason: "candidate is missing or disabled".into(),
                }
            };
            if matches!(eligibility, Eligibility::Eligible { .. })
                && let Some(candidate) = candidate
            {
                eligible.push(candidate);
            }
            assessments.push(Assessment {
                candidate: reference.clone(),
                eligibility,
            });
        }
        let ordered = self
            .order(request, profile, ranker.as_ref(), &eligible, inputs)
            .await?;
        validate_order::<R>(&eligible, &ordered)?;
        Ok(RankingStatus::Ready {
            profile: profile.clone(),
            inputs: inputs.versions(),
            ordered,
            assessments,
        })
    }
}

/// Apply a secondary ranker only within primary equivalence groups.
/// # Errors
/// Rejects empty groups or incomplete, duplicate or unexplained ranker output.
pub async fn compose<R: ResourceReader>(
    groups: Vec<Vec<RankedCandidate>>,
    candidates: &[Resource<Candidate>],
    secondary: &dyn Ranker<R>,
    profile: &ResourceRef,
    intent: &ResourceRef,
    inputs: &mut Inputs<'_, R>,
) -> Result<Vec<RankedCandidate>, R::Error> {
    if groups.iter().any(Vec::is_empty) {
        return Err(R::invalid("ranker returned an empty tie group".into()));
    }
    validate_order::<R>(
        candidates,
        &groups.iter().flatten().cloned().collect::<Vec<_>>(),
    )?;
    // Even singleton/empty comparisons track the secondary policy and its dependencies.
    let secondary_order = secondary.rank(profile, intent, candidates, inputs).await?;
    validate_order::<R>(candidates, &secondary_order)?;
    let mut result = Vec::new();
    for mut group in groups {
        group.sort_by_key(|item| {
            secondary_order
                .iter()
                .position(|secondary| secondary.candidate == item.candidate)
        });
        for mut item in group {
            let explanation = secondary_order
                .iter()
                .find(|secondary| secondary.candidate == item.candidate)
                .ok_or_else(|| R::invalid("secondary ranker omitted a tied candidate".into()))?;
            item.reasons.push(format!("Secondary profile {} applies only within a primary-policy tie; primary scores are retained.", profile.kind));
            item.reasons.extend(
                explanation
                    .reasons
                    .iter()
                    .map(|reason| format!("Secondary: {reason}")),
            );
            result.push(item);
        }
    }
    Ok(result)
}
#[async_trait]
impl<R: ResourceReader> Reconciler<Ranking> for RankingController<R> {
    type Error = R::Error;
    async fn reconcile(
        &self,
        mut request: Resource<Ranking>,
        store: Arc<dyn Store<Ranking>>,
    ) -> Result<Action, R::Error> {
        if request.metadata.deletion_timestamp.is_some() {
            return Ok(Action::AwaitChange);
        }
        let mut inputs = Inputs::new(&self.registry);
        let status = match self.evaluate(&request.spec, &mut inputs).await {
            Ok(status) => status,
            Err(error) => match (self.blocked_reason)(&error) {
                Some(message) => RankingStatus::Blocked {
                    message,
                    inputs: inputs.versions(),
                },
                None => return Err(error),
            },
        };
        if !inputs.current().await? {
            return Ok(Action::RequeueNow);
        }
        let (ready, message) = match &status {
            RankingStatus::Ready { .. } => (ConditionStatus::True, None),
            RankingStatus::Blocked { message, .. } => {
                (ConditionStatus::False, Some(message.clone()))
            }
            RankingStatus::Pending => (ConditionStatus::False, None),
        };
        save(
            &mut request,
            store.as_ref(),
            self.event_source,
            status,
            ready,
            "RankingEvaluated",
            message,
        )
        .await?;
        Ok(Action::AwaitChange)
    }
}

/// Validate that an ordering explains each eligible candidate exactly once.
/// # Errors
/// Rejects missing, duplicate, ineligible or unexplained candidates.
pub fn validate_order<R: ResourceReader>(
    eligible: &[Resource<Candidate>],
    ordered: &[RankedCandidate],
) -> Result<(), R::Error> {
    let expected: BTreeSet<_> = eligible
        .iter()
        .map(|item| (item.reference().kind, item.metadata.uid))
        .collect();
    let actual: BTreeSet<_> = ordered
        .iter()
        .map(|item| (item.candidate.kind.clone(), item.candidate.uid))
        .collect();
    if ordered.len() != expected.len()
        || actual != expected
        || ordered.iter().any(|item| {
            item.reasons.is_empty() || item.reasons.iter().any(|reason| reason.trim().is_empty())
        })
    {
        return Err(R::invalid(
            "ranker returned missing, duplicate, ineligible, or unexplained candidates".into(),
        ));
    }
    Ok(())
}

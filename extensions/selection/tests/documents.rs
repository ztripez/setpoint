//! Independent document selection through the public API and a different registry host.
use anyhow::Context;
use serde::{Deserialize, Serialize};
use setpoint::{
    Action, MemoryStore, Mutation, Reconciler, Resource, ResourceRef, ResourceSpec, Store,
    async_trait,
};
use setpoint_inputs::Inputs;
use setpoint_selection::{
    Candidate, Eligibility, EligibilityGate, Measurement, RankedCandidate, Ranker, Ranking,
    RankingController, RankingStatus,
};
use setpoint_server::{Error, Registry};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
struct Document {
    permitted: bool,
}
impl ResourceSpec for Document {
    const KIND: &'static str = "example/Document";
    type Status = ();
}
struct Gate;
#[async_trait]
impl EligibilityGate<Registry> for Gate {
    fn intent_kind(&self) -> &'static str {
        Document::KIND
    }
    async fn assess(
        &self,
        _: &ResourceRef,
        candidate: &Candidate,
        inputs: &mut Inputs<'_, Registry>,
    ) -> Result<Eligibility, Error> {
        let doc = inputs.require::<Document>(&candidate.source).await?;
        Ok(if doc.spec.permitted {
            Eligibility::Eligible {
                reason: "Document permission granted".into(),
            }
        } else {
            Eligibility::Rejected {
                reason: "Document permission denied".into(),
            }
        })
    }
}
struct Score {
    fail: AtomicBool,
}
#[async_trait]
impl Ranker<Registry> for Score {
    fn profile_kind(&self) -> &'static str {
        Document::KIND
    }
    async fn rank_groups(
        &self,
        profile: &ResourceRef,
        _: &ResourceRef,
        candidates: &[Resource<Candidate>],
        inputs: &mut Inputs<'_, Registry>,
    ) -> Result<Vec<Vec<RankedCandidate>>, Error> {
        inputs.require::<Document>(profile).await?;
        if self.fail.load(Ordering::SeqCst) {
            return Err(setpoint::StoreError::Invalid("storage failure fixture".into()).into());
        }
        let mut values: Vec<_> = candidates
            .iter()
            .map(|candidate| RankedCandidate {
                candidate: candidate.reference(),
                score: candidate.spec.measurements.first().map(|m| m.value),
                reasons: vec!["Reported priority; permission checked separately".into()],
            })
            .collect();
        values.sort_by(|a, b| {
            b.score
                .cmp(&a.score)
                .then(a.candidate.uid.cmp(&b.candidate.uid))
        });
        Ok(values
            .chunk_by(|a, b| a.score == b.score)
            .map(<[RankedCandidate]>::to_vec)
            .collect())
    }
}
fn blocked(error: &Error) -> Option<String> {
    match error {
        Error::Invalid(message) => Some(message.clone()),
        _ => None,
    }
}
struct Fixture {
    registry: Registry,
    documents: Arc<MemoryStore<Document>>,
    candidates: Arc<MemoryStore<Candidate>>,
    rankings: Arc<MemoryStore<Ranking>>,
}
impl Fixture {
    fn new() -> anyhow::Result<Self> {
        let documents = Arc::new(MemoryStore::new()?);
        let candidates = Arc::new(MemoryStore::new()?);
        let rankings = Arc::new(MemoryStore::new()?);
        let mut registry = Registry::default();
        registry.register(documents.clone(), "Documents", Ok)?;
        registry.register(candidates.clone(), "Reported candidates", Ok)?;
        registry.register(rankings.clone(), "Opinions", Ok)?;
        Ok(Self {
            registry,
            documents,
            candidates,
            rankings,
        })
    }
    async fn candidate(&self, permitted: bool, value: i64) -> anyhow::Result<Resource<Candidate>> {
        let source = self.documents.create(Document { permitted }, None).await?;
        Ok(self
            .candidates
            .create(
                Candidate {
                    source: source.reference(),
                    reported_by: "test-author".into(),
                    reported_at: chrono::Utc::now(),
                    measurements: vec![Measurement {
                        name: "priority".into(),
                        value,
                    }],
                    artifact: None,
                },
                None,
            )
            .await?)
    }
}
#[tokio::test]
async fn document_ranking_excludes_denied_content_and_tracks_policy_edits() -> anyhow::Result<()> {
    let f = Fixture::new()?;
    let allowed = f.candidate(true, 2).await?;
    let denied = f.candidate(false, 999).await?;
    let profile = f
        .documents
        .create(Document { permitted: true }, None)
        .await?;
    let request = f
        .rankings
        .create(
            Ranking {
                owner: None,
                intent: profile.reference(),
                candidates: vec![denied.reference(), allowed.reference()],
                profile: Some(profile.reference()),
                tie_breaker: None,
                exclusions: vec![],
            },
            None,
        )
        .await?;
    let scorer = Arc::new(Score {
        fail: AtomicBool::new(false),
    });
    let controller = RankingController {
        registry: f.registry.clone(),
        rankers: vec![scorer.clone()],
        domains: vec![Arc::new(Gate)],
        default_profile: None,
        event_source: "documents/ranking",
        blocked_reason: blocked,
    };
    assert_eq!(
        controller
            .reconcile(request.clone(), f.rankings.clone())
            .await?,
        Action::AwaitChange
    );
    let ready = f
        .rankings
        .get(request.metadata.uid)
        .await?
        .context("opinion")?;
    let RankingStatus::Ready {
        ordered,
        assessments,
        inputs,
        ..
    } = &ready.status.data
    else {
        anyhow::bail!("opinion not ready");
    };
    assert_eq!(ordered.len(), 1);
    assert_eq!(ordered[0].candidate, allowed.reference());
    assert!(assessments.iter().any(|a| a.candidate == denied.reference()
        && matches!(a.eligibility, Eligibility::Rejected { .. })));
    assert!(inputs.iter().any(
        |i| i.resource == profile.reference() && i.revision == Some(profile.metadata.revision)
    ));
    let mut snapshot = Inputs::new(&f.registry);
    snapshot.require::<Document>(&profile.reference()).await?;
    f.documents
        .mutate(
            profile.metadata.uid,
            profile.metadata.revision,
            Mutation::Spec(Document { permitted: false }),
        )
        .await?;
    assert!(!snapshot.current().await?);
    // A storage error must retry, not overwrite the last accepted opinion as a domain rejection.
    scorer.fail.store(true, Ordering::SeqCst);
    assert!(
        controller
            .reconcile(ready.clone(), f.rankings.clone())
            .await
            .is_err()
    );
    assert_eq!(
        f.rankings
            .get(request.metadata.uid)
            .await?
            .context("preserved opinion")?,
        ready
    );
    assert_eq!(
        f.rankings.events(Some(request.metadata.uid)).await?[0].source,
        "documents/ranking"
    );
    assert_eq!(f.candidates.list().await?.len(), 2);
    Ok(())
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one reconciliation scenario checks source revisions across default edits, override and reset"
)]
async fn installation_default_and_request_override_share_resolution_and_track_policy_edits()
-> anyhow::Result<()> {
    use setpoint_selection::{ProfileOrigin, resolve_profile};
    let f = Fixture::new()?;
    let candidate = f.candidate(true, 7).await?;
    let default = f
        .documents
        .create(Document { permitted: true }, None)
        .await?;
    let explicit = f
        .documents
        .create(Document { permitted: true }, None)
        .await?;
    assert_eq!(resolve_profile(None, None), None);
    assert_eq!(
        resolve_profile(None, Some(&default.reference())),
        Some((&default.reference(), ProfileOrigin::Installation))
    );
    assert_eq!(
        resolve_profile(Some(&explicit.reference()), Some(&default.reference())),
        Some((&explicit.reference(), ProfileOrigin::Request))
    );
    let controller = RankingController {
        registry: f.registry.clone(),
        rankers: vec![Arc::new(Score {
            fail: AtomicBool::new(false),
        })],
        domains: vec![Arc::new(Gate)],
        default_profile: Some(default.reference()),
        event_source: "documents/ranking",
        blocked_reason: blocked,
    };
    let request = f
        .rankings
        .create(
            Ranking {
                owner: None,
                intent: candidate.spec.source.clone(),
                candidates: vec![candidate.reference()],
                profile: None,
                tie_breaker: None,
                exclusions: vec![],
            },
            None,
        )
        .await?;
    controller
        .reconcile(request.clone(), f.rankings.clone())
        .await?;
    let inherited = f
        .rankings
        .get(request.metadata.uid)
        .await?
        .context("inherited")?;
    assert!(
        matches!(&inherited.status.data, RankingStatus::Ready { profile, .. } if profile == &default.reference())
    );
    let changed = f
        .documents
        .mutate(
            default.metadata.uid,
            default.metadata.revision,
            Mutation::Spec(Document { permitted: false }),
        )
        .await?
        .context("profile retained")?;
    controller.reconcile(inherited, f.rankings.clone()).await?;
    let refreshed = f
        .rankings
        .get(request.metadata.uid)
        .await?
        .context("refreshed")?;
    assert!(
        matches!(&refreshed.status.data, RankingStatus::Ready { inputs, .. } if inputs.iter().any(|input| input.resource == default.reference() && input.revision == Some(changed.metadata.revision)))
    );
    let mut override_spec = refreshed.spec;
    override_spec.profile = Some(explicit.reference());
    let overridden = f
        .rankings
        .mutate(
            refreshed.metadata.uid,
            refreshed.metadata.revision,
            Mutation::Spec(override_spec),
        )
        .await?
        .context("override")?;
    controller.reconcile(overridden, f.rankings.clone()).await?;
    let explicit_result = f
        .rankings
        .get(request.metadata.uid)
        .await?
        .context("explicit")?;
    assert!(
        matches!(&explicit_result.status.data, RankingStatus::Ready { profile, .. } if profile == &explicit.reference())
    );
    let mut restored_spec = explicit_result.spec;
    restored_spec.profile = None;
    let restored = f
        .rankings
        .mutate(
            explicit_result.metadata.uid,
            explicit_result.metadata.revision,
            Mutation::Spec(restored_spec),
        )
        .await?
        .context("restored")?;
    controller.reconcile(restored, f.rankings.clone()).await?;
    let restored_result = f
        .rankings
        .get(request.metadata.uid)
        .await?
        .context("restored result")?;
    assert!(
        matches!(&restored_result.status.data, RankingStatus::Ready { profile, .. } if profile == &default.reference())
    );
    Ok(())
}

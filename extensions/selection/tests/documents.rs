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

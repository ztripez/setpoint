// @locus component: setpoint.content

//! SQLite-backed text materialization using the public content-controller API.
//! Reconciliation is stepped explicitly to make checkpoint/reopen assertions deterministic.
use anyhow::{Context, ensure};
use serde::{Deserialize, Serialize};
use setpoint::{
    Action, Mutation, Reconciler, Resource, ResourceId, ResourceSpec, SqliteStore, Store,
    StoreError, async_trait,
};
use setpoint_content::{
    Acquisition, AcquisitionAdapter, AcquisitionController, AcquisitionStatus, Artifact,
    ArtifactController, ArtifactStatus, LocationReader, Release,
};
use std::{path::Path, sync::Arc};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct TextSource(String);
impl ResourceSpec for TextSource {
    const KIND: &'static str = "example/TextSource";
    type Status = ();
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct TextCopy {
    owner: ResourceId,
    text: String,
}
impl ResourceSpec for TextCopy {
    const KIND: &'static str = "example/TextCopy";
    type Status = ();
}
struct TextProvider {
    sources: Arc<SqliteStore<TextSource>>,
    copies: Arc<SqliteStore<TextCopy>>,
    artifacts: Arc<SqliteStore<Artifact>>,
}
impl TextProvider {
    async fn open(path: &Path) -> Result<Arc<Self>, StoreError> {
        Ok(Arc::new(Self {
            sources: Arc::new(SqliteStore::open(path).await?),
            copies: Arc::new(SqliteStore::open(path).await?),
            artifacts: Arc::new(SqliteStore::open(path).await?),
        }))
    }
}
#[async_trait]
impl AcquisitionAdapter for TextProvider {
    fn source_kind(&self) -> &'static str {
        TextSource::KIND
    }
    fn finalizer(&self) -> &'static str {
        "example/text-materialization"
    }
    async fn acquire(
        &self,
        request: &Resource<Acquisition>,
    ) -> Result<(AcquisitionStatus, Action), StoreError> {
        // One logical runtime owns each request; recover child creation before
        // the parent's checkpoint without an in-memory request-to-output map.
        let copy = if let Some(copy) = self
            .copies
            .list()
            .await?
            .into_iter()
            .find(|copy| copy.spec.owner == request.metadata.uid)
        {
            copy
        } else {
            let Some(source) = self.sources.get(request.spec.source.uid).await? else {
                return Ok((
                    AcquisitionStatus::Unavailable {
                        message: "Text source is absent".into(),
                    },
                    Action::AwaitChange,
                ));
            };
            self.copies
                .create(
                    TextCopy {
                        owner: request.metadata.uid,
                        text: source.spec.0,
                    },
                    None,
                )
                .await?
        };
        let artifact = match self
            .artifacts
            .list()
            .await?
            .into_iter()
            .find(|artifact| artifact.spec.location == copy.reference())
        {
            Some(artifact) => artifact,
            None => {
                self.artifacts
                    .create(
                        Artifact {
                            location: copy.reference(),
                        },
                        None,
                    )
                    .await?
            }
        };
        Ok((
            AcquisitionStatus::Ready {
                artifact: artifact.reference(),
            },
            Action::AwaitChange,
        ))
    }
    async fn release(&self, _request: &Resource<Acquisition>) -> Result<Release, StoreError> {
        // The copy and artifact are independent outputs, not request-owned staging.
        Ok(Release::Complete)
    }
}
#[async_trait]
impl LocationReader for TextProvider {
    fn kind(&self) -> &'static str {
        TextCopy::KIND
    }
    async fn observe(&self, uid: ResourceId) -> Result<ArtifactStatus, StoreError> {
        Ok(match self.copies.get(uid).await? {
            Some(copy) => ArtifactStatus::Ready {
                location_revision: copy.metadata.revision,
            },
            None => ArtifactStatus::Blocked {
                message: "Text copy is absent".into(),
            },
        })
    }
}

async fn assert_available(provider: &Arc<TextProvider>, uid: ResourceId) -> anyhow::Result<()> {
    let observer = ArtifactController::new([provider.clone() as Arc<dyn LocationReader>])?;
    let artifact = provider.artifacts.get(uid).await?.context("artifact")?;
    observer
        .reconcile(artifact, provider.artifacts.clone())
        .await?;
    ensure!(matches!(
        provider
            .artifacts
            .get(uid)
            .await?
            .context("observed artifact")?
            .status
            .data,
        ArtifactStatus::Ready { .. }
    ));
    Ok(())
}

async fn demonstrate(path: &Path) -> anyhow::Result<()> {
    let provider = TextProvider::open(path).await?;
    let requests = Arc::new(SqliteStore::<Acquisition>::open(path).await?);
    let source = provider
        .sources
        .create(TextSource("A document, not an episode.\n".into()), None)
        .await?;
    let request = requests
        .create(
            Acquisition {
                consumer: source.reference(),
                consumer_generation: 1,
                source: source.reference(),
            },
            None,
        )
        .await?;
    let uid = request.metadata.uid;
    let controller = AcquisitionController::new([provider.clone() as Arc<dyn AcquisitionAdapter>])?;
    controller.reconcile(request, requests.clone()).await?;
    ensure!(
        provider.copies.list().await?.is_empty(),
        "work preceded its finalizer"
    );
    // Simulate a lost parent checkpoint: provider created output but the shared
    // acquisition controller has not persisted Ready yet.
    let pending = requests.get(uid).await?.context("request")?;
    provider.acquire(&pending).await?;
    drop(controller);
    drop(provider);
    drop(requests);

    let provider = TextProvider::open(path).await?;
    let requests = Arc::new(SqliteStore::<Acquisition>::open(path).await?);
    let controller = AcquisitionController::new([provider.clone() as Arc<dyn AcquisitionAdapter>])?;
    controller
        .reconcile(
            requests.get(uid).await?.context("reopened request")?,
            requests.clone(),
        )
        .await?;
    let ready = requests.get(uid).await?.context("ready request")?;
    let AcquisitionStatus::Ready {
        artifact: reference,
    } = &ready.status.data
    else {
        anyhow::bail!("acquisition did not become ready");
    };
    let artifact = provider
        .artifacts
        .get(reference.uid)
        .await?
        .context("artifact")?;
    let artifact_uid = artifact.metadata.uid;
    assert_available(&provider, artifact_uid).await?;
    requests
        .mutate(uid, ready.metadata.revision, Mutation::Delete)
        .await?;
    controller
        .reconcile(
            requests.get(uid).await?.context("deleting request")?,
            requests.clone(),
        )
        .await?;
    ensure!(requests.get(uid).await?.is_none());
    provider
        .sources
        .mutate(
            source.metadata.uid,
            source.metadata.revision,
            Mutation::Delete,
        )
        .await?;
    assert_available(&provider, artifact_uid).await?;
    let copies = provider.copies.list().await?;
    ensure!(copies.len() == 1 && copies[0].spec.text == "A document, not an episode.\n");
    ensure!(provider.artifacts.list().await?.len() == 1);
    println!(
        "Plain text materialized; SQLite reopen recovered one output; source/request deletion preserved its available artifact."
    );
    Ok(())
}
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    demonstrate(&directory.path().join("content.sqlite")).await
}
#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn text_materialization_recovers_and_outlives_its_request() -> anyhow::Result<()> {
        let directory = tempfile::tempdir()?;
        super::demonstrate(&directory.path().join("content.sqlite")).await
    }
}

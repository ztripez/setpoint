//! Cross-host checks that input tracking observes the actual registered store.
use anyhow::Context;
use serde::{Deserialize, Serialize};
use setpoint::{MemoryStore, Mutation, ResourceRef, ResourceSpec, Store};
use setpoint_inputs::Inputs;
use setpoint_server::Registry;
use std::sync::Arc;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
struct Document(String);
impl ResourceSpec for Document {
    const KIND: &'static str = "test/Document";
    type Status = ();
}

#[tokio::test]
async fn membership_and_revisions_follow_the_registered_store() -> anyhow::Result<()> {
    let store = Arc::new(MemoryStore::<Document>::new()?);
    let mut registry = Registry::default();
    registry.register(store.clone(), "Test documents", Ok)?;
    let mut empty = Inputs::new(&registry);
    assert_eq!(empty.list::<Document>().await?.len(), 0);
    let doc = store.create(Document("first".into()), None).await?;
    assert!(!empty.current().await?);
    let mut inputs = Inputs::new(&registry);
    assert_eq!(
        inputs.observe::<Document>(&doc.reference()).await?,
        Some(doc.clone())
    );
    assert_eq!(inputs.versions().len(), 0);
    inputs.require::<Document>(&doc.reference()).await?;
    assert_eq!(inputs.versions()[0].revision, Some(doc.metadata.revision));
    assert!(inputs.current().await?);
    let changed = store
        .mutate(
            doc.metadata.uid,
            doc.metadata.revision,
            Mutation::Spec(Document("second".into())),
        )
        .await?
        .context("updated document")?;
    assert!(!inputs.current().await?);
    inputs.read::<Document>(&changed.reference()).await?;
    assert!(
        !inputs.current().await?,
        "reread must not erase a mixed snapshot"
    );
    let mut fresh = Inputs::new(&registry);
    fresh.observe_resources(Document::KIND).await?;
    assert!(fresh.current().await?);
    store
        .mutate(
            changed.metadata.uid,
            changed.metadata.revision,
            Mutation::Delete,
        )
        .await?;
    assert!(!fresh.current().await?);
    assert!(
        Inputs::new(&registry)
            .read::<Document>(&doc.reference())
            .await?
            .is_none()
    );
    Ok(())
}

#[tokio::test]
async fn typed_absence_and_invalid_dynamic_reads_remain_distinct() -> anyhow::Result<()> {
    let registry = Registry::default();
    let reference = ResourceRef {
        kind: Document::KIND.into(),
        uid: setpoint::ResourceId::new_v4(),
    };
    let mut inputs = Inputs::new(&registry);
    assert!(inputs.read::<Document>(&reference).await?.is_none());
    assert_eq!(inputs.versions()[0].revision, None);
    assert!(inputs.current().await?);
    assert!(inputs.observe_resources(Document::KIND).await.is_err());
    let wrong = ResourceRef {
        kind: "test/Other".into(),
        ..reference
    };
    assert!(inputs.read::<Document>(&wrong).await.is_err());
    Ok(())
}

//! Deterministic dependency races around real, bounded component execution.
use crate::{
    Invocation, InvocationStatus, ModuleInfo, ModuleSettings, Modules,
    invocation::{InvocationController, Loaded},
};
use anyhow::{Context, Result};
use serde_json::json;
use setpoint::{
    Action, Event, MemoryStore, Mutation, Reconciler, Resource, ResourceId, Schedule, Store,
    StoreError, Watch, async_trait,
};
use setpoint_module::Manifest;
use setpoint_module_protocol::{Description, Response, ResultData, SettingsContract};
use setpoint_wasm::Host;
use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

#[path = "../../extensions/wasm/tests/support/mod.rs"]
mod support;

struct ChangeOnSecondRead {
    inner: MemoryStore<ModuleSettings>,
    reads: AtomicUsize,
    read_failure: bool,
}
#[async_trait]
impl Store<ModuleSettings> for ChangeOnSecondRead {
    async fn get(&self, uid: ResourceId) -> Result<Option<Resource<ModuleSettings>>, StoreError> {
        let resource = self.inner.get(uid).await?;
        let second = self.reads.fetch_add(1, Ordering::SeqCst) == 1;
        if second && self.read_failure {
            return Err(StoreError::Poisoned);
        }
        if second && let Some(resource) = resource {
            let mut spec = resource.spec;
            spec.values = json!({"value":2});
            return self
                .inner
                .mutate(uid, resource.metadata.revision, Mutation::Spec(spec))
                .await;
        }
        Ok(resource)
    }
    async fn list(&self) -> Result<Vec<Resource<ModuleSettings>>, StoreError> {
        self.inner.list().await
    }
    async fn create(
        &self,
        spec: ModuleSettings,
        name: Option<String>,
    ) -> Result<Resource<ModuleSettings>, StoreError> {
        self.inner.create(spec, name).await
    }
    async fn mutate(
        &self,
        uid: ResourceId,
        revision: u64,
        mutation: Mutation<ModuleSettings>,
    ) -> Result<Option<Resource<ModuleSettings>>, StoreError> {
        self.inner.mutate(uid, revision, mutation).await
    }
    async fn watch(&self) -> Result<Watch, StoreError> {
        self.inner.watch().await
    }
    async fn emit(&self, event: Event) -> Result<(), StoreError> {
        self.inner.emit(event).await
    }
    async fn events(&self, uid: Option<ResourceId>) -> Result<Vec<Event>, StoreError> {
        self.inner.events(uid).await
    }
    async fn schedules(&self, controller: &str) -> Result<Vec<Schedule>, StoreError> {
        self.inner.schedules(controller).await
    }
    async fn save_schedule(&self, controller: &str, schedule: Schedule) -> Result<(), StoreError> {
        self.inner.save_schedule(controller, schedule).await
    }
    async fn clear_schedule(&self, controller: &str, uid: ResourceId) -> Result<(), StoreError> {
        self.inner.clear_schedule(controller, uid).await
    }
}

#[tokio::test]
async fn changed_or_unreadable_settings_discard_superseded_guest_outcomes() -> Result<()> {
    for (fail, read_failure) in [(false, false), (true, false), (false, true)] {
        let dir = tempfile::tempdir()?;
        let output = if fail {
            b"obsolete rejection".to_vec()
        } else {
            Response::encode(ResultData::Executed {
                output: b"obsolete output".to_vec(),
            })?
        };
        let path = support::component(dir.path(), "race", "", &output, fail)?;
        let mut manifest =
            Manifest::from_component("race".into(), "1.0.0".parse()?, &std::fs::read(&path)?);
        manifest.settings = Some(SettingsContract { format_version: 1 });
        let digest = manifest.component.sha256.clone();
        // The catalog shape is a fixture; the invoked success/failure is a real
        // WASM component. The store changes exactly at the post-call reread.
        let modules = Modules(Arc::new(BTreeMap::from([(
            "race".into(),
            Loaded {
                info: ModuleInfo {
                    alias: "race".into(),
                    manifest,
                },
                path,
                description: Some(Description {
                    title: "Race".into(),
                    description: "Race fixture".into(),
                    schema: json!({"type":"object"}),
                    groups: vec![],
                    template: json!({}),
                }),
            },
        )])));
        let settings = Arc::new(ChangeOnSecondRead {
            inner: MemoryStore::new()?,
            reads: AtomicUsize::new(0),
            read_failure,
        });
        let configured = settings
            .create(
                ModuleSettings {
                    module: "race".into(),
                    sha256: digest.clone(),
                    values: json!({"value":1}),
                },
                None,
            )
            .await?;
        let store = Arc::new(MemoryStore::<Invocation>::new()?);
        let resource = store
            .create(
                Invocation {
                    module: "race".into(),
                    sha256: digest,
                    input: vec![],
                    settings: Some(configured.reference()),
                },
                None,
            )
            .await?;
        let controller = InvocationController {
            host: Host::new().await?,
            modules,
            settings: settings.clone(),
        };
        assert_race_outcome(&controller, store, resource, &settings, configured).await?;
    }
    Ok(())
}

async fn assert_race_outcome(
    controller: &InvocationController,
    store: Arc<MemoryStore<Invocation>>,
    resource: Resource<Invocation>,
    settings: &ChangeOnSecondRead,
    configured: Resource<ModuleSettings>,
) -> Result<()> {
    let result = controller.reconcile(resource.clone(), store.clone()).await;
    let observed = store
        .get(resource.metadata.uid)
        .await?
        .context("resource retained")?;
    if settings.read_failure {
        assert!(matches!(
            result,
            Err(crate::Error::Server(setpoint_server::Error::Store(
                StoreError::Poisoned
            )))
        ));
        assert!(
            matches!(observed.status.data, InvocationStatus::Blocked { message } if message.contains("poisoned"))
        );
        assert_eq!(observed.status.observed_generation, 0);
        assert_eq!(store.events(None).await?.len(), 1);
    } else {
        assert_eq!(result?, Action::RequeueNow);
        assert_eq!(observed, resource);
        assert!(store.events(None).await?.is_empty());
        assert_eq!(
            settings
                .inner
                .get(configured.metadata.uid)
                .await?
                .context("updated settings")?
                .metadata
                .revision,
            2
        );
    }
    Ok(())
}

#[tokio::test]
async fn completed_byte_results_keep_the_documented_historical_semantics() -> Result<()> {
    let store = Arc::new(MemoryStore::<Invocation>::new()?);
    let mut resource = store
        .create(
            Invocation {
                module: "no-longer-installed".into(),
                sha256: "old digest".into(),
                input: vec![],
                settings: None,
            },
            None,
        )
        .await?;
    resource.status.observed_generation = resource.metadata.generation;
    resource.status.data = InvocationStatus::Ready {
        output: b"historical output".to_vec(),
        sha256: resource.spec.sha256.clone(),
        settings: None,
    };
    let resource = store
        .mutate(
            resource.metadata.uid,
            resource.metadata.revision,
            Mutation::Status(resource.status),
        )
        .await?
        .context("retained")?;
    let controller = InvocationController {
        host: Host::new().await?,
        modules: Modules::default(),
        settings: Arc::new(MemoryStore::new()?),
    };
    assert_eq!(
        controller
            .reconcile(resource.clone(), store.clone())
            .await?,
        Action::AwaitChange
    );
    assert_eq!(
        store
            .get(resource.metadata.uid)
            .await?
            .context("resource retained")?,
        resource
    );
    Ok(())
}

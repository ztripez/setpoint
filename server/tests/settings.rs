//! Settings discovery reads the same canonical stores as normal resource CRUD.
use anyhow::{Context, Result};
use axum::{
    Router,
    body::Body,
    http::{Request, StatusCode},
};
use http_body_util::BodyExt;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use setpoint::{
    CancellationToken, MemoryStore, Mutation, ResourceId, ResourceSpec, Store, async_trait,
};
use setpoint_server::{Error, Options, Registry, router};
use setpoint_settings::{
    EffectiveSettings, EffectiveSettingsResolver, ResolvedSetting, Selector, SettingSource,
    SettingsDefinition, SettingsField, SettingsGroup, SettingsScope,
};
use std::sync::Arc;
use tower::ServiceExt;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct Preferences {
    module: String,
    wait_seconds: u32,
    private_to_owner: String,
}
impl ResourceSpec for Preferences {
    const KIND: &'static str = "example/Preferences.v1";
    type Status = ();
}
struct Resolver {
    store: Arc<MemoryStore<Preferences>>,
    change_during_read: bool,
}
#[async_trait]
impl EffectiveSettingsResolver for Resolver {
    type Error = Error;
    async fn resolve(&self, uid: ResourceId) -> Result<EffectiveSettings, Error> {
        let mut value = self
            .store
            .get(uid)
            .await?
            .ok_or(setpoint::StoreError::NotFound(uid))?;
        if self.change_during_read {
            let mut spec = value.spec.clone();
            spec.module = "changed".into();
            value = self
                .store
                .mutate(uid, value.metadata.revision, Mutation::Spec(spec))
                .await?
                .ok_or(setpoint::StoreError::NotFound(uid))?;
        }
        Ok(EffectiveSettings {
            revision: value.metadata.revision,
            fields: vec![ResolvedSetting {
                path: "/wait_seconds".into(),
                value: json!(value.spec.wait_seconds),
                inherited: false,
                source: SettingSource {
                    label: "This integration".into(),
                    reference: Some(value.reference()),
                    revision: Some(value.metadata.revision),
                    settings: None,
                },
            }],
        })
    }
}
fn definition() -> SettingsDefinition {
    SettingsDefinition {
        format_version: 1,
        id: "example:preferences".into(),
        owner: "example".into(),
        title: "Search timing".into(),
        description: "How frequently to retry.".into(),
        scope: SettingsScope::Controller,
        kind: Preferences::KIND.into(),
        schema: schemars::schema_for!(Preferences).to_value(),
        groups: vec![SettingsGroup {
            id: "timing".into(),
            title: "Search timing".into(),
            description: String::new(),
            advanced: false,
            fields: vec![SettingsField {
                path: "/wait_seconds".into(),
                title: "Wait before retrying".into(),
                description: String::new(),
                unit: Some("seconds".into()),
                reference_kinds: None,
            }],
        }],
        template: json!({"module":"search"}),
        selectors: vec![Selector {
            path: "/module".into(),
            value: json!("search"),
        }],
    }
}
async fn setup(change_during_read: bool) -> Result<(Router, Arc<MemoryStore<Preferences>>)> {
    let store = Arc::new(MemoryStore::new()?);
    let mut registry = Registry::default();
    assert!(
        registry
            .register_settings(
                definition(),
                Resolver {
                    store: store.clone(),
                    change_during_read
                }
            )
            .is_err()
    );
    registry.register(store.clone(), "Owner preferences", |spec: Preferences| {
        if spec.wait_seconds == 0 {
            Err(Error::Invalid("wait must be positive".into()))
        } else {
            Ok(spec)
        }
    })?;
    registry.register_settings(
        definition(),
        Resolver {
            store: store.clone(),
            change_during_read,
        },
    )?;
    assert!(
        registry
            .register_settings(
                definition(),
                Resolver {
                    store: store.clone(),
                    change_during_read
                }
            )
            .is_err()
    );
    let app = router(
        registry,
        "127.0.0.1:3080".parse()?,
        Options::default(),
        CancellationToken::new(),
    )
    .await?;
    Ok((app, store))
}
async fn call(app: &Router, method: &str, uri: &str, body: Value) -> Result<(StatusCode, Value)> {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method(method)
                .uri(uri)
                .header("host", "127.0.0.1:3080")
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))?,
        )
        .await?;
    let status = response.status();
    let bytes = response.into_body().collect().await?.to_bytes();
    Ok((status, serde_json::from_slice(&bytes)?))
}

#[tokio::test]
async fn descriptions_select_resources_and_resolution_reports_canonical_snapshot() -> Result<()> {
    let (app, store) = setup(false).await?;
    let (status, discovered) = call(&app, "GET", "/api/v1/settings", Value::Null).await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(discovered, serde_json::to_value(vec![definition()])?);
    for (module, expected) in [
        ("search", StatusCode::OK),
        ("other", StatusCode::UNPROCESSABLE_ENTITY),
    ] {
        let saved = store
            .create(
                Preferences {
                    module: module.into(),
                    wait_seconds: 30,
                    private_to_owner: "unexposed".into(),
                },
                None,
            )
            .await?;
        let uri = format!(
            "/api/v1/settings/effective?definition=example:preferences&uid={}",
            saved.metadata.uid
        );
        let (status, result) = call(&app, "GET", &uri, Value::Null).await?;
        assert_eq!(status, expected);
        if status == StatusCode::OK {
            assert_eq!(result["revision"], saved.metadata.revision);
            assert_eq!(result["fields"][0]["value"], 30);
            assert_eq!(
                result["fields"][0]["source"]["reference"]["uid"],
                saved.metadata.uid.to_string()
            );
            assert!(result["fields"][0]["source"].get("settings").is_none());
        }
    }
    Ok(())
}

#[tokio::test]
async fn resource_admission_and_conflicts_are_unchanged_by_presentation() -> Result<()> {
    let (app, store) = setup(false).await?;
    let uri = format!("/api/v1/resources?kind={}", Preferences::KIND);
    let (status, created) = call(
        &app,
        "POST",
        &uri,
        json!({"spec":{"module":"search","wait_seconds":30,"private_to_owner":"retained"}}),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED);
    let uid: ResourceId = serde_json::from_value(created["metadata"]["uid"].clone())?;
    let update = format!("/api/v1/resources/{uid}?kind={}", Preferences::KIND);
    let mut spec = created["spec"].clone();
    spec["wait_seconds"] = json!(60);
    assert_eq!(
        call(
            &app,
            "PUT",
            &update,
            json!({"spec":spec,"expected_revision":1})
        )
        .await?
        .0,
        StatusCode::OK
    );
    assert_eq!(
        call(
            &app,
            "PUT",
            &update,
            json!({"spec":spec,"expected_revision":1})
        )
        .await?
        .0,
        StatusCode::CONFLICT
    );
    spec["wait_seconds"] = json!(0);
    assert_eq!(
        call(
            &app,
            "PUT",
            &update,
            json!({"spec":spec,"expected_revision":2})
        )
        .await?
        .0,
        StatusCode::UNPROCESSABLE_ENTITY
    );
    let saved = store.get(uid).await?.context("saved settings")?;
    assert_eq!(saved.spec.wait_seconds, 60);
    assert_eq!(saved.spec.private_to_owner, "retained");
    Ok(())
}

#[tokio::test]
async fn a_selector_change_during_resolution_is_a_conflict_not_misattributed_values() -> Result<()>
{
    let (app, store) = setup(true).await?;
    let saved = store
        .create(
            Preferences {
                module: "search".into(),
                wait_seconds: 30,
                private_to_owner: "unexposed".into(),
            },
            None,
        )
        .await?;
    let uri = format!(
        "/api/v1/settings/effective?definition=example:preferences&uid={}",
        saved.metadata.uid
    );
    let (status, result) = call(&app, "GET", &uri, Value::Null).await?;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(result["error"]["code"], "revision_conflict");
    Ok(())
}

//! REST operations delegate to registry admission and optimistic concurrency.

use axum::{
    Json, Router,
    extract::{
        DefaultBodyLimit, Path, Query, State,
        rejection::{JsonRejection, PathRejection, QueryRejection},
    },
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::get,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use setpoint::ResourceId;
use std::num::NonZeroU64;

use super::{ServerState, error::ApiError};
use crate::registry::{Kind, ResourceAccess};

type Input<T> = Result<Json<T>, JsonRejection>;
type Params<T> = Result<Query<T>, QueryRejection>;
type Id = Result<Path<ResourceId>, PathRejection>;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Selection {
    pub(super) kind: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Create {
    spec: Value,
    name: Option<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Update {
    spec: Value,
    expected_revision: NonZeroU64,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Delete {
    kind: String,
    expected_revision: NonZeroU64,
}

pub(super) fn routes() -> Router<ServerState> {
    Router::new()
        .route("/kinds", get(kinds))
        .route("/schema", get(schema))
        .route("/settings", get(settings))
        .route("/settings/effective", get(effective_settings))
        .route("/resources", get(list).post(create))
        .route("/resources/{uid}", get(read).put(update).delete(delete))
        .route("/events", get(super::events::subscribe))
        .route("/history", get(history))
        .layer(DefaultBodyLimit::max(1024 * 1024))
        .fallback(not_found)
}

pub(super) async fn not_found() -> ApiError {
    ApiError::new(
        StatusCode::NOT_FOUND,
        "not_found",
        "API endpoint does not exist",
    )
}

pub(super) fn resource<'a>(
    state: &'a ServerState,
    kind: &str,
) -> Result<&'a dyn ResourceAccess, ApiError> {
    if !state.registry.contains(kind) {
        return Err(ApiError::new(
            StatusCode::NOT_FOUND,
            "unknown_kind",
            format!("Unregistered resource kind: {kind}"),
        ));
    }
    Ok(state.registry.resource(kind)?)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SettingsQuery {
    definition: String,
    uid: ResourceId,
}

async fn settings(
    State(state): State<ServerState>,
) -> Json<Vec<setpoint_settings::SettingsDefinition>> {
    Json(state.registry.settings())
}

async fn effective_settings(
    State(state): State<ServerState>,
    query: Params<SettingsQuery>,
) -> Result<Json<setpoint_settings::EffectiveSettings>, ApiError> {
    let Query(query) = query.map_err(|error| ApiError::bad_request(error.body_text()))?;
    Ok(Json(
        state
            .registry
            .effective_settings(&query.definition, query.uid)
            .await?,
    ))
}

async fn kinds(State(state): State<ServerState>) -> Json<Vec<Kind>> {
    Json(state.registry.kinds())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HistoryQuery {
    kind: Option<String>,
    uid: Option<ResourceId>,
    level: Option<setpoint::EventLevel>,
    limit: Option<NonZeroU64>,
}

#[derive(Serialize)]
struct History {
    events: Vec<setpoint::Event>,
    truncated: bool,
}

async fn history(
    State(state): State<ServerState>,
    query: Params<HistoryQuery>,
) -> Result<Json<History>, ApiError> {
    let Query(query) = query.map_err(|error| ApiError::bad_request(error.body_text()))?;
    let limit = query.limit.map_or(100, NonZeroU64::get);
    if limit > 500 || (query.uid.is_some() && query.kind.is_none()) {
        return Err(ApiError::bad_request(
            "history requires limit 1..=500 and a kind when filtering by uid",
        ));
    }
    let mut events = Vec::new();
    if let Some(kind) = query.kind {
        events = resource(&state, &kind)?.events(query.uid).await?;
    } else {
        for kind in state.registry.kinds() {
            events.extend(resource(&state, kind.kind)?.events(None).await?);
        }
    }
    if let Some(level) = query.level {
        events.retain(|event| event.level == level);
    }
    // Cross-kind occurrence order, not an assertion of a global causal sequence.
    events.sort_by(|a, b| {
        b.timestamp
            .cmp(&a.timestamp)
            .then_with(|| b.uid.cmp(&a.uid))
    });
    let limit = usize::try_from(limit).map_err(|error| ApiError::bad_request(error.to_string()))?;
    let truncated = events.len() > limit;
    events.truncate(limit);
    Ok(Json(History { events, truncated }))
}
async fn schema(
    State(state): State<ServerState>,
    query: Params<Selection>,
) -> Result<Json<Value>, ApiError> {
    let Query(query) = query.map_err(|error| ApiError::bad_request(error.body_text()))?;
    Ok(Json(resource(&state, &query.kind)?.schema()))
}
async fn list(
    State(state): State<ServerState>,
    query: Params<Selection>,
) -> Result<Json<Value>, ApiError> {
    let Query(query) = query.map_err(|error| ApiError::bad_request(error.body_text()))?;
    Ok(Json(resource(&state, &query.kind)?.list().await?))
}
async fn read(
    State(state): State<ServerState>,
    uid: Id,
    query: Params<Selection>,
) -> Result<Json<Value>, ApiError> {
    let Path(uid) = uid.map_err(|error| ApiError::bad_request(error.body_text()))?;
    let Query(query) = query.map_err(|error| ApiError::bad_request(error.body_text()))?;
    Ok(Json(resource(&state, &query.kind)?.get(uid).await?))
}
async fn create(
    State(state): State<ServerState>,
    query: Params<Selection>,
    input: Input<Create>,
) -> Result<Response, ApiError> {
    let Query(query) = query.map_err(|error| ApiError::bad_request(error.body_text()))?;
    let Json(input) = input.map_err(|error| json_error(&error))?;
    let value = resource(&state, &query.kind)?
        .create(input.spec, input.name)
        .await?;
    Ok((StatusCode::CREATED, Json(value)).into_response())
}
async fn update(
    State(state): State<ServerState>,
    uid: Id,
    query: Params<Selection>,
    input: Input<Update>,
) -> Result<Json<Value>, ApiError> {
    let Path(uid) = uid.map_err(|error| ApiError::bad_request(error.body_text()))?;
    let Query(query) = query.map_err(|error| ApiError::bad_request(error.body_text()))?;
    let Json(input) = input.map_err(|error| json_error(&error))?;
    Ok(Json(
        resource(&state, &query.kind)?
            .update(uid, input.expected_revision.get(), input.spec)
            .await?,
    ))
}
async fn delete(
    State(state): State<ServerState>,
    uid: Id,
    query: Params<Delete>,
) -> Result<Response, ApiError> {
    let Path(uid) = uid.map_err(|error| ApiError::bad_request(error.body_text()))?;
    let Query(query) = query.map_err(|error| ApiError::bad_request(error.body_text()))?;
    let value = resource(&state, &query.kind)?
        .delete(uid, query.expected_revision.get())
        .await?;
    if value.is_null() {
        Ok(StatusCode::NO_CONTENT.into_response())
    } else {
        Ok((StatusCode::ACCEPTED, Json(value)).into_response())
    }
}
fn json_error(error: &JsonRejection) -> ApiError {
    ApiError::new(error.status(), "invalid_request", error.body_text())
}

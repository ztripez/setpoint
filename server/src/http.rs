// @locus component: setpoint.server

//! REST operations delegate to registry admission and optimistic concurrency.

use axum::{
    Json, Router,
    extract::{
        Path, Query, State,
        rejection::{JsonRejection, PathRejection, QueryRejection},
    },
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::get,
};
use serde::Deserialize;
use serde_json::Value;
use setpoint::ResourceId;
use std::num::NonZeroU64;

use super::{
    ServerState,
    error::{ApiError, resource},
};
use crate::history::{History, HistoryQuery};
use crate::registry::Kind;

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

pub(super) fn reserved_path(path: &str) -> bool {
    matches!(
        path,
        "/kinds" | "/schema" | "/resources" | "/events" | "/history"
    ) || path
        .strip_prefix("/resources/")
        .is_some_and(|tail| !tail.contains('/'))
}

pub(super) fn routes() -> Router<ServerState> {
    Router::new()
        .route("/kinds", get(kinds))
        .route("/schema", get(schema))
        .route("/resources", get(list).post(create))
        .route("/resources/{uid}", get(read).put(update).delete(delete))
        .route("/events", get(super::events::subscribe))
        .route("/history", get(history))
        .fallback(not_found)
}

pub(super) async fn not_found() -> ApiError {
    ApiError::new(
        StatusCode::NOT_FOUND,
        "not_found",
        "API endpoint does not exist",
    )
}

async fn kinds(State(state): State<ServerState>) -> Json<Vec<Kind>> {
    Json(state.registry.kinds())
}

async fn history(
    State(state): State<ServerState>,
    query: Params<HistoryQuery>,
) -> Result<Json<History>, ApiError> {
    let Query(query) = query.map_err(|error| ApiError::bad_request(error.body_text()))?;
    Ok(Json(crate::history::read(&state.registry, query).await?))
}
async fn schema(
    State(state): State<ServerState>,
    query: Params<Selection>,
) -> Result<Json<Value>, ApiError> {
    let Query(query) = query.map_err(|error| ApiError::bad_request(error.body_text()))?;
    Ok(Json(resource(&state.registry, &query.kind)?.schema()))
}
async fn list(
    State(state): State<ServerState>,
    query: Params<Selection>,
) -> Result<Json<Value>, ApiError> {
    let Query(query) = query.map_err(|error| ApiError::bad_request(error.body_text()))?;
    Ok(Json(resource(&state.registry, &query.kind)?.list().await?))
}
async fn read(
    State(state): State<ServerState>,
    uid: Id,
    query: Params<Selection>,
) -> Result<Json<Value>, ApiError> {
    let Path(uid) = uid.map_err(|error| ApiError::bad_request(error.body_text()))?;
    let Query(query) = query.map_err(|error| ApiError::bad_request(error.body_text()))?;
    Ok(Json(
        resource(&state.registry, &query.kind)?.get(uid).await?,
    ))
}
async fn create(
    State(state): State<ServerState>,
    query: Params<Selection>,
    input: Input<Create>,
) -> Result<Response, ApiError> {
    let Query(query) = query.map_err(|error| ApiError::bad_request(error.body_text()))?;
    let Json(input) = input.map_err(|error| json_error(&error))?;
    let value = resource(&state.registry, &query.kind)?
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
        resource(&state.registry, &query.kind)?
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
    let value = resource(&state.registry, &query.kind)?
        .delete(uid, query.expected_revision.get())
        .await?;
    if value.is_null() {
        Ok(StatusCode::NO_CONTENT.into_response())
    } else {
        Ok((StatusCode::ACCEPTED, Json(value)).into_response())
    }
}
pub(super) fn json_error(error: &JsonRejection) -> ApiError {
    ApiError::new(error.status(), "invalid_request", error.body_text())
}

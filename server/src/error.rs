// @locus component: setpoint.server

//! Structured transport errors without changing registry failure semantics.

use crate::registry::{Error, Registry, ResourceAccess};
use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde::Serialize;

pub(super) struct ApiError {
    pub(super) status: StatusCode,
    pub(super) code: &'static str,
    pub(super) message: String,
}

pub(super) fn resource<'a>(
    registry: &'a Registry,
    kind: &str,
) -> Result<&'a dyn ResourceAccess, ApiError> {
    if !registry.contains(kind) {
        return Err(ApiError::new(
            StatusCode::NOT_FOUND,
            "unknown_kind",
            format!("Unregistered resource kind: {kind}"),
        ));
    }
    Ok(registry.resource(kind)?)
}

impl ApiError {
    pub(super) fn new(status: StatusCode, code: &'static str, message: impl Into<String>) -> Self {
        Self {
            status,
            code,
            message: message.into(),
        }
    }
    pub(super) fn bad_request(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "invalid_request", message)
    }
}

impl From<Error> for ApiError {
    fn from(error: Error) -> Self {
        let (status, code) = match &error {
            Error::Invalid(_) | Error::Json(_) | Error::Store(setpoint::StoreError::Invalid(_)) => {
                (StatusCode::UNPROCESSABLE_ENTITY, "invalid_spec")
            }
            Error::Forbidden(_) => (StatusCode::FORBIDDEN, "forbidden"),
            Error::Store(setpoint::StoreError::NotFound(_)) => (StatusCode::NOT_FOUND, "not_found"),
            Error::Store(setpoint::StoreError::Conflict { .. }) => {
                (StatusCode::CONFLICT, "revision_conflict")
            }
            Error::Store(setpoint::StoreError::Deleting(_)) => (StatusCode::CONFLICT, "deleting"),
            _ => (StatusCode::INTERNAL_SERVER_ERROR, "server_error"),
        };
        Self::new(status, code, error.to_string())
    }
}

#[cfg(feature = "mcp")]
impl From<ApiError> for rmcp::ErrorData {
    fn from(error: ApiError) -> Self {
        let data = Some(serde_json::json!({"code": error.code}));
        match error.status {
            StatusCode::NOT_FOUND => Self::resource_not_found(error.message, data),
            StatusCode::INTERNAL_SERVER_ERROR => Self::internal_error(error.message, data),
            _ => Self::invalid_params(error.message, data),
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        #[derive(Serialize)]
        struct Detail {
            code: &'static str,
            message: String,
        }
        #[derive(Serialize)]
        struct Body {
            error: Detail,
        }
        (
            self.status,
            Json(Body {
                error: Detail {
                    code: self.code,
                    message: self.message,
                },
            }),
        )
            .into_response()
    }
}

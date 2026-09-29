//! Structured transport errors without changing registry failure semantics.

use crate::registry::Error;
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

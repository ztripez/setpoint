//! Browser-origin and Host checks for the local mutation API.

use super::error::ApiError;
use crate::registry::Error;
use axum::{
    extract::{Request, State},
    http::{StatusCode, Uri, header},
    middleware::Next,
    response::Response,
};
use std::net::{IpAddr, SocketAddr};

#[derive(Clone)]
pub(super) struct Policy {
    hosts: [String; 2],
    development_origin: Option<String>,
}
impl Policy {
    pub(super) fn new(
        address: SocketAddr,
        development_origin: Option<String>,
    ) -> Result<Self, Error> {
        if !address.ip().is_loopback() {
            return Err(Error::Invalid(
                "HTTP server currently requires a loopback listener".into(),
            ));
        }
        if let Some(origin) = &development_origin {
            let uri: Uri = origin
                .parse()
                .map_err(|error| Error::Invalid(format!("invalid development origin: {error}")))?;
            let authority = uri
                .authority()
                .ok_or_else(|| Error::Invalid("development origin requires an authority".into()))?;
            let host = authority.host().trim_matches(['[', ']']);
            let loopback =
                host == "localhost" || host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback());
            if uri.scheme_str() != Some("http")
                || !loopback
                || authority.as_str().contains('@')
                || uri
                    .path_and_query()
                    .is_some_and(|path| path.as_str() != "/")
                || origin.ends_with('/')
            {
                return Err(Error::Invalid("development origin must be an exact HTTP loopback origin without a trailing slash".into()));
            }
        }
        Ok(Self {
            hosts: [address.to_string(), format!("localhost:{}", address.port())],
            development_origin,
        })
    }
}

pub(super) async fn check(
    State(policy): State<Policy>,
    request: Request,
    next: Next,
) -> Result<Response, ApiError> {
    let host_count = request.headers().get_all(header::HOST).iter().count();
    let origin_count = request.headers().get_all(header::ORIGIN).iter().count();
    let host = request
        .headers()
        .get(header::HOST)
        .and_then(|value| value.to_str().ok());
    if host_count != 1
        || !host.is_some_and(|host| policy.hosts.iter().any(|allowed| allowed == host))
    {
        return Err(ApiError::new(
            StatusCode::FORBIDDEN,
            "invalid_host",
            "Unrecognized server Host",
        ));
    }
    if origin_count > 1 {
        return Err(ApiError::bad_request(
            "multiple Origin headers are not allowed",
        ));
    }
    if let Some(origin) = request.headers().get(header::ORIGIN) {
        let permitted = origin.to_str().is_ok_and(|origin| {
            policy
                .hosts
                .iter()
                .any(|host| origin == format!("http://{host}"))
                || policy.development_origin.as_deref() == Some(origin)
        });
        if !permitted {
            return Err(ApiError::new(
                StatusCode::FORBIDDEN,
                "invalid_origin",
                "Browser origin is not allowed",
            ));
        }
    } else if request
        .headers()
        .get("sec-fetch-site")
        .is_some_and(|value| value == "cross-site")
    {
        return Err(ApiError::new(
            StatusCode::FORBIDDEN,
            "invalid_origin",
            "Cross-site browser requests are not allowed",
        ));
    }
    let mut response = next.run(request).await;
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        axum::http::HeaderValue::from_static("no-store"),
    );
    response.headers_mut().insert(
        header::X_CONTENT_TYPE_OPTIONS,
        axum::http::HeaderValue::from_static("nosniff"),
    );
    Ok(response)
}

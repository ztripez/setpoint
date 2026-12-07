// @locus component: setpoint.server

//! Native MCP resource reads over the registered Setpoint resource kinds.

use axum::{extract::Query, http::Uri};
use rmcp::{
    ErrorData,
    model::{ListResourceTemplatesResult, ReadResourceResult, ResourceContents, ResourceTemplate},
};
use setpoint::ResourceId;

use crate::{
    Registry,
    error::{ApiError, resource},
    http::Selection,
};

const PREFIX: &str = "setpoint://resources";
const JSON: &str = "application/json";

pub(super) fn templates(registry: &Registry) -> ListResourceTemplatesResult {
    let templates = registry
        .kinds()
        .into_iter()
        .filter(|kind| registry.mcp_resources.contains(kind.kind))
        .map(|kind| {
            let query = form_urlencoded::Serializer::new(String::new())
                .append_pair("kind", kind.kind)
                .finish();
            ResourceTemplate::new(format!("{PREFIX}/{{uid}}?{query}"), kind.kind)
                .with_description(kind.description)
                .with_mime_type(JSON)
        })
        .collect();
    ListResourceTemplatesResult::with_all_items(templates)
}

pub(super) async fn read(
    registry: &Registry,
    requested: String,
) -> Result<ReadResourceResult, ErrorData> {
    let uri: Uri = requested.parse().map_err(|_| invalid_uri())?;
    if uri.scheme_str() != Some("setpoint")
        || uri
            .authority()
            .is_none_or(|value| value.as_str() != "resources")
    {
        return Err(invalid_uri());
    }
    let uid: ResourceId = uri
        .path()
        .strip_prefix('/')
        .ok_or_else(invalid_uri)?
        .parse()
        .map_err(|_| invalid_uri())?;
    let Query(selection) = Query::<Selection>::try_from_uri(&uri).map_err(|_| invalid_uri())?;
    if !registry.mcp_resources.contains(selection.kind.as_str()) {
        return Err(ErrorData::resource_not_found(
            "Resource kind is unavailable for native MCP reads",
            None,
        ));
    }
    let reader = resource(registry, &selection.kind).map_err(ErrorData::from)?;
    let value = reader
        .get(uid)
        .await
        .map_err(ApiError::from)
        .map_err(ErrorData::from)?;
    Ok(ReadResourceResult::new(vec![
        ResourceContents::text(value.to_string(), requested).with_mime_type(JSON),
    ]))
}

fn invalid_uri() -> ErrorData {
    ErrorData::invalid_params(
        "Expected a Setpoint resource URI from resources/templates/list",
        None,
    )
}

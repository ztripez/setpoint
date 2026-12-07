// @locus component: setpoint.server

//! Shared bounded history reads over the registry's authoritative event stores.

use crate::{Registry, error::ApiError};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use setpoint::{Event, EventLevel, ResourceId};
use std::num::NonZeroU64;

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct HistoryQuery {
    pub(super) kind: Option<String>,
    pub(super) uid: Option<ResourceId>,
    pub(super) level: Option<EventLevel>,
    pub(super) limit: Option<NonZeroU64>,
}

#[derive(Serialize)]
pub(super) struct History {
    pub(super) events: Vec<Event>,
    pub(super) truncated: bool,
}

pub(super) async fn read(registry: &Registry, query: HistoryQuery) -> Result<History, ApiError> {
    let limit = query.limit.map_or(100, NonZeroU64::get);
    if limit > 500 || (query.uid.is_some() && query.kind.is_none()) {
        return Err(ApiError::bad_request(
            "history requires limit 1..=500 and a kind when filtering by uid",
        ));
    }
    let mut events = Vec::new();
    if let Some(kind) = query.kind {
        events = crate::error::resource(registry, &kind)?
            .events(query.uid)
            .await?;
    } else {
        for kind in registry.kinds() {
            events.extend(
                crate::error::resource(registry, kind.kind)?
                    .events(None)
                    .await?,
            );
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
    Ok(History { events, truncated })
}

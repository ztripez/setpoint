// @locus component: setpoint.server

//! Loss-aware SSE invalidations; resource reads remain authoritative.
use crate::{ServerState, error::ApiError};
use axum::{
    extract::{Query, State, rejection::QueryRejection},
    response::{
        IntoResponse,
        sse::{Event, KeepAlive, Sse},
    },
};
use futures::{StreamExt, stream::SelectAll};
use serde::{Deserialize, Serialize};
use setpoint::{ResourceId, WatchEvent};
use std::{convert::Infallible, time::Duration};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Selection {
    kind: Option<String>,
}
#[derive(Serialize)]
struct Invalidation {
    kind: &'static str,
    uid: Option<ResourceId>,
}

pub(crate) async fn subscribe(
    State(state): State<ServerState>,
    query: Result<Query<Selection>, QueryRejection>,
) -> Result<impl IntoResponse, ApiError> {
    let Query(selection) = query.map_err(|error| ApiError::bad_request(error.body_text()))?;
    if let Some(kind) = &selection.kind {
        crate::error::resource(&state.registry, kind)?;
    }
    let mut watches = SelectAll::new();
    for kind in state.registry.kinds().into_iter().filter(|kind| {
        selection
            .kind
            .as_deref()
            .is_none_or(|selected| selected == kind.kind)
    }) {
        let kind = kind.kind;
        // Install all watchers before sending the initial resync/list hint.
        let mut watch = crate::error::resource(&state.registry, kind)?
            .watch()
            .await?;
        watches.push(
            async_stream::stream! {
                while let Some(event) = watch.next().await { yield (kind, event); }
                // SelectAll otherwise drops an ended watch silently while other kinds remain live.
                yield (kind, Err(setpoint::StoreError::Invalid("resource watch ended".into())));
            }
            .boxed(),
        );
    }
    let stream = async_stream::stream! {
        yield Ok::<_, Infallible>(Event::default().event("resync").data("{}"));
        loop {
            if watches.is_empty() { state.shutdown.cancelled().await; break; }
            let next = tokio::select! {
                () = state.shutdown.cancelled() => break,
                next = watches.next() => next,
            };
            let Some((kind, event)) = next else { break };
            match event {
                Ok(event) => {
                    let (name, uid) = match event {
                        WatchEvent::Added(reference) | WatchEvent::Modified(reference) | WatchEvent::Deleted(reference) => ("invalidate", Some(reference.uid)),
                        WatchEvent::Resync => ("resync", None),
                    };
                    match Event::default().event(name).json_data(Invalidation { kind, uid }) {
                        Ok(event) => yield Ok(event),
                        Err(error) => { yield Ok(Event::default().event("server-error").data(error.to_string())); break; }
                    }
                }
                Err(error) => {
                    yield Ok(Event::default().event("server-error").data(error.to_string()));
                    break;
                }
            }
        }
    };
    Ok(Sse::new(stream).keep_alive(KeepAlive::new().interval(Duration::from_secs(15))))
}

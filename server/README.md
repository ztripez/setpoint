# Shared Setpoint REST/SSE server

`setpoint-server` provides typed resource registration, asynchronous admission,
REST operations, SSE invalidations, local browser protection, static frontend
hosting, and coordinated HTTP/runtime shutdown. ARR and `setpoint-daemon` both use
this implementation. It has no WASM dependency and does not choose an application's
database location or resource kinds. The Setpoint kernel stays independent of HTTP.

## Registration and hosting

Create a `Registry` and call `register(store, description, admission)` for each
canonical resource spec. The spec needs `JsonSchema`; status does not. Each entry
holds the original typed store, with no parallel resource representation or second
storage connection. `store::<Spec, StoreType>()` recovers that same handle for
controller wiring. `resource(kind)` exposes the same admitted operations to CLI
clients. An unknown kind never opens a fallback store.

Admission implements `Admission<Spec>::prepare`, which can asynchronously validate
and normalize desired state before any mutation. Synchronous `Fn(Spec) ->
Result<Spec, Error>` policies also implement the trait. Policies own domain rules;
they must not write resources or acquire external outputs. JSON decoding rejects
unknown fields, including nested ignored fields. Descriptions come from registration
and JSON schemas derive from the canonical Rust spec type.

`router(registry, address, options, shutdown).await` builds the API. The options are:

* `ui_directory`: an optional built frontend directory containing `index.html`.
  Static files and SPA routes are served on the API's origin. Missing UI files fail
  startup; an unknown `/api` route always remains a JSON 404, never SPA HTML.
* `development_origin`: one exact additional HTTP loopback origin without
  credentials, path, query, or trailing slash. This supports a development proxy;
  it does not enable CORS.
* `api_routes`: application-specific routes mounted under `/api/v1`, with the same
  Host/origin policy. Do not overlap built-in paths. The WASM daemon uses this for
  its module catalog; module installation is not part of the shared transport.

Pass the resulting router and the same shutdown token to
`serve(listener, router, shutdown, |token| run_application(token)).await`. The
application owns controller composition. Successful completion of a catalog-only
runtime keeps HTTP available until cancellation. Runtime/HTTP failure cancels the
peer and is returned. Shutdown closes SSE and drains active work for at most ten
seconds; a drain timeout is an error. Already-started blocking work can outlive a
dropped future, so the embedding host owns process termination. This library does
not acquire a database lock or establish distributed controller ownership.

## REST contract

Resources serialize directly as canonical Setpoint envelopes: `metadata`, `spec`,
and `status`. Use URL-encoded kind strings. Collection responses are arrays unless
specified otherwise below.

| Method and path | Request / response |
| --- | --- |
| `GET /healthz` | `{"status":"ok"}` while serving |
| `GET /api/v1/kinds` | Array of `{ "kind": "…", "description": "…" }` |
| `GET /api/v1/schema?kind=…` | Canonical desired-spec JSON Schema |
| `GET /api/v1/resources?kind=…` | Current resource envelopes for a kind |
| `POST /api/v1/resources?kind=…` | Admit `{ "spec": …, "name": "optional label" }`; 201 with created resource |
| `GET /api/v1/resources/{uid}?kind=…` | Current resource; 404 if absent |
| `PUT /api/v1/resources/{uid}?kind=…` | Admit `{ "spec": …, "expected_revision": 4 }`; complete desired-spec replacement |
| `DELETE /api/v1/resources/{uid}?kind=…&expected_revision=4` | 204 if removed; 202 with resource if finalizers retain it |
| `GET /api/v1/history[?kind=…&uid=…&level=…&limit=…]` | `{ "events": […], "truncated": false }`, newest first |
| `GET /api/v1/events[?kind=…]` | SSE invalidations for all registered kinds or the selected kind |

Clients cannot write observations or finalizers. `name` on create is the only
caller-owned metadata input. Updates replace the full desired spec and require a
positive expected revision. Every mutation checks that revision, including no-ops.
A 409 requires rereading current state and resolving the conflict before an explicit
retry. Equal specs leave generation/revision unchanged. Compare
`status.observed_generation` with `metadata.generation` before treating observations
as current. Status and finalizers remain controller-owned, and activity survives
physical resource deletion.

History supports an optional exact kind, subject uid (requiring kind),
`level=Normal|Warning`, and limit 1–500 (default 100). Filters precede truncation.
Ordering is descending timestamp, then event UUID for stable ties. This is not a
cross-kind causal sequence or atomic snapshot. Resource lists and underlying event
reads remain unpaginated; a bounded history response does not promise bounded
storage-read cost or event retention. There is no HTTP event-writing endpoint.

Errors have `{ "error": { "code": "…", "message": "…" } }`. Codes are
`invalid_request` (400 malformed queries), `invalid_spec` (422 admission/decoding),
`unknown_kind`/`not_found` (404), `revision_conflict`/`deleting` (409),
`invalid_host`/`invalid_origin` (403), and `server_error` (500). JSON body failures
retain Axum's status, including 413 above 1 MiB and 415 for unsupported content type.
Unsupported methods return 405. Branch on status/code, not diagnostic prose.

## SSE synchronization

Subscribe before reading the initial snapshot. The server installs all watches
before sending initial `event: resync` with `{}`. Individual stores may also emit
initial resyncs, so clients tolerate repeated refresh requests.

* `invalidate` carries `{ "kind": "…", "uid": "…" }`: reread the resource or
  collection. A resource 404 means it was deleted.
* `resync` carries `{}` or `{ "kind": "…", "uid": null }`: reload the affected
  snapshot. Watch lag and SQLite changes through another connection cause resync.
* `server-error` carries a diagnostic string and closes the stream when a watch
  fails or unexpectedly ends.

Notifications are lossy hints, not resource payloads or a replayable activity log.
There are no event IDs or `Last-Event-ID` replay. Every reconnect requires a fresh
snapshot. Serialize/coalesce refreshes and preserve invalidations received during a
snapshot by scheduling another read. Keep the last successful data visibly stale
on disconnection. Keepalive comments arrive every 15 seconds. Standalone activity
appends do not publish resource notifications, so activity views also need polling.

## Local browser policy

Only loopback listener addresses are accepted. Each request needs one Host matching
the bound address or `localhost` on the same port. Browser Origin must match either
of these or the configured development origin. Duplicate Host/Origin headers are
rejected; cross-site requests without an allowed Origin are rejected. Responses
include `Cache-Control: no-store` and `X-Content-Type-Options: nosniff`.

There is no authentication, TLS, general CORS, or public binding. Local processes
are trusted. Application extension routes use the same policy as built-in routes.

## Verification

```sh
cargo test --locked -p setpoint-server
```

The former ARR transport tests live here and cover discovery/schema shape, error
envelopes, revision conflicts, deletion/finalizers, admission, body limits, history
filtering/ordering/truncation, SQLite cross-connection SSE, and SPA/API routing.
Memory-store tests cover watch lag. Hosting tests exercise async normalization,
shared typed store identity, development origins, extension protection, catalog-only
hosting, peer failure, and bounded shutdown. ARR retains domain/CLI tests and live
browser tests that exercise this shared server through its application composition.

## Settings contributions

Register the canonical store and admission first, then call
`Registry::register_settings(definition, resolver)`. The server exposes installed
contributions at `GET /api/v1/settings` and owner-resolved values at
`GET /api/v1/settings/effective?definition=<id>&uid=<uuid>`. Registration validates
the description and rejects duplicate ids or unknown kinds. Effective reads
check the description's resource selectors and reject a changed subject revision
with the normal 409 conflict response. The resolver supplies domain-specific
semantics; the transport never merges defaults.

Settings saves continue through `/resources`: schema discovery and description
registration do not bypass semantic admission, revision checks, deletion rules,
or controller ownership of status. See `extensions/settings/README.md` for the
version-one description contract and its bounded local-reference policy.

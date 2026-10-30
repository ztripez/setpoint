# Settings descriptions

`setpoint-settings` describes how an owner wants an existing resource spec to be
edited. It is an optional extension, outside the control-plane kernel. It does not
create a new settings database, change resource admission, draw UI, or define a
universal inheritance/merge algorithm.

A version-one `SettingsDefinition` includes:

- A stable id, owner, resource kind, scope and human-facing explanation.
- The **complete canonical desired-spec JSON Schema**. Native owners generate it
  from their existing Rust type; settings-aware WASM packages return it from the
  exact executable component used for validation and execution.
- Ordered task groups referencing schema fields with RFC 6901 pointers, labels,
  explanations, optional units and eligible kinds for a resource picker. An
  absent kind list permits any kind; an empty list permits none.
- An owner-authored initial spec template. This may omit user-required fields.
- Optional exact-value selectors for contributions sharing one resource kind.
  Every selector must be present in the initial template.

Presentation metadata does not repeat types or constraints. A client edits the
**complete current spec**, preserving fields not exposed by the description, and
uses existing resource CRUD with its expected revision. Field units are display
hints, not an implicit unit conversion. Unsupported versions must not be rendered
as editable forms. Credential values do not belong in public templates or
resolved provenance; controllers should use references to protected secrets.

`SettingsDefinition::validate` rejects duplicate identities/paths, absent schema
fields, malformed pointers, external/dynamic/recursive references or schema resource ids, unsupported
versions and invalid schemas. It accepts local JSON Pointer refs, limits a
contribution to 256 KiB, schema expansion to 16384 nodes, and schema/ref nesting to
32 levels. The host compiles schemas offline. `validate_spec` enforces the complete
schema, including formats, without replacing the owner's semantic admission.
`validate_template` permits missing required input in authored object seeds while
checking supplied values against the other structural constraints. Fully valid
templates retain their original schema semantics. Partial templates using
`oneOf`, `not`, `if` or `contains` must instead provide a fully valid authored
template; removing requirements there can change branch selection or match counts. It removes
`required` only in a validation copy's schema nodes, preserving literal data and
the complete admission schema. This also supports edit-only entity descriptions
whose creation context is unavailable. Clients must only offer creation when all
required inputs are authored or exposed for operator entry. Package installation
never invents a value for a required field.
A reusable collection is presented at its field pointer, rather than by unstable
per-index field pointers. Nested object pointers and escaped property names are
supported.

`EffectiveSettingsResolver` belongs to the owning controller and reads canonical
stores. It returns the exact subject revision, effective values and public
provenance. A source can include its resource reference, revision, and safe desired
fields. `inherited` records an owner-defined fallback or reference rule, never an
automatic global/domain/entity merge. Controllers and resolvers should call the
same resolution helper. Consumers must reject stale effective responses rather
than compute a competing value in the browser.

Disable default features to use only the serde wire descriptions in a WASM guest.
The default `validation` feature adds host-side schema validation, resource
references and the async resolver interface.

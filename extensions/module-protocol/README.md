# Settings protocol v1

An optional `settings: {"format_version": 1}` entry in a module manifest opts the
component into this protocol. Packages without it retain the existing byte-input /
byte-output transformation contract. This protocol uses UTF-8 JSON inside the same
pure `run(list<u8>) -> result<list<u8>, string>` ABI; no host imports are introduced.

Each request is `{ "format_version": 1, "operation": { "type": ... } }`:

| Operation | Fields | Success result type |
| --- | --- | --- |
| `describe` | none | `description`, with a `description` object |
| `validate` | complete `settings` object | `validated` |
| `execute` | complete `settings`, raw-byte `input` | `executed`, with raw-byte `output` |

Responses are `{ "format_version": 1, "result": { "type": ... } }`. Guest failures
use the ABI's error result. Unknown versions, unknown fields, wrong response kinds,
and malformed payloads fail visibly. Validation accepts or rejects; it does not
silently normalize or replace desired values.

Descriptions contain a canonical JSON Schema, task groups and field presentation,
a title/explanation, and an owner-authored partial initial template. Required
operator-supplied values can be absent from that template; complete structural and
semantic validation occurs before a settings resource is saved. Description paths are
relative to the settings object. The daemon embeds the schema under the complete
resource's `values` field and rebases local schema references through the shared
settings schema walker. Labels never declare a second field type.

The executable digest is the authority: description and validation calls run the
same pinned bytes later used for execution. Descriptors are not trusted sidecar
files that can drift from a binary. All calls retain the host's fuel, memory,
concurrency, and 64 KiB encoded payload bounds. Configured inputs must fit after
adding their settings and protocol framing; no truncation is performed.

Partial templates follow the [settings description contract](../settings/README.md).
Required fields may be absent, but supplied values must still satisfy their types,
ranges, and other constraints. Partial seeds using `oneOf`, `not`, `if`, or
`contains` are rejected rather than guessing which branch the operator will choose;
a fully valid authored seed can still use those constructs. Complete CRUD
validation always uses the original schema.

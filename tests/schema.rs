//! Optional schema support composes with application-owned desired state.
#![cfg(feature = "schema")]

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use setpoint::{ResourceRef, ResourceSpec};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
struct Dependency {
    target: ResourceRef,
}
impl ResourceSpec for Dependency {
    const KIND: &'static str = "test/Dependency.v1";
    type Status = ();
}

#[test]
fn application_spec_uses_canonical_reference_schema() {
    let schema = schemars::schema_for!(Dependency).to_value();
    assert_eq!(
        schema["properties"]["target"]["$ref"],
        "#/$defs/ResourceRef"
    );
    let reference = &schema["$defs"]["ResourceRef"];
    assert_eq!(reference["properties"]["kind"]["type"], "string");
    assert_eq!(reference["properties"]["uid"]["format"], "uuid");
    assert_eq!(reference["required"], serde_json::json!(["kind", "uid"]));
}

//! Description acceptance tests prove bounded local references and canonical fields.
use serde_json::json;
use setpoint_settings::{
    Selector, SettingsDefinition, SettingsField, SettingsGroup, SettingsScope, validate_spec,
};

fn definition() -> SettingsDefinition {
    SettingsDefinition {
        format_version: 1,
        id: "example:settings".into(),
        owner: "example".into(),
        title: "Search preferences".into(),
        description: "Choose how quickly to retry a search.".into(),
        scope: SettingsScope::Controller,
        kind: "example/Settings.v1".into(),
        schema: json!({
            "type":"object", "additionalProperties":false,
            "required":["module","preferences"],
            "properties":{
                "module":{"type":"string","const":"search"},
                "preferences":{"$ref":"#/$defs/Preferences"}
            },
            "$defs":{"Preferences":{
                "type":"object", "required":["wait_seconds"], "additionalProperties":false,
                "properties":{"wait_seconds":{"type":"integer","minimum":1,"maximum":600}}
            }}
        }),
        groups: vec![SettingsGroup {
            id: "timing".into(),
            title: "Search timing".into(),
            description: "Leave time for more results.".into(),
            advanced: false,
            fields: vec![SettingsField {
                path: "/preferences/wait_seconds".into(),
                title: "Wait before retrying".into(),
                description: "A longer wait makes fewer requests.".into(),
                unit: Some("seconds".into()),
                reference_kinds: None,
            }],
        }],
        template: json!({"module":"search"}),
        selectors: vec![Selector {
            path: "/module".into(),
            value: json!("search"),
        }],
    }
}

#[test]
fn nested_fields_use_the_canonical_schema_and_templates_can_be_partial() {
    let settings = definition();
    settings.validate().unwrap();
    assert!(settings.matches(&json!({"module":"search","preferences":{"wait_seconds":30}})));
    assert!(!settings.matches(&json!({"module":"other"})));
    validate_spec(
        &settings.schema,
        &json!({"module":"search","preferences":{"wait_seconds":30}}),
    )
    .unwrap();
    for invalid in [
        json!({"module":"search"}),
        json!({"module":"search","preferences":{"wait_seconds":0}}),
        json!({"module":"search","preferences":{"wait_seconds":"30"}}),
        json!({"module":"other","preferences":{"wait_seconds":30}}),
        json!({"module":"search","preferences":{"wait_seconds":30,"extra":1}}),
    ] {
        assert!(
            validate_spec(&settings.schema, &invalid).is_err(),
            "{invalid}"
        );
    }
}

#[test]
fn reject_unsupported_versions_duplicate_ids_and_unknown_field_paths() {
    let original = definition();
    let mut invalid = original.clone();
    invalid.format_version = 2;
    assert!(invalid.validate().is_err());
    invalid = original.clone();
    invalid.groups.push(invalid.groups[0].clone());
    assert!(invalid.validate().is_err());
    invalid = original.clone();
    invalid.groups[0].fields[0].path = "/preferences/imaginary".into();
    assert!(invalid.validate().is_err());
    invalid = original.clone();
    invalid.groups[0].fields[0].path = "preferences/wait_seconds".into();
    assert!(invalid.validate().is_err());
    invalid = original.clone();
    invalid.template = json!({"module":"other"});
    assert!(invalid.validate().is_err());
    invalid = original;
    invalid.groups[0].fields[0].reference_kinds =
        Some(vec!["duplicate".into(), "duplicate".into()]);
    assert!(invalid.validate().is_err());
}

#[test]
fn rejects_external_missing_recursive_and_excessive_schema_references() {
    for reference in [
        "https://example.com/schema",
        "file:///etc/passwd",
        "#/$defs/missing",
        "#",
    ] {
        let mut settings = definition();
        settings.schema["$defs"]["Preferences"] = json!({"$ref":reference});
        assert!(settings.validate().is_err(), "{reference}");
    }
    let mut settings = definition();
    settings.schema["properties"]["preferences"] = json!({"$dynamicRef":"#node"});
    assert!(settings.validate().is_err());
    settings = definition();
    settings.schema["properties"]["preferences"] =
        json!({"type":"object","properties":{"bogus":{"type":"not-a-json-type"}}});
    assert!(settings.validate().is_err());
}

#[test]
fn rfc6901_escaped_property_names_are_supported() {
    let mut settings = definition();
    settings.schema["properties"]["a/b~c"] = json!({"type":"string"});
    settings.groups[0].fields[0].path = "/a~1b~0c".into();
    settings.validate().unwrap();
    settings.groups[0].fields[0].path = "/a~2b".into();
    assert!(settings.validate().is_err());
}

#[test]
fn schema_like_keys_in_literal_data_and_property_names_are_not_references() {
    let mut settings = definition();
    settings.schema["properties"]["literal"] = json!({
        "type":"object", "properties":{"$ref":{"type":"string"}},
        "default":{"$ref":"https://example.com/literal"}
    });
    settings.groups[0].fields[0].path = "/literal/$ref".into();
    settings.validate().unwrap();
    settings.schema["properties"]["literal"]["$id"] = json!("https://example.com/another-root");
    assert!(settings.validate().is_err());
}

#[test]
fn relocating_refs_preserves_literal_annotation_data_and_property_names() {
    let mut schema = json!({
        "type":"object",
        "properties":{
            "value":{"$ref":"#/$defs/Value"},
            "$ref":{"type":"string"}
        },
        "$defs":{"Value":{"type":"object","default":{"$ref":"literal"},"const":{"$ref":"literal"}}},
        "examples":[{"$ref":"example"}]
    });
    let original = schema.clone();
    setpoint_settings::relocate_schema_refs(&mut schema, "/properties/values").unwrap();
    assert_eq!(
        schema["properties"]["value"]["$ref"],
        "#/properties/values/$defs/Value"
    );
    assert_eq!(schema["properties"]["$ref"], original["properties"]["$ref"]);
    assert_eq!(schema["$defs"], original["$defs"]);
    assert_eq!(schema["examples"], original["examples"]);
    let wrapped = json!({"type":"object","properties":{"values":schema}});
    validate_spec(
        &wrapped,
        &json!({"values":{"value":{"$ref":"literal"},"$ref":"data"}}),
    )
    .unwrap();
}

#[test]
fn an_empty_reference_kind_list_explicitly_permits_no_kinds() {
    let mut settings = definition();
    settings.groups[0].fields[0].reference_kinds = Some(vec![]);
    settings.validate().unwrap();
}

#[test]
fn partial_templates_omit_required_fields_but_never_bypass_supplied_value_constraints() {
    let settings = definition();
    setpoint_settings::validate_template(
        &settings.schema,
        &json!({"module":"search","preferences":{}}),
    )
    .unwrap();
    assert!(
        validate_spec(
            &settings.schema,
            &json!({"module":"search","preferences":{}})
        )
        .is_err()
    );
    for template in [
        json!({"module":42}),
        json!({"module":"other"}),
        json!({"preferences":{"wait_seconds":0}}),
        json!({"preferences":{"unrecognized":true}}),
        json!([]),
    ] {
        assert!(
            setpoint_settings::validate_template(&settings.schema, &template).is_err(),
            "{template}"
        );
    }
    let schema = json!({"type":"object","properties":{"literal":{"type":"object","const":{"required":["keep-me"]},"default":{"required":["keep-me"]}}}});
    setpoint_settings::validate_template(&schema, &json!({"literal":{"required":["keep-me"]}}))
        .unwrap();
    assert!(setpoint_settings::validate_template(&schema, &json!({"literal":{}})).is_err());
}

#[test]
fn valid_templates_keep_conditional_semantics_and_ambiguous_partial_templates_fail_explicitly() {
    let exclusive = json!({"type":"object","properties":{"a":{"type":"string"},"b":{"type":"string"}},"oneOf":[{"required":["a"]},{"required":["b"]}]});
    setpoint_settings::validate_template(&exclusive, &json!({"a":"valid"})).unwrap();
    let failure = setpoint_settings::validate_template(&exclusive, &json!({})).unwrap_err();
    assert!(
        failure
            .to_string()
            .contains("fully valid authored template")
    );
    let negated = json!({"type":"object","properties":{"excluded":{"type":"string"}},"not":{"required":["excluded"]}});
    setpoint_settings::validate_template(&negated, &json!({})).unwrap();
    assert!(setpoint_settings::validate_template(&negated, &json!({"excluded":"no"})).is_err());
    let conditional = json!({"type":"object","properties":{"mode":{"type":"boolean"},"value":{"type":"integer"}},"if":{"required":["mode"]},"then":{"properties":{"value":{"const":1}}},"else":{"properties":{"value":{"const":2}}}});
    setpoint_settings::validate_template(&conditional, &json!({"value":2})).unwrap();
    assert!(setpoint_settings::validate_template(&conditional, &json!({"value":1})).is_err());
}

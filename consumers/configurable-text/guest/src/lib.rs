//! A genuinely configurable pure WASM package, independent of media domains.
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::json;
use setpoint_module_protocol::{Description, Operation, Request, Response, ResultData};
use setpoint_settings::{SettingsField, SettingsGroup};

#[expect(
    unsafe_code,
    reason = "wit-bindgen owns the generated canonical ABI exports"
)]
mod bindings {
    wit_bindgen::generate!({ path: "../../../extensions/wasm/wit", world: "transform" });
    use super::Formatter;
    export!(Formatter);
}

const MAX_PREFIX_LENGTH: usize = 40;

struct Formatter;
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct Settings {
    prefix: Prefix,
    uppercase: bool,
}

#[derive(Deserialize, JsonSchema)]
#[serde(transparent)]
struct Prefix(#[schemars(length(min = 1, max = MAX_PREFIX_LENGTH))] String);

impl bindings::Guest for Formatter {
    fn run(input: Vec<u8>) -> Result<Vec<u8>, String> {
        let request = Request::decode(&input).map_err(|error| error.to_string())?;
        let result = match request.operation {
            Operation::Describe {} => ResultData::Description {
                description: description(),
            },
            Operation::Validate { settings } => {
                validate(settings)?;
                ResultData::Validated {}
            }
            Operation::Execute { settings, input } => {
                let settings = validate(settings)?;
                let text = String::from_utf8(input).map_err(|error| error.to_string())?;
                let text = if settings.uppercase {
                    text.to_uppercase()
                } else {
                    text
                };
                ResultData::Executed {
                    output: format!("{}{text}", settings.prefix.0).into_bytes(),
                }
            }
        };
        Response::encode(result).map_err(|error| error.to_string())
    }
}

fn validate(value: serde_json::Value) -> Result<Settings, String> {
    let settings: Settings = serde_json::from_value(value).map_err(|error| error.to_string())?;
    // Intentionally semantic: a structurally valid whitespace prefix is rejected
    // by the guest, proving schema-only validation is insufficient.
    if settings.prefix.0.trim().is_empty() {
        return Err("Prefix must include a visible character".into());
    }
    if settings.prefix.0.chars().count() > MAX_PREFIX_LENGTH {
        return Err(format!(
            "Prefix must be at most {MAX_PREFIX_LENGTH} characters"
        ));
    }
    Ok(settings)
}

fn description() -> Description {
    Description {
        title: "Text formatter".into(),
        description: "Choose how this formatter labels incoming text.".into(),
        schema: schemars::schema_for!(Settings).to_value(),
        groups: vec![SettingsGroup {
            id: "appearance".into(),
            title: "Text appearance".into(),
            description: "These choices apply to invocations using this saved formatter.".into(),
            advanced: false,
            fields: vec![
                SettingsField {
                    path: "/prefix".into(),
                    title: "Text before each result".into(),
                    description: "Add a short label. Include a trailing space if desired.".into(),
                    unit: None,
                    reference_kinds: None,
                },
                SettingsField {
                    path: "/uppercase".into(),
                    title: "Use capital letters".into(),
                    description: "Convert incoming text to uppercase.".into(),
                    unit: None,
                    reference_kinds: None,
                },
            ],
        }],
        template: if cfg!(feature = "operator-prefix") {
            json!({"uppercase":false})
        } else {
            json!({"prefix":"Note: ","uppercase":false})
        },
    }
}

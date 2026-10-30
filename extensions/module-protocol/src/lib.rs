//! Versioned settings messages carried by the existing pure transformation ABI.
//!
//! Opted-in guests provide their own description, validate desired settings, and
//! execute using an explicit snapshot. No operation has host imports or effects.
use serde::{Deserialize, Serialize};
use serde_json::Value;
use setpoint_settings::SettingsGroup;

/// Current settings protocol; unknown versions are rejected, never interpreted.
pub const VERSION: u32 = 1;

/// A bundle's explicit opt-in to the settings protocol.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SettingsContract {
    /// Must equal [`VERSION`].
    pub format_version: u32,
}

/// Guest-authored fields; paths and schemas are relative to settings values.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Description {
    /// Human-readable name of one configured module instance.
    pub title: String,
    /// Explain what the module does and what its settings affect.
    pub description: String,
    /// Canonical JSON Schema for the complete settings object.
    pub schema: Value,
    /// Task groups referencing fields in that schema.
    pub groups: Vec<SettingsGroup>,
    /// Guest-authored partial initial values; operators can fill required fields.
    pub template: Value,
}

/// Host request, encoded as UTF-8 JSON within the ABI byte payload.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    /// Protocol version, checked by [`Self::decode`].
    pub format_version: u32,
    /// One bounded, pure operation.
    pub operation: Operation,
}

/// Operations available to settings-aware packages.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum Operation {
    /// Return the schema, presentation, and authored initial values.
    Describe {},
    /// Reject invalid settings using module-owned semantic rules.
    Validate {
        /// Complete desired settings, already structurally validated by the host.
        settings: Value,
    },
    /// Produce output using this exact settings snapshot and invocation input.
    Execute {
        /// Complete admitted settings snapshot.
        settings: Value,
        /// Consumer-defined raw input bytes.
        input: Vec<u8>,
    },
}

/// Guest result; operation failures use the ABI's declared error result instead.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Response {
    /// Protocol version, checked by [`Self::decode`].
    pub format_version: u32,
    /// Result corresponding to the requested operation.
    pub result: ResultData,
}

/// Successful response kinds; callers reject a different kind than requested.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum ResultData {
    /// Canonical settings description from the running component.
    Description {
        /// Module-owned settings schema and presentation.
        description: Description,
    },
    /// Complete settings were accepted without normalization.
    Validated {},
    /// Consumer-defined output for the submitted settings snapshot.
    Executed {
        /// Raw result bytes, still subject to the host ABI limit.
        output: Vec<u8>,
    },
}

/// Invalid JSON or an unsupported protocol version.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// Wire decoding or encoding failed.
    #[error("settings protocol JSON: {0}")]
    Json(#[from] serde_json::Error),
    /// Only the explicitly implemented version can execute.
    #[error("unsupported settings protocol version: {0}")]
    Version(u32),
}

impl Request {
    /// Encode an operation using the current protocol.
    /// # Errors
    /// Returns JSON serialization errors.
    pub fn encode(operation: Operation) -> Result<Vec<u8>, Error> {
        Ok(serde_json::to_vec(&Self {
            format_version: VERSION,
            operation,
        })?)
    }
    /// Decode a request and reject unsupported versions.
    /// # Errors
    /// Returns malformed JSON, unrecognized fields, or unsupported versions.
    pub fn decode(bytes: &[u8]) -> Result<Self, Error> {
        let request: Self = serde_json::from_slice(bytes)?;
        if request.format_version != VERSION {
            return Err(Error::Version(request.format_version));
        }
        Ok(request)
    }
}
impl Response {
    /// Encode a successful result using the current protocol.
    /// # Errors
    /// Returns JSON serialization errors.
    pub fn encode(result: ResultData) -> Result<Vec<u8>, Error> {
        Ok(serde_json::to_vec(&Self {
            format_version: VERSION,
            result,
        })?)
    }
    /// Decode a result and reject unsupported versions.
    /// # Errors
    /// Returns malformed JSON, unrecognized fields, or unsupported versions.
    pub fn decode(bytes: &[u8]) -> Result<Self, Error> {
        let response: Self = serde_json::from_slice(bytes)?;
        if response.format_version != VERSION {
            return Err(Error::Version(response.format_version));
        }
        Ok(response)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn requests_reject_unknown_versions_and_fields() {
        assert!(matches!(
            Request::decode(br#"{"format_version":2,"operation":{"type":"describe"}}"#),
            Err(Error::Version(2))
        ));
        assert!(
            Request::decode(
                br#"{"format_version":1,"operation":{"type":"describe"},"extra":true}"#
            )
            .is_err()
        );
        assert!(
            Request::decode(
                br#"{"format_version":1,"operation":{"type":"describe","settings":{}}}"#
            )
            .is_err()
        );
        assert!(
            Request::decode(br#"{"format_version":1,"operation":{"type":"install"}}"#).is_err()
        );
    }

    #[test]
    fn responses_reject_unknown_versions_and_fields() {
        assert!(matches!(
            Response::decode(br#"{"format_version":2,"result":{"type":"validated"}}"#),
            Err(Error::Version(2))
        ));
        assert!(
            Response::decode(br#"{"format_version":1,"result":{"type":"validated"},"extra":true}"#)
                .is_err()
        );
        assert!(
            Response::decode(
                br#"{"format_version":1,"result":{"type":"validated","settings":{}}}"#
            )
            .is_err()
        );
        assert!(
            Response::decode(br#"{"format_version":1,"result":{"type":"installed"}}"#).is_err()
        );
    }
}

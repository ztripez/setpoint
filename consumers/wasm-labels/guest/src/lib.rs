// @locus component: setpoint.label_guest
// @locus depends: setpoint.wasm

//! Pure media-label policy: consume JSON tags and return a JSON display string.
use std::{collections::BTreeMap, string::String, vec::Vec};

#[allow(
    unknown_lints,
    reason = "Rust 1.93 predates the generated-buffer Clippy lint"
)]
#[expect(
    unsafe_code,
    reason = "wit-bindgen owns the generated canonical ABI exports"
)]
#[expect(
    clippy::same_length_and_capacity,
    reason = "wit-bindgen generates the ownership transfer for exact-size ABI buffers"
)]
mod bindings {
    wit_bindgen::generate!({
        path: "../../../extensions/wasm/wit",
        world: "transform",
    });
    use super::Label;
    export!(Label);
}

struct Label;
impl bindings::Guest for Label {
    fn run(input: Vec<u8>) -> Result<Vec<u8>, String> {
        let tags: BTreeMap<String, String> =
            serde_json::from_slice(&input).map_err(|error| format!("invalid tags: {error}"))?;
        let artist = tag(&tags, "artist")?;
        let title = tag(&tags, "title")?;
        let label = if cfg!(feature = "title-first") {
            format!("{title} — {artist}")
        } else {
            format!("{artist} — {title}")
        };
        serde_json::to_vec(&label).map_err(|error| format!("encode label: {error}"))
    }
}

fn tag<'a>(tags: &'a BTreeMap<String, String>, name: &str) -> Result<&'a str, String> {
    let mut values = tags
        .iter()
        .filter(|(key, _)| key.eq_ignore_ascii_case(name));
    let (_, value) = values.next().ok_or_else(|| format!("missing {name} tag"))?;
    if values.next().is_some() || value.trim().is_empty() {
        return Err(format!("ambiguous or empty {name} tag"));
    }
    Ok(value.trim())
}

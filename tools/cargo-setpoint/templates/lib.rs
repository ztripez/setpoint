//! Pure Setpoint module. Replace the identity function with your own policy.

#[allow(
    unknown_lints,
    reason = "Rust 1.93 predates the generated-buffer Clippy lint"
)]
#[expect(
    unsafe_code,
    reason = "wit-bindgen owns generated canonical ABI exports"
)]
#[expect(
    clippy::same_length_and_capacity,
    reason = "wit-bindgen generates the ownership transfer for exact-size ABI buffers"
)]
mod bindings {
    wit_bindgen::generate!({ path: "wit", world: "transform" });
    use super::Module;
    export!(Module);
}

struct Module;
impl bindings::Guest for Module {
    fn run(input: Vec<u8>) -> Result<Vec<u8>, String> {
        transform(input)
    }
}

// The consumer owns the input/output byte format and validates the result.
fn transform(input: Vec<u8>) -> Result<Vec<u8>, String> {
    if input.is_empty() {
        return Err("input must not be empty".into());
    }
    Ok(input)
}

#[cfg(test)]
mod tests {
    use super::transform;

    #[test]
    fn preserves_bytes_and_rejects_empty_input() -> Result<(), String> {
        let input = b"hello, module\n".to_vec();
        assert_eq!(transform(input.clone())?, input);
        assert!(transform(Vec::new()).is_err());
        Ok(())
    }
}

//! Small real components for adversarial ABI and runtime cases.
use std::{
    fmt::Write,
    path::{Path, PathBuf},
};

pub fn component(
    directory: &Path,
    name: &str,
    body: &str,
    output: &[u8],
    error: bool,
) -> anyhow::Result<PathBuf> {
    let mut data = String::new();
    for byte in output {
        write!(data, "\\{byte:02x}")?;
    }
    let discriminant = u32::from(error);
    let wat = format!(
        r#"(component
      (core module $m
        (memory (export "memory") 1)
        (data (i32.const 32) "{data}")
        (func (export "realloc") (param i32 i32 i32 i32) (result i32) i32.const 1024)
        (func (export "run") (param i32 i32) (result i32)
          {body}
          i32.const 0 i32.const {discriminant} i32.store
          i32.const 4 i32.const 32 i32.store
          i32.const 8 i32.const {length} i32.store
          i32.const 0))
      (core instance $i (instantiate $m))
      (func (export "run") (param "input" (list u8)) (result (result (list u8) (error string)))
        (canon lift (core func $i "run") (memory (core memory $i "memory")) (realloc (core func $i "realloc")))))"#,
        length = output.len()
    );
    let path = directory.join(format!("{name}.wasm"));
    std::fs::write(&path, wat::parse_str(wat)?)?;
    Ok(path)
}

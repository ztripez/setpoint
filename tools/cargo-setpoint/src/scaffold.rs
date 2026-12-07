// @locus component: setpoint.module_tooling

//! Independent module scaffolding and active-toolchain diagnostics.
use crate::build::TARGET;
use anyhow::{Context, ensure};
use std::{path::Path, process::Command};

pub fn doctor() -> anyhow::Result<()> {
    let cargo = output(Command::new("cargo").arg("--version"))?;
    let rustc = output(Command::new("rustc").arg("--version"))?;
    let version = rustc
        .split_whitespace()
        .nth(1)
        .context("rustc did not report a version")?;
    ensure!(
        semver::Version::parse(version)? >= semver::Version::new(1, 93, 0),
        "Rust 1.93 or later is required; found {version}"
    );
    let libdir =
        output(Command::new("rustc").args(["--print", "target-libdir", "--target", TARGET]))?;
    let mut installed = false;
    if Path::new(libdir.trim()).is_dir() {
        for entry in std::fs::read_dir(libdir.trim())? {
            installed |= entry?.file_name().to_string_lossy().starts_with("libcore-");
        }
    }
    ensure!(
        installed,
        "missing {TARGET}; run: rustup target add {TARGET}"
    );
    println!("{}\n{}\n{TARGET}: installed", cargo.trim(), rustc.trim());
    Ok(())
}

pub fn create(directory: &Path, name: Option<&str>, offline: bool) -> anyhow::Result<()> {
    let name = name
        .map_or_else(
            || directory.file_name().and_then(|name| name.to_str()),
            Some,
        )
        .context("provide a module name with --name")?;
    ensure!(
        !name.is_empty()
            && name.as_bytes()[0].is_ascii_lowercase()
            && name.bytes().all(|byte| byte.is_ascii_lowercase()
                || byte.is_ascii_digit()
                || byte == b'-'
                || byte == b'_'),
        "module name must start with a lowercase ASCII letter and contain only lowercase letters, digits, '-' or '_'"
    );
    // Refuse even empty existing directories: never merge generated source into a project.
    if let Some(parent) = directory
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
    {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::create_dir(directory)
        .with_context(|| format!("create {}; destination must not exist", directory.display()))?;
    for subdir in ["src", "wit", "tests"] {
        std::fs::create_dir(directory.join(subdir))?;
    }
    for (path, contents) in [
        ("Cargo.toml", include_str!("../templates/Cargo.toml.in").replace("MODULE_NAME", name)),
        ("README.md", include_str!("../templates/README.md").replace("MODULE_NAME", name)),
        ("src/lib.rs", include_str!("../templates/lib.rs").into()),
        ("wit/transform.wit", setpoint_wasm::TRANSFORM_WIT.into()),
        ("tests/input.txt", "hello, module\n".into()),
        ("tests/expected.txt", "hello, module\n".into()),
        (".gitignore", "/target/\n".into()),
        ("rust-toolchain.toml", "[toolchain]\nchannel = \"stable\"\ncomponents = [\"rustfmt\", \"clippy\"]\ntargets = [\"wasm32-unknown-unknown\"]\n".into()),
    ] { std::fs::write(directory.join(path), contents)?; }
    let mut command = Command::new("cargo");
    command.current_dir(directory).args(["generate-lockfile"]);
    if offline {
        command.arg("--offline");
    }
    let status = command.status().context("generate module lockfile")?;
    ensure!(
        status.success(),
        "lockfile generation failed; sources remain in {}. Resolve the Cargo error, then run cargo generate-lockfile there",
        directory.display()
    );
    println!("Created module {}", directory.canonicalize()?.display());
    Ok(())
}

fn output(command: &mut Command) -> anyhow::Result<String> {
    let output = command.output().context("query active Rust toolchain")?;
    ensure!(
        output.status.success(),
        "toolchain command failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(String::from_utf8(output.stdout)?)
}

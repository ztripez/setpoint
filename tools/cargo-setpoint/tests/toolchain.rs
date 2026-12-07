//! Real external-project workflow, Cargo invocation, and fail-closed publication.
use anyhow::{Context, ensure};
use serde_json::Value;
use std::{
    path::{Path, PathBuf},
    process::{Command, Output},
};

fn tool(directory: &Path, args: &[&str]) -> anyhow::Result<Output> {
    Ok(Command::new(env!("CARGO_BIN_EXE_cargo-setpoint"))
        .current_dir(directory)
        .args(args)
        .output()?)
}
fn success(output: Output) -> anyhow::Result<String> {
    ensure!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(String::from_utf8(output.stdout)?.trim().to_owned())
}
fn failed(output: &Output, text: &str) {
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains(text),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}
fn string(path: &Path) -> anyhow::Result<&str> {
    path.to_str().context("UTF-8 fixture path")
}
fn cargo(directory: &Path, target: &Path, args: &[&str]) -> anyhow::Result<()> {
    success(
        Command::new("cargo")
            .current_dir(directory)
            .env("CARGO_TARGET_DIR", target)
            .args(args)
            .output()?,
    )?;
    Ok(())
}

#[test]
fn scaffold_refuses_existing_paths_and_invalid_names() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    failed(
        &tool(
            directory.path(),
            &["new", "../escape", "--name", "../bad", "--offline"],
        )?,
        "module name",
    );
    let existing = directory.path().join("existing");
    std::fs::create_dir(&existing)?;
    std::fs::write(existing.join("keep"), b"user data")?;
    failed(
        &tool(directory.path(), &["new", "existing", "--offline"])?,
        "destination must not exist",
    );
    assert_eq!(std::fs::read(existing.join("keep"))?, b"user data");
    assert!(!existing.join("Cargo.toml").exists());
    success(tool(directory.path(), &["setpoint", "--help"])?)?;
    Ok(())
}

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "One external fixture proves the complete workflow and reuse of the same immutable artifacts"
)]
fn external_module_build_verify_run_test_and_failures() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let root = directory.path();
    success(tool(
        root,
        &[
            "new",
            "module with spaces",
            "--name",
            "example-module",
            "--offline",
        ],
    )?)?;
    let project = root.join("module with spaces");
    let target = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target");
    let target = std::env::var_os("CARGO_TARGET_DIR")
        .map_or(target, PathBuf::from)
        .join("toolchain-tests");
    assert!(project.join("Cargo.lock").is_file());
    assert_eq!(
        std::fs::read_to_string(project.join("wit/transform.wit"))?,
        setpoint_wasm::TRANSFORM_WIT
    );
    success(tool(&project, &["doctor"])?)?;
    cargo(&project, &target, &["fmt", "--", "--check"])?;
    cargo(
        &project,
        &target,
        &[
            "clippy",
            "--locked",
            "--offline",
            "--all-targets",
            "--",
            "-D",
            "warnings",
        ],
    )?;
    cargo(&project, &target, &["test", "--locked", "--offline"])?;

    // A custom library filename must come from Cargo's JSON messages, not guesses.
    let manifest = project.join("Cargo.toml");
    let cargo_toml =
        std::fs::read_to_string(&manifest)?.replace("[lib]", "[lib]\nname = \"custom_guest\"");
    std::fs::write(
        &manifest,
        format!("{cargo_toml}\n[features]\nalternate = []\n"),
    )?;
    let source = project.join("src/lib.rs");
    let original = std::fs::read_to_string(&source)?;
    std::fs::write(&source, original.replace("    Ok(input)", "    if cfg!(feature = \"alternate\") { Ok(input.into_iter().rev().collect()) } else { Ok(input) }"))?;
    let output = root.join("bundles with spaces");
    let build = [
        "build",
        "--offline",
        "--target-dir",
        string(&target)?,
        "--out-dir",
        string(&output)?,
    ];
    let artifact = PathBuf::from(success(tool(&project, &build)?)?);
    assert!(artifact.starts_with(&output));
    assert_eq!(PathBuf::from(success(tool(&project, &build)?)?), artifact);
    let descriptor: Value =
        serde_json::from_str(&success(tool(root, &["verify", string(&artifact)?])?)?)?;
    assert_eq!(descriptor["name"], "example-module");
    assert_eq!(descriptor["version"], "0.1.0");
    assert_eq!(
        descriptor["component"]["size"].as_u64(),
        Some(std::fs::metadata(artifact.join("module.wasm"))?.len())
    );
    let input = project.join("tests/input.txt");
    let expected = project.join("tests/expected.txt");
    assert_eq!(
        tool(
            root,
            &["run", string(&artifact)?, "--input", string(&input)?]
        )?
        .stdout,
        std::fs::read(&expected)?
    );
    success(tool(
        root,
        &[
            "test",
            string(&artifact)?,
            "--input",
            string(&input)?,
            "--expected",
            string(&expected)?,
        ],
    )?)?;
    let wrong = root.join("wrong.txt");
    std::fs::write(&wrong, b"wrong")?;
    failed(
        &tool(
            root,
            &[
                "test",
                string(&artifact)?,
                "--input",
                string(&input)?,
                "--expected",
                string(&wrong)?,
            ],
        )?,
        "output differs",
    );

    let mut alternate = build.to_vec();
    alternate.extend(["--features", "alternate", "--no-default-features"]);
    let alternate = PathBuf::from(success(tool(&project, &alternate)?)?);
    assert_ne!(artifact, alternate);
    let reversed: Vec<_> = std::fs::read(&input)?.into_iter().rev().collect();
    let result_path = root.join("output.bin");
    success(tool(
        root,
        &[
            "run",
            string(&alternate)?,
            "--input",
            string(&input)?,
            "--output",
            string(&result_path)?,
        ],
    )?)?;
    assert_eq!(std::fs::read(&result_path)?, reversed);
    // Guest failure cannot truncate an existing output file.
    let empty = root.join("empty");
    std::fs::write(&empty, b"")?;
    failed(
        &tool(
            root,
            &[
                "run",
                string(&artifact)?,
                "--input",
                string(&empty)?,
                "--output",
                string(&result_path)?,
            ],
        )?,
        "input must not be empty",
    );
    assert_eq!(std::fs::read(&result_path)?, reversed);

    // A changed byte with unchanged length must fail digest verification.
    let wasm = artifact.join("module.wasm");
    let bytes = std::fs::read(&wasm)?;
    let mut corrupt = bytes.clone();
    let last = corrupt.last_mut().context("nonempty component")?;
    *last ^= 1;
    std::fs::write(&wasm, &corrupt)?;
    failed(
        &tool(root, &["verify", string(&artifact)?])?,
        "digest mismatch",
    );
    failed(&tool(&project, &build)?, "digest mismatch");
    assert_eq!(std::fs::read(&wasm)?, corrupt);
    std::fs::write(&wasm, bytes)?;
    let descriptor_path = artifact.join("module.json");
    for (field, value, diagnostic) in [
        (
            "format_version",
            serde_json::json!(2),
            "unsupported module format",
        ),
        ("unknown", serde_json::json!(true), "unknown field"),
    ] {
        let mut modified = descriptor.clone();
        modified[field] = value;
        std::fs::write(&descriptor_path, serde_json::to_vec(&modified)?)?;
        failed(&tool(root, &["verify", string(&artifact)?])?, diagnostic);
    }
    let mut modified = descriptor.clone();
    modified["component"]["file"] = serde_json::json!("../escape.wasm");
    std::fs::write(&descriptor_path, serde_json::to_vec(&modified)?)?;
    failed(
        &tool(root, &["verify", string(&artifact)?])?,
        "component file must be",
    );
    std::fs::write(&descriptor_path, serde_json::to_vec_pretty(&descriptor)?)?;

    let count = std::fs::read_dir(&output)?.count();
    std::fs::write(&source, "this is not Rust")?;
    failed(&tool(&project, &build)?, "Cargo build failed");
    assert_eq!(std::fs::read_dir(&output)?.count(), count);
    // A successful Rust build with no transform export must not publish a bundle.
    std::fs::write(&source, "//! Invalid extension.\npub fn unrelated() {}\n")?;
    let incompatible = tool(&project, &build)?;
    assert!(!incompatible.status.success());
    assert_eq!(incompatible.stdout.len(), 0);
    assert_eq!(std::fs::read_dir(&output)?.count(), count);
    success(tool(root, &["verify", string(&artifact)?])?)?;
    std::fs::write(&source, original.replace("    Ok(input)", "    if cfg!(feature = \"alternate\") { Ok(input.into_iter().rev().collect()) } else { Ok(input) }"))?;
    workspace_selection(root, &project, &target, &output, &input)?;
    Ok(())
}

fn workspace_selection(
    root: &Path,
    project: &Path,
    target: &Path,
    output: &Path,
    input: &Path,
) -> anyhow::Result<()> {
    let manifest = project.join("Cargo.toml");
    std::fs::write(
        &manifest,
        std::fs::read_to_string(&manifest)?.replace("[workspace]", ""),
    )?;
    std::fs::write(
        root.join("Cargo.toml"),
        "[workspace]\nmembers = [\"module with spaces\"]\nresolver = \"3\"\n",
    )?;
    cargo(root, target, &["generate-lockfile", "--offline"])?;
    failed(
        &tool(root, &["build", "--offline"])?,
        "select a workspace package",
    );
    let artifact = success(tool(
        root,
        &[
            "build",
            "--offline",
            "--manifest-path",
            "Cargo.toml",
            "--package",
            "example-module",
            "--profile",
            "dev",
            "--all-features",
            "--target-dir",
            string(target)?,
            "--out-dir",
            string(output)?,
        ],
    )?)?;
    let actual = tool(root, &["run", &artifact, "--input", string(input)?])?;
    assert!(
        actual.status.success(),
        "{}",
        String::from_utf8_lossy(&actual.stderr)
    );
    assert_eq!(
        actual.stdout,
        std::fs::read(input)?.into_iter().rev().collect::<Vec<_>>()
    );
    Ok(())
}

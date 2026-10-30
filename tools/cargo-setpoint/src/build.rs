//! Cargo-driven artifact discovery and component encoding.
use anyhow::{Context, ensure};
use cargo_metadata::{CrateType, Message, MetadataCommand};
use clap::Args;
use std::{
    io::Cursor,
    path::{Path, PathBuf},
    process::{Command, Stdio},
};

pub const TARGET: &str = "wasm32-unknown-unknown";

#[derive(Args)]
pub struct Options {
    /// Module Cargo manifest; virtual workspaces require --package.
    #[arg(long, default_value = "Cargo.toml")]
    pub manifest_path: PathBuf,
    /// Select one package in a Cargo workspace.
    #[arg(short, long)]
    pub package: Option<String>,
    /// Cargo profile, including custom profiles. Defaults to release.
    #[arg(long, default_value = "release")]
    pub profile: String,
    /// Features to enable, comma-separated or repeated.
    #[arg(long, value_delimiter = ',')]
    pub features: Vec<String>,
    #[arg(long)]
    pub no_default_features: bool,
    #[arg(long)]
    pub all_features: bool,
    /// Cargo guest build cache; defaults to `<Cargo target directory>/setpoint-build`.
    #[arg(long)]
    pub target_dir: Option<PathBuf>,
    /// Bundle parent directory; each result gets its own content-addressed child.
    #[arg(long)]
    pub out_dir: Option<PathBuf>,
    /// Disallow network access in Cargo metadata and build operations.
    #[arg(long)]
    pub offline: bool,
}

pub struct Prepared {
    pub name: String,
    pub version: semver::Version,
    pub bytes: Vec<u8>,
    pub output_root: PathBuf,
    pub settings: Option<setpoint_module_protocol::SettingsContract>,
}

pub fn compile(options: &Options) -> anyhow::Result<Prepared> {
    let manifest = options
        .manifest_path
        .canonicalize()
        .context("locate Cargo.toml")?;
    let directory = manifest.parent().context("manifest parent")?;
    let mut metadata = MetadataCommand::new();
    metadata
        .cargo_path("cargo")
        .manifest_path(&manifest)
        .current_dir(directory)
        .no_deps();
    let mut flags = vec!["--locked".to_owned()];
    if options.offline {
        flags.push("--offline".to_owned());
    }
    let metadata = metadata
        .other_options(flags)
        .exec()
        .context("read locked Cargo metadata; generate Cargo.lock explicitly if missing")?;
    let package = metadata
        .packages
        .iter()
        .find(|package| {
            metadata.workspace_members.contains(&package.id)
                && match &options.package {
                    Some(name) => package.name.as_str() == name,
                    None => package.manifest_path.as_std_path() == manifest,
                }
        })
        .context("select a workspace package with --package or pass its --manifest-path")?;
    ensure!(
        package
            .targets
            .iter()
            .any(|target| target.crate_types.contains(&CrateType::CDyLib)),
        "{} must declare [lib] crate-type = [\"cdylib\"]",
        package.name
    );
    // Absolute target paths retain the caller's meaning after changing to the module.
    let target_dir = match &options.target_dir {
        Some(path) => std::path::absolute(path)?,
        None => metadata
            .target_directory
            .as_std_path()
            .join("setpoint-build"),
    };
    let settings = package
        .metadata
        .pointer("/setpoint/settings")
        .map(|value| serde_json::from_value(value.clone()))
        .transpose()
        .context("decode package.metadata.setpoint.settings")?;
    let core = build_core(options, &manifest, package, &target_dir)?;
    let bytes = wit_component::ComponentEncoder::default()
        .validate(true)
        .module(&core)?
        .encode()
        .context("encode component; the module must embed the transform WIT world")?;
    Ok(Prepared {
        name: package.name.to_string(),
        version: package.version.clone(),
        bytes,
        settings,
        output_root: metadata.target_directory.as_std_path().join("setpoint"),
    })
}

fn build_core(
    options: &Options,
    manifest: &Path,
    package: &cargo_metadata::Package,
    target_dir: &Path,
) -> anyhow::Result<Vec<u8>> {
    let mut command = Command::new("cargo");
    command
        .current_dir(manifest.parent().context("manifest parent")?)
        .args([
            "build",
            "--locked",
            "--lib",
            "--target",
            TARGET,
            "--message-format=json-render-diagnostics",
        ])
        .arg("--manifest-path")
        .arg(manifest)
        .arg("--package")
        .arg(package.name.as_str())
        .arg("--profile")
        .arg(&options.profile)
        .arg("--target-dir")
        .arg(target_dir)
        .stderr(Stdio::inherit());
    if !options.features.is_empty() {
        command.arg("--features").arg(options.features.join(","));
    }
    if options.no_default_features {
        command.arg("--no-default-features");
    }
    if options.all_features {
        command.arg("--all-features");
    }
    if options.offline {
        command.arg("--offline");
    }
    let output = command.output().context("execute Cargo build")?;
    let mut artifacts = Vec::new();
    for message in Message::parse_stream(Cursor::new(output.stdout)) {
        match message.context("decode Cargo build message")? {
            Message::CompilerArtifact(artifact)
                if artifact.package_id == package.id
                    && artifact.target.crate_types.contains(&CrateType::CDyLib) =>
            {
                artifacts.extend(
                    artifact
                        .filenames
                        .into_iter()
                        .filter(|path| path.extension() == Some("wasm")),
                );
            }
            Message::CompilerMessage(message) => {
                if let Some(rendered) = message.message.rendered {
                    eprint!("{rendered}");
                }
            }
            Message::TextLine(line) => eprintln!("{line}"),
            _ => {}
        }
    }
    ensure!(
        output.status.success(),
        "Cargo build failed ({})",
        output.status
    );
    ensure!(
        artifacts.len() == 1,
        "expected one cdylib WASM artifact, Cargo reported {}",
        artifacts.len()
    );
    std::fs::read(&artifacts[0]).context("read Cargo-reported core module")
}

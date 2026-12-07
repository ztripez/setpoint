// @locus component: setpoint.module_tooling
// @locus depends: setpoint.wasm

//! Cargo subcommand for independently authored Setpoint WASM modules.
mod artifact;
mod build;
mod scaffold;

use anyhow::{Context, ensure};
use clap::{Parser, Subcommand};
use setpoint_wasm::{Host, PAYLOAD_LIMIT};
use std::{
    io::{Read, Write},
    path::{Path, PathBuf},
};

#[derive(Parser)]
#[command(
    name = "cargo setpoint",
    version,
    about = "Build and exercise Setpoint WASM modules"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Check Cargo, Rust, and the required guest target in the active toolchain.
    Doctor,
    /// Create an independent Rust module, tests, WIT, and a Cargo lockfile.
    New {
        directory: PathBuf,
        #[arg(long)]
        name: Option<String>,
        /// Resolve the initial lockfile using only cached dependencies.
        #[arg(long)]
        offline: bool,
    },
    /// Compile a cdylib and publish a validated, content-addressed component bundle.
    Build(build::Options),
    /// Verify manifest, size, digest, ABI, imports, and instantiation limits.
    Verify { artifact: PathBuf },
    /// Run a verified bundle; read input from a file or stdin, write raw output.
    Run {
        artifact: PathBuf,
        #[arg(long)]
        input: Option<PathBuf>,
        #[arg(long)]
        output: Option<PathBuf>,
    },
    /// Run a verified bundle and compare its exact output bytes to a fixture.
    Test {
        artifact: PathBuf,
        #[arg(long)]
        input: PathBuf,
        #[arg(long)]
        expected: PathBuf,
    },
}

// This is a synchronous CLI. Cargo and filesystem work run on its command thread;
// the embedded host uses its own runtime and blocking workers for guest execution.
fn main() -> anyhow::Result<()> {
    let mut args: Vec<_> = std::env::args_os().collect();
    if args.get(1).is_some_and(|arg| arg == "setpoint") {
        args.remove(1);
    }
    match Cli::parse_from(args).command {
        Command::Doctor => scaffold::doctor(),
        Command::New {
            directory,
            name,
            offline,
        } => scaffold::create(&directory, name.as_deref(), offline),
        Command::Build(options) => {
            let prepared = build::compile(&options)?;
            let executor = Executor::new()?;
            let path = artifact::publish(prepared, options.out_dir.as_deref(), &executor)?;
            println!("{}", path.display());
            Ok(())
        }
        Command::Verify { artifact: path } => {
            let manifest = artifact::verify(&path, &Executor::new()?)?;
            println!("{}", serde_json::to_string_pretty(&manifest)?);
            Ok(())
        }
        Command::Run {
            artifact,
            input,
            output,
        } => {
            let result = execute(&artifact, read_input(input.as_deref())?)?;
            if let Some(path) = output {
                // persist is an atomic replacement; never truncate output on guest failure.
                let parent = path
                    .parent()
                    .filter(|p| !p.as_os_str().is_empty())
                    .unwrap_or(Path::new("."));
                let mut staged = tempfile::NamedTempFile::new_in(parent)?;
                staged.write_all(&result)?;
                staged
                    .persist(&path)
                    .with_context(|| format!("publish {}", path.display()))?;
            } else {
                std::io::stdout().lock().write_all(&result)?;
            }
            Ok(())
        }
        Command::Test {
            artifact,
            input,
            expected,
        } => {
            let expected = read_input(Some(&expected))?;
            let actual = execute(&artifact, read_input(Some(&input))?)?;
            ensure!(
                actual == expected,
                "output differs: expected {} bytes, received {} bytes",
                expected.len(),
                actual.len()
            );
            println!("module test passed ({} output bytes)", actual.len());
            Ok(())
        }
    }
}

struct Executor {
    runtime: tokio::runtime::Runtime,
    host: Host,
}
impl Executor {
    fn new() -> anyhow::Result<Self> {
        let runtime = tokio::runtime::Runtime::new()?;
        let host = runtime.block_on(Host::new())?;
        Ok(Self { runtime, host })
    }
}

fn execute(path: &Path, input: Vec<u8>) -> anyhow::Result<Vec<u8>> {
    let executor = Executor::new()?;
    let manifest = artifact::verify(path, &executor)?;
    // run rereads and rechecks the pin, closing replacement between verify and use.
    Ok(executor.runtime.block_on(executor.host.run(
        &path.join(artifact::COMPONENT_FILE),
        &manifest.component.sha256,
        input,
    ))?)
}

fn read_input(path: Option<&Path>) -> anyhow::Result<Vec<u8>> {
    let reader: Box<dyn Read> = match path {
        Some(path) => {
            Box::new(std::fs::File::open(path).with_context(|| format!("read {}", path.display()))?)
        }
        None => Box::new(std::io::stdin()),
    };
    let mut bytes = Vec::new();
    reader
        .take(PAYLOAD_LIMIT as u64 + 1)
        .read_to_end(&mut bytes)?;
    ensure!(
        bytes.len() <= PAYLOAD_LIMIT,
        "payload exceeds {PAYLOAD_LIMIT} bytes"
    );
    Ok(bytes)
}

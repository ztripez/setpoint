// @locus component: setpoint.daemon

//! Local Setpoint daemon process entry point.
use anyhow::{Context, ensure};
use clap::Parser;
use setpoint::CancellationToken;
use setpoint_daemon::Daemon;
use setpoint_server::Options;
use std::{net::SocketAddr, path::PathBuf};
use tokio::net::TcpListener;

#[derive(Parser)]
#[command(
    version,
    about = "Serve durable Setpoint module invocations over loopback REST/SSE"
)]
struct Args {
    /// Dedicated SQLite database; its parent directory must exist.
    #[arg(
        long,
        required_unless_present = "postgres",
        conflicts_with = "postgres"
    )]
    database: Option<PathBuf>,
    /// Private file containing the `PostgreSQL` connection URL.
    #[arg(long)]
    postgres: Option<PathBuf>,
    /// Loopback HTTP listener. Port zero requests an available port.
    #[arg(long, default_value = "127.0.0.1:3080")]
    listen: SocketAddr,
    /// Built frontend directory containing index.html.
    #[arg(long)]
    ui: Option<PathBuf>,
    /// Exact additional HTTP loopback origin for a development proxy.
    #[arg(long)]
    development_origin: Option<String>,
    /// Allowed module alias and local bundle directory, repeatable.
    #[arg(long = "module", value_parser = module)]
    modules: Vec<(String, PathBuf)>,
}
fn module(value: &str) -> Result<(String, PathBuf), String> {
    let (name, path) = value
        .split_once('=')
        .ok_or("expected alias=/path/to/bundle")?;
    if name.trim().is_empty() || path.is_empty() {
        return Err("module alias and path must be nonempty".into());
    }
    Ok((name.into(), path.into()))
}
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    ensure!(
        args.listen.ip().is_loopback(),
        "daemon requires a loopback listener"
    );
    let filter = match std::env::var("RUST_LOG") {
        Ok(value) => tracing_subscriber::EnvFilter::try_new(value)?,
        Err(std::env::VarError::NotPresent) => {
            tracing_subscriber::EnvFilter::new("setpoint=info,setpoint_daemon=info")
        }
        Err(error) => return Err(error.into()),
    };
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .init();
    let daemon = if let Some(path) = args.postgres {
        let url = tokio::fs::read_to_string(path)
            .await
            .context("read PostgreSQL URL file")?;
        Daemon::open_postgres(url.trim(), args.modules).await
    } else {
        Daemon::open(
            args.database.context("missing SQLite database path")?,
            args.modules,
        )
        .await
    }
    .context("open daemon")?;
    let listener = TcpListener::bind(args.listen).await?;
    println!("http://{}", listener.local_addr()?);
    let shutdown = CancellationToken::new();
    let running = daemon.serve(
        listener,
        Options {
            ui_directory: args.ui,
            development_origin: args.development_origin,
            ..Options::default()
        },
        shutdown.clone(),
    );
    tokio::pin!(running);
    tokio::select! {
        result = &mut running => result?,
        result = signal() => { result?; shutdown.cancel(); running.await?; },
    }
    Ok(())
}
async fn signal() -> std::io::Result<()> {
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        tokio::select! { result = tokio::signal::ctrl_c() => result, _ = terminate.recv() => Ok(()) }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await
}

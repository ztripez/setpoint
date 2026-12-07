// @locus component: setpoint.media

//! CLI for the local media reference consumer.

use std::path::Path;

use anyhow::{Context, bail};
use setpoint::{CancellationToken, ResourceId};
use setpoint_media::Library;

const USAGE: &str = "setpoint-media <state-directory> add <source> <file-name>\n\
    setpoint-media <state-directory> set <uid> <source> <file-name>\n\
    setpoint-media <state-directory> delete <uid>\n\
    setpoint-media <state-directory> probe <item-uid>\n\
    setpoint-media <state-directory> unprobe <probe-uid>\n\
    setpoint-media <state-directory> show|jobs|probes\n\
    setpoint-media <state-directory> run [ffprobe-executable]";

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let filter = match std::env::var("RUST_LOG") {
        Ok(value) => tracing_subscriber::EnvFilter::try_new(value)?,
        Err(std::env::VarError::NotPresent) => tracing_subscriber::EnvFilter::new("setpoint=info"),
        Err(error) => return Err(error.into()),
    };
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .init();
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [directory, command, arguments @ ..] = args.as_slice() else {
        bail!(USAGE);
    };
    let library = Library::open(directory)
        .await
        .context("open media library")?;
    match (command.as_str(), arguments) {
        ("add", [source, file_name]) => {
            let item = library.add(Path::new(source), file_name.clone()).await?;
            println!("{}", item.metadata.uid);
        }
        ("set", [uid, source, file_name]) => {
            library
                .set(
                    ResourceId::parse_str(uid)?,
                    Path::new(source),
                    file_name.clone(),
                )
                .await?;
        }
        ("delete", [uid]) => library.delete(ResourceId::parse_str(uid)?).await?,
        ("show", []) => println!("{}", serde_json::to_string_pretty(&library.items().await?)?),
        ("jobs", []) => println!("{}", serde_json::to_string_pretty(&library.jobs().await?)?),
        ("probe", [uid]) => println!(
            "{}",
            library
                .probe(ResourceId::parse_str(uid)?)
                .await?
                .metadata
                .uid
        ),
        ("unprobe", [uid]) => library.unprobe(ResourceId::parse_str(uid)?).await?,
        ("probes", []) => println!(
            "{}",
            serde_json::to_string_pretty(&library.probes().await?)?
        ),
        ("run", [] | [_]) => {
            let library = match arguments.first() {
                Some(program) => library.with_ffprobe(program),
                None => library,
            };
            let stop = CancellationToken::new();
            let running = library.run(stop.clone());
            tokio::pin!(running);
            tokio::select! {
                result = &mut running => result?,
                result = tokio::signal::ctrl_c() => { result?; stop.cancel(); running.await?; },
            }
        }
        _ => bail!(USAGE),
    }
    Ok(())
}

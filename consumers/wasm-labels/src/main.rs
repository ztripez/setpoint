// @locus component: setpoint.wasm_labels
// @locus depends: setpoint.media

//! CLI for persisted component selection, evaluation, and replacement.
use anyhow::{Context, bail};
use setpoint::{CancellationToken, Controller, Mutation, ResourceId, Runtime, SqliteStore, Store};
use setpoint_media::Ffprobe;
use setpoint_wasm::Host;
use setpoint_wasm_labels::{LabelController, LabelRequest};
use std::{path::Path, sync::Arc};

const USAGE: &str = "setpoint-wasm-labels <database> add <component.wasm> <media-file>\n\
setpoint-wasm-labels <database> replace <uid> <component.wasm>\n\
setpoint-wasm-labels <database> show|run\n\
setpoint-wasm-labels <database> delete <uid>";

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [database, command, arguments @ ..] = args.as_slice() else {
        bail!(USAGE)
    };
    let store = Arc::new(SqliteStore::<LabelRequest>::open(database).await?);
    match (command.as_str(), arguments) {
        ("add", [component, media]) => {
            let component = tokio::fs::canonicalize(component).await?;
            let sha256 = Host::digest(&component).await?;
            let metadata = Ffprobe::default().inspect(Path::new(media)).await?;
            let resource = store
                .create(
                    LabelRequest {
                        component,
                        sha256,
                        tags: metadata.format.tags,
                    },
                    None,
                )
                .await?;
            println!("{}", resource.metadata.uid);
        }
        ("replace", [uid, component]) => {
            let uid = ResourceId::parse_str(uid)?;
            let current = store
                .get(uid)
                .await?
                .context("label request does not exist")?;
            let component = tokio::fs::canonicalize(component).await?;
            let sha256 = Host::digest(&component).await?;
            store
                .mutate(
                    uid,
                    current.metadata.revision,
                    Mutation::Spec(LabelRequest {
                        component,
                        sha256,
                        ..current.spec
                    }),
                )
                .await?;
        }
        ("delete", [uid]) => {
            let uid = ResourceId::parse_str(uid)?;
            let current = store
                .get(uid)
                .await?
                .context("label request does not exist")?;
            store
                .mutate(uid, current.metadata.revision, Mutation::Delete)
                .await?;
        }
        ("show", []) => println!("{}", serde_json::to_string_pretty(&store.list().await?)?),
        ("run", []) => {
            let mut runtime = Runtime::new();
            runtime.register(Controller::new(
                "wasm-labels",
                store,
                LabelController::new(Host::new().await?),
            ))?;
            let stop = CancellationToken::new();
            let running = runtime.run(stop.clone());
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

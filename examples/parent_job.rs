// @locus component: setpoint.examples

//! A parent resource requests a job and observes its result through state.

#[path = "support/jobs.rs"]
mod jobs;

use std::{sync::Arc, time::Duration};

use anyhow::Context;
use futures::StreamExt;
use jobs::{RequestPhase, SquareRequest};
use setpoint::{CancellationToken, MemoryStore, Mutation, Store};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let value = std::env::args()
        .nth(1)
        .map(|arg| arg.parse::<u32>())
        .transpose()?
        .unwrap_or(12);
    let requests = Arc::new(MemoryStore::<SquareRequest>::new()?);
    let jobs = Arc::new(MemoryStore::new()?);
    let mut changes = requests.watch().await?;
    let request = requests.create(SquareRequest { value }, None).await?;
    let uid = request.metadata.uid;
    let shutdown = CancellationToken::new();
    let runtime = jobs::runtime(requests.clone(), jobs.clone(), Duration::from_secs(1)).await?;
    let task = tokio::spawn(runtime.run(shutdown.clone()));
    let completed = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            changes.next().await.context("watch closed")??;
            let current = requests.get(uid).await?.context("request disappeared")?;
            if let RequestPhase::Complete { result, .. } = current.status.data {
                println!(
                    "{value} squared = {result}; observed generation {}",
                    current.status.observed_generation
                );
                requests
                    .mutate(uid, current.metadata.revision, Mutation::Delete)
                    .await?;
                break;
            }
        }
        while requests.get(uid).await?.is_some() {
            changes
                .next()
                .await
                .context("watch closed during cleanup")??;
        }
        anyhow::ensure!(
            jobs.list().await?.is_empty(),
            "request finalizer left jobs behind"
        );
        println!("Request and job cleanup completed.");
        Ok::<_, anyhow::Error>(())
    })
    .await;
    shutdown.cancel();
    task.await??;
    completed??;
    Ok(())
}

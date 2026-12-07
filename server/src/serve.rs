// @locus component: setpoint.server

//! One cancellation/drain contract for applications embedding the shared router.
use axum::Router;
use setpoint::CancellationToken;
use std::{future::Future, time::Duration};
use tokio::net::TcpListener;

/// HTTP, application-runtime, or bounded shutdown failure.
#[derive(Debug, thiserror::Error)]
pub enum ServeError<E> {
    /// HTTP serving failed.
    #[error("HTTP serving failed: {0}")]
    Http(#[source] std::io::Error),
    /// The application's controller runtime failed.
    #[error("application runtime failed: {0}")]
    Application(#[source] E),
    /// Active work did not drain within ten seconds after cancellation.
    #[error("server shutdown exceeded ten seconds")]
    Shutdown(#[source] tokio::time::error::Elapsed),
}

/// Serve HTTP and an application runtime, cancelling and draining peers on failure.
///
/// Pass the same `shutdown` token to [`crate::router`]. A successful return from
/// `run` leaves HTTP serving until cancellation, allowing catalog-only applications.
/// Cancellation drains active work for at most ten seconds. Already-started blocking
/// work can outlive a dropped runtime future; hosts own process-level termination.
/// # Errors
/// Returns HTTP/runtime errors or shutdown deadline expiry, preserving the first
/// peer failure when its drain also fails.
pub async fn serve<E, F>(
    listener: TcpListener,
    routes: Router,
    shutdown: CancellationToken,
    run: impl FnOnce(CancellationToken) -> F,
) -> Result<(), ServeError<E>>
where
    F: Future<Output = Result<(), E>>,
{
    let server =
        axum::serve(listener, routes).with_graceful_shutdown(shutdown.clone().cancelled_owned());
    let server = async { server.await.map_err(ServeError::Http) };
    let runtime = async {
        run(shutdown.clone())
            .await
            .map_err(ServeError::Application)?;
        shutdown.cancelled().await;
        Ok(())
    };
    tokio::pin!(server, runtime);
    tokio::select! {
        result = &mut server => {
            shutdown.cancel();
            let peer = tokio::time::timeout(Duration::from_secs(10), &mut runtime).await;
            result?; peer.map_err(ServeError::Shutdown)??;
        },
        result = &mut runtime => {
            shutdown.cancel();
            let peer = tokio::time::timeout(Duration::from_secs(10), &mut server).await;
            result?; peer.map_err(ServeError::Shutdown)??;
        },
        () = shutdown.cancelled() => {
            tokio::time::timeout(Duration::from_secs(10), async { tokio::try_join!(&mut server, &mut runtime) })
                .await.map_err(ServeError::Shutdown)??;
        },
    }
    Ok(())
}

//! BBS-to-BBS sync of public rooms over IP (stage 1).
//!
//! Each BBS serves its new public posts at [`server::POSTS_PATH`] and pulls
//! from every configured peer every `poll_secs`. The rules (which posts,
//! positions, site ID pinning) live in [`bbs_core::federation`]; this crate
//! is the HTTP transport, the poll loop and the configuration.
//!
//! See `docs/adr/0014-bbs-federation-over-ip.md`.

pub mod client;
pub mod config;
pub mod server;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bbs_core::federation::{FederationError, ImportReport, RoomCheck};
use bbs_core::BbsHost;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;

pub use config::{ConfigError, FederationConfig, Peer, PeerConfig, Validated};

/// Longest wait between polls of a failing peer. Kept short so sync resumes
/// soon after a sysop fixes the cause (for example `federation trust`).
const MAX_BACKOFF: Duration = Duration::from_secs(120);

/// How long [`FederationService::stop`] waits for each task.
const STOP_TIMEOUT: Duration = Duration::from_secs(5);

/// Why the service could not start.
#[derive(Debug, thiserror::Error)]
pub enum StartError {
    /// The configuration is wrong.
    #[error(transparent)]
    Config(#[from] ConfigError),
    /// The listen address could not be bound.
    #[error("federation: cannot listen on {addr}: {source}")]
    Bind {
        /// Address.
        addr: SocketAddr,
        /// Why.
        source: std::io::Error,
    },
    /// The HTTP client could not be built.
    #[error("federation: cannot build the HTTP client: {0}")]
    Client(#[from] reqwest::Error),
}

/// Check every listed room against the database. A Mail or staff-only room
/// is an error; a room that does not exist yet is a warning, and is skipped
/// until it does.
pub async fn check_rooms(host: &BbsHost, cfg: &Validated) -> Result<(), ConfigError> {
    for peer in &cfg.peers {
        for room in &peer.rooms {
            match host.federation_check_room(room).await? {
                RoomCheck::Shareable => {}
                RoomCheck::Missing => tracing::warn!(
                    peer = peer.name.as_str(),
                    "federation: room '{room}' does not exist here; it is skipped until it does"
                ),
                RoomCheck::NotShareable => {
                    return Err(ConfigError::RoomNotShareable {
                        peer: peer.name.as_str().to_owned(),
                        room: room.clone(),
                    });
                }
            }
        }
    }
    Ok(())
}

/// The running federation endpoint and poll loops.
pub struct FederationService {
    stop_tx: watch::Sender<bool>,
    tasks: Vec<JoinHandle<()>>,
    local_addr: SocketAddr,
}

impl FederationService {
    /// Check the rooms, then start serving on `cfg.listen` and polling each
    /// peer.
    pub async fn start(cfg: Validated, host: Arc<BbsHost>) -> Result<Self, StartError> {
        check_rooms(&host, &cfg).await?;
        let listener = TcpListener::bind(cfg.listen)
            .await
            .map_err(|source| StartError::Bind {
                addr: cfg.listen,
                source,
            })?;
        Self::start_on(listener, cfg, host)
    }

    fn start_on(
        listener: TcpListener,
        cfg: Validated,
        host: Arc<BbsHost>,
    ) -> Result<Self, StartError> {
        let local_addr = listener.local_addr().map_err(|source| StartError::Bind {
            addr: cfg.listen,
            source,
        })?;
        let client = client::Client::new()?;
        host.set_federation_rooms(cfg.rooms());
        let (stop_tx, stop_rx) = watch::channel(false);

        let credentials = server::Credentials::new(
            cfg.peers
                .iter()
                .map(|p| (p.name.as_str().to_owned(), p.secret.clone())),
        );
        let app = server::router(Arc::clone(&host), credentials);
        let mut shutdown = stop_rx.clone();
        let mut tasks = vec![tokio::spawn(async move {
            let serve = axum::serve(listener, app).with_graceful_shutdown(async move {
                let _ = shutdown.changed().await;
            });
            if let Err(e) = serve.await {
                tracing::error!("federation: server stopped: {e}");
            }
        })];

        let poll = Duration::from_secs(cfg.poll_secs);
        for peer in cfg.peers.iter().cloned() {
            tasks.push(tokio::spawn(poll_loop(
                Arc::clone(&host),
                client.clone(),
                peer,
                poll,
                stop_rx.clone(),
            )));
        }
        tracing::info!(
            site = cfg.site_name.as_str(),
            listen = %local_addr,
            peers = cfg.peers.len(),
            "federation: started"
        );
        Ok(Self {
            stop_tx,
            tasks,
            local_addr,
        })
    }

    /// The address actually listened on.
    #[must_use]
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Stop serving and polling. A poll in flight is abandoned; its batch
    /// is fetched again next time.
    pub async fn stop(self) {
        let _ = self.stop_tx.send(true);
        for mut task in self.tasks {
            if tokio::time::timeout(STOP_TIMEOUT, &mut task).await.is_err() {
                task.abort();
            }
        }
        tracing::info!("federation: stopped");
    }
}

/// Why one round with a peer failed.
#[derive(Debug, thiserror::Error)]
enum RoundError {
    #[error(transparent)]
    Fetch(#[from] client::FetchError),
    #[error(transparent)]
    Federation(#[from] FederationError),
    #[error("storage: {0}")]
    Storage(#[from] bbs_core::StoreError),
}

/// Fetch one batch from `peer` and store it.
async fn round(
    host: &BbsHost,
    client: &client::Client,
    peer: &Peer,
) -> Result<ImportReport, RoundError> {
    let name = peer.name.as_str();
    let site = host.federation_site().await?;
    let req = host.federation_request(name).await?;
    let batch = client.fetch(peer, &site.site_id, &req).await?;
    Ok(host.federation_import(name, &req, batch).await?)
}

async fn poll_loop(
    host: Arc<BbsHost>,
    client: client::Client,
    peer: Peer,
    poll: Duration,
    mut stop: watch::Receiver<bool>,
) {
    let name = peer.name.as_str();
    let mut backoff = poll;
    let mut failing: Option<String> = None;
    loop {
        let delay = match round(&host, &client, &peer).await {
            Ok(report) => {
                if failing.take().is_some() {
                    tracing::info!(peer = name, "federation: sync restored");
                }
                if report.first_contact {
                    tracing::info!(
                        peer = name,
                        "federation: first contact; posts made from now on will sync"
                    );
                }
                if report.imported > 0 || report.skipped > 0 {
                    tracing::info!(
                        peer = name,
                        imported = report.imported,
                        skipped = report.skipped,
                        "federation: received posts"
                    );
                }
                backoff = poll;
                if report.more {
                    Duration::ZERO
                } else {
                    poll
                }
            }
            Err(e) => {
                let message = e.to_string();
                if let Err(se) = host.federation_record_error(name, &message).await {
                    tracing::warn!(peer = name, "federation: cannot record error: {se}");
                }
                if failing.as_deref() != Some(message.as_str()) {
                    tracing::warn!(peer = name, "federation: {message}");
                }
                failing = Some(message);
                let delay = backoff;
                backoff = (backoff * 2).clamp(poll, MAX_BACKOFF.max(poll));
                delay
            }
        };
        tokio::select! {
            _ = stop.changed() => break,
            () = tokio::time::sleep(delay) => {}
        }
    }
}

#[cfg(test)]
mod tests;

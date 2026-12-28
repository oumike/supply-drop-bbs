//! Fetching a batch from a peer.

use std::time::Duration;

use bbs_core::federation::{ExportBatch, ExportRequest, PROTOCOL_VERSION};
use bbs_plugin_api::SiteId;

use crate::config::Peer;
use crate::server::{POSTS_PATH, SITE_HEADER, VERSION_HEADER};

/// Largest response body accepted. A full batch is 100 posts of at most
/// 4 KiB each; JSON escaping can multiply that several times over.
pub const MAX_BODY: usize = 4 * 1024 * 1024;

/// Longest error message kept from a peer's refusal.
const MAX_ERROR_MESSAGE: usize = 300;

/// Why a fetch failed.
#[derive(Debug, thiserror::Error)]
pub enum FetchError {
    /// The peer could not be reached, or the transfer failed.
    #[error("cannot reach peer: {0}")]
    Http(#[from] reqwest::Error),
    /// The peer answered with an error.
    #[error("peer refused the request ({status}): {message}")]
    Refused {
        /// HTTP status.
        status: u16,
        /// The peer's explanation, shortened.
        message: String,
    },
    /// The response was larger than [`MAX_BODY`].
    #[error("peer sent more than {MAX_BODY} bytes")]
    TooLarge,
    /// The response was not a valid batch.
    #[error("peer sent a malformed batch: {0}")]
    Malformed(#[from] serde_json::Error),
}

/// An HTTP client for talking to peers.
#[derive(Clone)]
pub(crate) struct Client {
    http: reqwest::Client,
}

impl Client {
    pub(crate) fn new() -> Result<Self, reqwest::Error> {
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(60))
            .redirect(reqwest::redirect::Policy::none())
            .user_agent(concat!("supply-drop-bbs/", env!("CARGO_PKG_VERSION")))
            .build()?;
        Ok(Self { http })
    }

    /// Ask `peer` for the batch described by `req`, presenting `site_id`.
    pub(crate) async fn fetch(
        &self,
        peer: &Peer,
        site_id: &SiteId,
        req: &ExportRequest,
    ) -> Result<ExportBatch, FetchError> {
        let mut query: Vec<(&str, String)> = vec![
            ("after", req.after.to_string()),
            ("limit", req.limit.to_string()),
        ];
        if let Some(epoch) = &req.epoch {
            query.push(("epoch", epoch.clone()));
        }
        let mut resp = self
            .http
            .get(format!("{}{POSTS_PATH}", peer.url))
            .bearer_auth(&peer.secret)
            .header(VERSION_HEADER, PROTOCOL_VERSION.to_string())
            .header(SITE_HEADER, site_id.as_str())
            .query(&query)
            .send()
            .await?;
        let status = resp.status();
        if !status.is_success() {
            let body = read_prefix(&mut resp, MAX_ERROR_MESSAGE * 4).await;
            let message: String = String::from_utf8_lossy(&body)
                .chars()
                .filter(|c| !c.is_control())
                .take(MAX_ERROR_MESSAGE)
                .collect();
            return Err(FetchError::Refused {
                status: status.as_u16(),
                message,
            });
        }
        if resp.content_length().is_some_and(|n| n > MAX_BODY as u64) {
            return Err(FetchError::TooLarge);
        }
        let body = read_capped(&mut resp, MAX_BODY).await?;
        Ok(serde_json::from_slice(&body)?)
    }
}

/// Read the body, failing once it passes `cap` bytes.
async fn read_capped(resp: &mut reqwest::Response, cap: usize) -> Result<Vec<u8>, FetchError> {
    let mut body = Vec::new();
    while let Some(chunk) = resp.chunk().await? {
        if body.len() + chunk.len() > cap {
            return Err(FetchError::TooLarge);
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

/// Read up to about `cap` bytes of the body, ignoring the rest and any error.
async fn read_prefix(resp: &mut reqwest::Response, cap: usize) -> Vec<u8> {
    let mut body = Vec::new();
    while body.len() < cap {
        match resp.chunk().await {
            Ok(Some(chunk)) => body.extend_from_slice(&chunk),
            _ => break,
        }
    }
    body.truncate(cap);
    body
}

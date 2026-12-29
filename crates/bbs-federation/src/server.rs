//! The federation endpoint that peers pull from.
//!
//! `GET /federation/v1/posts?epoch=E&after=N&limit=L` with
//! `Authorization: Bearer <secret>`, [`VERSION_HEADER`] and [`SITE_HEADER`].
//! The secret says which configured peer is calling; the site header carries
//! that peer's site ID, which the core pins.

use std::sync::Arc;

use axum::extract::{Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use bbs_core::federation::{ExportRequest, FederationError, MAX_BATCH, PROTOCOL_VERSION};
use bbs_core::BbsHost;
use bbs_plugin_api::SiteId;
use serde::Deserialize;
use subtle::ConstantTimeEq;

/// Path of the export endpoint.
pub const POSTS_PATH: &str = "/federation/v1/posts";
/// Header carrying the caller's protocol version.
pub const VERSION_HEADER: &str = "x-federation-version";
/// Header carrying the caller's site ID.
pub const SITE_HEADER: &str = "x-federation-site";

/// Configured peer names and their secrets.
#[derive(Clone)]
pub(crate) struct Credentials(Vec<(String, String)>);

impl Credentials {
    pub(crate) fn new(peers: impl IntoIterator<Item = (String, String)>) -> Self {
        Self(peers.into_iter().collect())
    }

    /// The peer whose secret is `presented`. Every secret is compared, so
    /// timing does not reveal which one matched or how much of it did.
    fn peer_for(&self, presented: &str) -> Option<&str> {
        let mut found = None;
        for (name, secret) in &self.0 {
            if bool::from(secret.as_bytes().ct_eq(presented.as_bytes())) {
                found = Some(name.as_str());
            }
        }
        found
    }
}

struct ServerState {
    host: Arc<BbsHost>,
    credentials: Credentials,
}

/// The router for the federation endpoint.
pub(crate) fn router(host: Arc<BbsHost>, credentials: Credentials) -> Router {
    Router::new()
        .route(POSTS_PATH, get(posts))
        .with_state(Arc::new(ServerState { host, credentials }))
}

#[derive(Deserialize)]
struct PostsQuery {
    epoch: Option<String>,
    #[serde(default)]
    after: i64,
    limit: Option<u32>,
}

async fn posts(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Query(q): Query<PostsQuery>,
) -> Response {
    let Some(peer) = bearer(&headers).and_then(|s| state.credentials.peer_for(s)) else {
        return (StatusCode::UNAUTHORIZED, "unknown or missing secret").into_response();
    };
    let version = headers
        .get(VERSION_HEADER)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse::<u32>().ok());
    match version {
        None => {
            return (StatusCode::BAD_REQUEST, "missing protocol version").into_response();
        }
        Some(v) if v > PROTOCOL_VERSION => {
            return (
                StatusCode::BAD_REQUEST,
                format!("this BBS speaks protocol version {PROTOCOL_VERSION}; you sent {v}"),
            )
                .into_response();
        }
        Some(_) => {}
    }
    let Some(caller) = headers
        .get(SITE_HEADER)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| SiteId::new(v.trim()).ok())
    else {
        return (StatusCode::BAD_REQUEST, "missing or malformed site ID").into_response();
    };
    let req = ExportRequest {
        epoch: q.epoch.filter(|e| !e.is_empty()),
        after: q.after,
        limit: q.limit.unwrap_or(MAX_BATCH),
    };
    match state.host.federation_export(peer, &caller, &req).await {
        Ok(batch) => Json(batch).into_response(),
        Err(FederationError::Pin(e)) => {
            // The caller logs this on its side; one line per poll here is noise.
            tracing::debug!(peer, "federation: refused a request: {e}");
            (StatusCode::CONFLICT, e.to_string()).into_response()
        }
        Err(FederationError::UnknownPeer(_)) => {
            (StatusCode::UNAUTHORIZED, "unknown or missing secret").into_response()
        }
        Err(e @ FederationError::Version { .. }) => {
            (StatusCode::BAD_REQUEST, e.to_string()).into_response()
        }
        Err(FederationError::Storage(e)) => {
            tracing::error!(peer, "federation: export failed: {e}");
            (StatusCode::INTERNAL_SERVER_ERROR, "internal error").into_response()
        }
    }
}

fn bearer(headers: &HeaderMap) -> Option<&str> {
    let value = headers.get(header::AUTHORIZATION)?.to_str().ok()?;
    let (scheme, token) = value.split_once(' ')?;
    scheme
        .eq_ignore_ascii_case("bearer")
        .then(|| token.trim())
        .filter(|t| !t.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_matching_secret_names_the_peer() {
        let c = Credentials::new([
            ("north".to_owned(), "a".repeat(32)),
            ("east".to_owned(), "b".repeat(32)),
        ]);
        assert_eq!(c.peer_for(&"b".repeat(32)), Some("east"));
        assert_eq!(c.peer_for(&"b".repeat(31)), None);
        assert_eq!(c.peer_for(""), None);
    }

    #[test]
    fn bearer_tokens_are_parsed() {
        let mut h = HeaderMap::new();
        assert_eq!(bearer(&h), None);
        h.insert(header::AUTHORIZATION, "Bearer  tok ".parse().unwrap());
        assert_eq!(bearer(&h), Some("tok"));
        h.insert(header::AUTHORIZATION, "Basic tok".parse().unwrap());
        assert_eq!(bearer(&h), None);
        h.insert(header::AUTHORIZATION, "Bearer ".parse().unwrap());
        assert_eq!(bearer(&h), None);
    }
}

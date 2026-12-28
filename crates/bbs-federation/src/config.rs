//! `[plugins.federation]` configuration and its startup checks.

use std::collections::HashSet;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use bbs_core::federation::FederationRooms;
use bbs_plugin_api::SiteName;
use serde::{Deserialize, Serialize};

/// Shortest accepted shared secret, in characters after trimming.
pub const MIN_SECRET_LEN: usize = 32;

/// Default seconds between polls of each peer.
pub const DEFAULT_POLL_SECS: u64 = 30;

/// `[plugins.federation]`.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct FederationConfig {
    /// Off unless set.
    #[serde(default)]
    pub enabled: bool,
    /// How this BBS identifies itself to peers.
    #[serde(default)]
    pub site_name: String,
    /// Address the federation endpoint listens on (LAN or VPN).
    #[serde(default = "default_listen")]
    pub listen: SocketAddr,
    /// Seconds between polls of each peer.
    #[serde(default = "default_poll_secs")]
    pub poll_secs: u64,
    /// The BBSes this one syncs with.
    #[serde(default)]
    pub peers: Vec<PeerConfig>,
}

impl Default for FederationConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            site_name: String::new(),
            listen: default_listen(),
            poll_secs: DEFAULT_POLL_SECS,
            peers: Vec::new(),
        }
    }
}

fn default_listen() -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], 8090))
}

fn default_poll_secs() -> u64 {
    DEFAULT_POLL_SECS
}

/// One `[[plugins.federation.peers]]` block.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PeerConfig {
    /// Label shown after the `@` on this BBS.
    pub name: String,
    /// Base URL of the peer's federation endpoint.
    pub url: String,
    /// File holding the secret shared with this peer.
    pub secret_file: PathBuf,
    /// Rooms to sync with this peer.
    #[serde(default)]
    pub rooms: Vec<String>,
}

/// A configuration problem found at startup.
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    /// A site name breaks the naming rules.
    #[error("federation: '{0}' is not a valid site name (1-12 characters: a-z, 0-9, -)")]
    BadSiteName(String),
    /// Two peers, or a peer and this site, share a name.
    #[error("federation: site name '{0}' is used more than once")]
    DuplicateSiteName(String),
    /// A peer URL is not `http://` or `https://`.
    #[error("federation: peer '{peer}' has url '{url}', which is not an http:// or https:// URL")]
    BadUrl {
        /// Peer name.
        peer: String,
        /// The URL given.
        url: String,
    },
    /// A secret file could not be read.
    #[error("federation: cannot read secret file {path} for peer '{peer}': {source}")]
    SecretUnreadable {
        /// Peer name.
        peer: String,
        /// File path.
        path: String,
        /// Why.
        source: std::io::Error,
    },
    /// Users other than the owner can read or change a secret file.
    #[error(
        "federation: secret file {path} for peer '{peer}' can be read or changed by other users; \
         run `chmod 600 {path}`"
    )]
    SecretPermissions {
        /// Peer name.
        peer: String,
        /// File path.
        path: String,
    },
    /// A secret is too short to be safe.
    #[error(
        "federation: the secret in {path} for peer '{peer}' is shorter than {MIN_SECRET_LEN} characters"
    )]
    SecretTooShort {
        /// Peer name.
        peer: String,
        /// File path.
        path: String,
    },
    /// Two peers were given the same secret, so a request could not be
    /// told apart.
    #[error("federation: peers '{0}' and '{1}' use the same secret; each peer needs its own")]
    SharedSecret(String, String),
    /// `poll_secs` is zero.
    #[error("federation: poll_secs must be at least 1")]
    BadPollSecs,
    /// A listed room is Mail or staff-only.
    #[error("federation: room '{room}' listed for peer '{peer}' is Mail or staff-only and cannot be shared")]
    RoomNotShareable {
        /// Peer name.
        peer: String,
        /// Room name.
        room: String,
    },
    /// The database could not be read during the checks.
    #[error("federation: {0}")]
    Storage(#[from] bbs_core::StoreError),
}

/// A peer after validation, with its secret loaded.
#[derive(Clone)]
pub struct Peer {
    /// Normalised site name.
    pub name: SiteName,
    /// Base URL without a trailing slash.
    pub url: String,
    /// Shared secret, trimmed.
    pub secret: String,
    /// Rooms listed for this peer.
    pub rooms: Vec<String>,
}

impl std::fmt::Debug for Peer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Peer")
            .field("name", &self.name)
            .field("url", &self.url)
            .field("secret", &"<redacted>")
            .field("rooms", &self.rooms)
            .finish()
    }
}

/// A validated `[plugins.federation]`.
#[derive(Debug, Clone)]
pub struct Validated {
    /// This BBS's site name.
    pub site_name: SiteName,
    /// Listen address.
    pub listen: SocketAddr,
    /// Seconds between polls.
    pub poll_secs: u64,
    /// Peers, with secrets loaded.
    pub peers: Vec<Peer>,
}

impl Validated {
    /// The room lists in the form the core expects.
    #[must_use]
    pub fn rooms(&self) -> FederationRooms {
        FederationRooms::new(
            self.peers
                .iter()
                .map(|p| (p.name.as_str().to_owned(), p.rooms.clone())),
        )
    }
}

impl FederationConfig {
    /// Check everything that does not need the database: names, URLs and
    /// secrets. Room checks need the database; see
    /// [`crate::check_rooms`].
    pub fn validate(&self) -> Result<Validated, ConfigError> {
        let site_name = parse_name(&self.site_name)?;
        if self.poll_secs == 0 {
            return Err(ConfigError::BadPollSecs);
        }
        let mut seen = HashSet::from([site_name.as_str().to_owned()]);
        let mut peers: Vec<Peer> = Vec::with_capacity(self.peers.len());
        for p in &self.peers {
            let name = parse_name(&p.name)?;
            if !seen.insert(name.as_str().to_owned()) {
                return Err(ConfigError::DuplicateSiteName(name.as_str().to_owned()));
            }
            let url = p.url.trim().trim_end_matches('/').to_owned();
            if !(url.starts_with("http://") || url.starts_with("https://"))
                || reqwest::Url::parse(&url).is_err()
            {
                return Err(ConfigError::BadUrl {
                    peer: name.as_str().to_owned(),
                    url: p.url.clone(),
                });
            }
            let secret = read_secret(name.as_str(), &p.secret_file)?;
            if let Some(other) = peers.iter().find(|o| o.secret == secret) {
                return Err(ConfigError::SharedSecret(
                    other.name.as_str().to_owned(),
                    name.as_str().to_owned(),
                ));
            }
            peers.push(Peer {
                name,
                url,
                secret,
                rooms: p.rooms.clone(),
            });
        }
        Ok(Validated {
            site_name,
            listen: self.listen,
            poll_secs: self.poll_secs,
            peers,
        })
    }
}

fn parse_name(raw: &str) -> Result<SiteName, ConfigError> {
    SiteName::new(raw).map_err(|_| ConfigError::BadSiteName(raw.to_owned()))
}

fn read_secret(peer: &str, path: &Path) -> Result<String, ConfigError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let meta = std::fs::metadata(path).map_err(|source| ConfigError::SecretUnreadable {
            peer: peer.to_owned(),
            path: path.display().to_string(),
            source,
        })?;
        if meta.permissions().mode() & 0o077 != 0 {
            return Err(ConfigError::SecretPermissions {
                peer: peer.to_owned(),
                path: path.display().to_string(),
            });
        }
    }
    let raw = std::fs::read_to_string(path).map_err(|source| ConfigError::SecretUnreadable {
        peer: peer.to_owned(),
        path: path.display().to_string(),
        source,
    })?;
    let secret = raw.trim();
    if secret.chars().count() < MIN_SECRET_LEN {
        return Err(ConfigError::SecretTooShort {
            peer: peer.to_owned(),
            path: path.display().to_string(),
        });
    }
    Ok(secret.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn secret_file(dir: &tempfile::TempDir, name: &str, body: &str) -> PathBuf {
        use std::os::unix::fs::PermissionsExt as _;
        let p = dir.path().join(name);
        std::fs::write(&p, body).unwrap();
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o600)).unwrap();
        p
    }

    fn cfg(peers: Vec<PeerConfig>) -> FederationConfig {
        FederationConfig {
            enabled: true,
            site_name: "south".into(),
            peers,
            ..FederationConfig::default()
        }
    }

    fn peer(name: &str, secret_file: PathBuf) -> PeerConfig {
        PeerConfig {
            name: name.into(),
            url: "http://10.0.0.1:8090/".into(),
            secret_file,
            rooms: vec!["Lobby".into()],
        }
    }

    const GOOD: &str = "0123456789abcdef0123456789abcdef\n";

    #[test]
    fn a_good_config_loads_and_trims() {
        let dir = tempfile::tempdir().unwrap();
        let v = cfg(vec![peer("North", secret_file(&dir, "n", GOOD))])
            .validate()
            .unwrap();
        assert_eq!(v.peers[0].name.as_str(), "north");
        assert_eq!(v.peers[0].url, "http://10.0.0.1:8090");
        assert_eq!(v.peers[0].secret, GOOD.trim());
        assert!(!format!("{v:?}").contains(GOOD.trim()));
    }

    #[test]
    fn bad_and_duplicate_names_are_refused() {
        let dir = tempfile::tempdir().unwrap();
        let s = secret_file(&dir, "n", GOOD);
        let err = cfg(vec![peer("way-too-long-a-name", s.clone())]).validate();
        assert!(matches!(err, Err(ConfigError::BadSiteName(_))));
        let err = cfg(vec![peer("SOUTH", s)]).validate();
        assert!(matches!(err, Err(ConfigError::DuplicateSiteName(n)) if n == "south"));
        let mut c = cfg(vec![]);
        c.site_name = String::new();
        assert!(matches!(c.validate(), Err(ConfigError::BadSiteName(_))));
    }

    #[test]
    fn secrets_must_be_readable_long_and_distinct() {
        let dir = tempfile::tempdir().unwrap();
        let err = cfg(vec![peer("north", dir.path().join("missing"))]).validate();
        assert!(matches!(err, Err(ConfigError::SecretUnreadable { .. })));
        let short = secret_file(&dir, "s", "  short  \n");
        let err = cfg(vec![peer("north", short)]).validate();
        assert!(matches!(err, Err(ConfigError::SecretTooShort { .. })));
        let a = secret_file(&dir, "a", GOOD);
        let b = secret_file(&dir, "b", GOOD);
        let err = cfg(vec![peer("north", a), peer("east", b)]).validate();
        assert!(matches!(err, Err(ConfigError::SharedSecret(..))));
    }

    #[test]
    fn a_secret_others_can_read_is_refused() {
        use std::os::unix::fs::PermissionsExt as _;
        let dir = tempfile::tempdir().unwrap();
        let s = secret_file(&dir, "n", GOOD);
        std::fs::set_permissions(&s, std::fs::Permissions::from_mode(0o640)).unwrap();
        let err = cfg(vec![peer("north", s)]).validate();
        assert!(
            matches!(err, Err(ConfigError::SecretPermissions { .. })),
            "{err:?}"
        );
    }

    #[test]
    fn urls_must_be_http() {
        let dir = tempfile::tempdir().unwrap();
        let mut p = peer("north", secret_file(&dir, "n", GOOD));
        p.url = "10.0.0.1:8090".into();
        assert!(matches!(
            cfg(vec![p]).validate(),
            Err(ConfigError::BadUrl { .. })
        ));
    }
}

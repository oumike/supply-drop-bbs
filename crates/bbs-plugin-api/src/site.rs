//! Identity across federated BBS sites.
//!
//! Two Supply Drop BBS instances can share public rooms (see
//! `docs/notes/bbs-federation-design.md`). Usernames are only unique within
//! one BBS, so `alice` here and `alice` on another site are different people.
//! These types keep that distinction in the type system:
//!
//! - [`SiteId`]: the hidden, stable identifier of a BBS. Never shown to users.
//! - [`SiteName`]: the short readable label a sysop gives a peer (`north`).
//! - [`Author`]: who wrote a message — a username plus, for a remote post,
//!   the site it came from. An `Author` cannot be compared with a bare
//!   [`Username`], so a check such as "is this the caller's own message?"
//!   has to say which site it means.
//! - [`UserAddress`]: what a user types to name someone (`alice` or
//!   `alice@north`).

use crate::Username;
use serde::{Deserialize, Serialize};
use std::fmt;
use std::str::FromStr;

/// The hidden, stable identifier of a BBS site.
///
/// Generated once per BBS (randomly) and kept in its database. A user's full
/// identity is username + site ID. It is an identifier, not a secret.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct SiteId(String);

impl SiteId {
    /// Maximum length of a site ID.
    pub const MAX_LEN: usize = 64;

    /// Validate and wrap a site ID: 1-64 characters of `0-9`, `a-z` or `-`.
    pub fn new(raw: impl Into<String>) -> Result<Self, InvalidSiteId> {
        let raw = raw.into();
        if raw.is_empty()
            || raw.len() > Self::MAX_LEN
            || !raw
                .bytes()
                .all(|b| b.is_ascii_digit() || b.is_ascii_lowercase() || b == b'-')
        {
            return Err(InvalidSiteId(raw));
        }
        Ok(Self(raw))
    }

    /// Borrow the ID.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for SiteId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<SiteId> for String {
    fn from(value: SiteId) -> Self {
        value.0
    }
}

impl TryFrom<String> for SiteId {
    type Error = InvalidSiteId;
    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

/// A malformed [`SiteId`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid site ID {0:?}")]
pub struct InvalidSiteId(pub String);

/// The readable name of a site: the `north` in `alice@north`.
///
/// 1-12 characters of `a-z`, `0-9` and `-`. Kept short because it is spent in
/// every radio reply that shows a remote sender.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct SiteName(String);

impl SiteName {
    /// Maximum length of a site name.
    pub const MAX_LEN: usize = 12;

    /// Validate a site name. Upper-case input is lowered.
    pub fn new(raw: impl Into<String>) -> Result<Self, InvalidSiteName> {
        let raw = raw.into().to_ascii_lowercase();
        if raw.is_empty() || raw.len() > Self::MAX_LEN {
            return Err(InvalidSiteName(raw));
        }
        if !raw
            .bytes()
            .all(|b| b.is_ascii_digit() || b.is_ascii_lowercase() || b == b'-')
        {
            return Err(InvalidSiteName(raw));
        }
        Ok(Self(raw))
    }

    /// Borrow the name.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for SiteName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<SiteName> for String {
    fn from(value: SiteName) -> Self {
        value.0
    }
}

impl TryFrom<String> for SiteName {
    type Error = InvalidSiteName;
    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

/// A malformed [`SiteName`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid site name {0:?}: use 1-12 characters of a-z, 0-9 and -")]
pub struct InvalidSiteName(pub String);

/// Where a remote post came from.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RemoteOrigin {
    /// The site's hidden ID. This is what identity checks compare.
    pub site_id: SiteId,
    /// The site's current display name, if this BBS still knows the site.
    /// Display only; never compared.
    pub label: Option<SiteName>,
}

/// Who wrote a message.
///
/// Equality and hashing use the username and the site ID only; the site's
/// display label is ignored, so renaming a peer changes nothing but the text
/// users see.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Author {
    username: Username,
    origin: Option<RemoteOrigin>,
}

impl Author {
    /// A user of this BBS.
    #[must_use]
    pub fn local(username: Username) -> Self {
        Self {
            username,
            origin: None,
        }
    }

    /// A user of another site.
    #[must_use]
    pub fn remote(username: Username, site_id: SiteId, label: Option<SiteName>) -> Self {
        Self {
            username,
            origin: Some(RemoteOrigin { site_id, label }),
        }
    }

    /// The username part, without any site. On its own this does not
    /// identify a person; use [`Author::is_local_user`] for identity checks.
    #[must_use]
    pub fn username(&self) -> &Username {
        &self.username
    }

    /// `None` for a local author.
    #[must_use]
    pub fn origin(&self) -> Option<&RemoteOrigin> {
        self.origin.as_ref()
    }

    /// The site ID of a remote author.
    #[must_use]
    pub fn site_id(&self) -> Option<&SiteId> {
        self.origin.as_ref().map(|o| &o.site_id)
    }

    /// `true` for a user of this BBS.
    #[must_use]
    pub fn is_local(&self) -> bool {
        self.origin.is_none()
    }

    /// `true` only if this is the local user `user` — never for a remote
    /// namesake.
    #[must_use]
    pub fn is_local_user(&self, user: &Username) -> bool {
        self.origin.is_none() && &self.username == user
    }

    /// The local username, or `None` for a remote author.
    #[must_use]
    pub fn local_username(&self) -> Option<&Username> {
        if self.origin.is_none() {
            Some(&self.username)
        } else {
            None
        }
    }

    /// The key a block on this author is stored under: `alice` for a local
    /// user, `alice@<site ID>` for a remote one. Usernames cannot contain
    /// `@`, so the two forms never collide.
    #[must_use]
    pub fn block_key(&self) -> String {
        match &self.origin {
            None => self.username.as_str().to_owned(),
            Some(o) => format!("{}@{}", self.username.as_str(), o.site_id.as_str()),
        }
    }

    /// Consume into the username, keeping only local authors.
    #[must_use]
    pub fn into_local_username(self) -> Option<Username> {
        if self.origin.is_none() {
            Some(self.username)
        } else {
            None
        }
    }
}

impl PartialEq for Author {
    fn eq(&self, other: &Self) -> bool {
        self.username == other.username && self.site_id() == other.site_id()
    }
}

impl Eq for Author {}

impl std::hash::Hash for Author {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.username.hash(state);
        self.site_id().hash(state);
    }
}

impl fmt::Display for Author {
    /// `alice`, `alice@north`, or `alice@?` for a site this BBS no longer
    /// knows by name.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.origin {
            None => f.write_str(self.username.as_str()),
            Some(RemoteOrigin { label: Some(l), .. }) => {
                write!(f, "{}@{}", self.username.as_str(), l.as_str())
            }
            Some(RemoteOrigin { label: None, .. }) => write!(f, "{}@?", self.username.as_str()),
        }
    }
}

/// A user as typed: `alice` (this BBS) or `alice@north` (a peer site).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct UserAddress {
    /// The username part.
    pub username: Username,
    /// The site part, if any.
    pub site: Option<SiteName>,
}

impl UserAddress {
    /// A local user.
    #[must_use]
    pub fn local(username: Username) -> Self {
        Self {
            username,
            site: None,
        }
    }
}

impl From<Username> for UserAddress {
    fn from(username: Username) -> Self {
        Self::local(username)
    }
}

impl fmt::Display for UserAddress {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.site {
            None => f.write_str(self.username.as_str()),
            Some(s) => write!(f, "{}@{}", self.username.as_str(), s.as_str()),
        }
    }
}

/// Why a [`UserAddress`] failed to parse.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum InvalidUserAddress {
    /// The username part is invalid.
    #[error(transparent)]
    Username(#[from] crate::identity::InvalidUsername),
    /// The site part is invalid.
    #[error(transparent)]
    Site(#[from] InvalidSiteName),
}

impl FromStr for UserAddress {
    type Err = InvalidUserAddress;

    /// Accepts `alice`, `@alice`, `alice@north` and `@alice@north`.
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let s = s.strip_prefix('@').unwrap_or(s);
        match s.split_once('@') {
            None => Ok(Self::local(Username::new(s)?)),
            Some((user, site)) => Ok(Self {
                username: Username::new(user)?,
                site: Some(SiteName::new(site)?),
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn u(s: &str) -> Username {
        Username::new(s).unwrap()
    }

    fn id(s: &str) -> SiteId {
        SiteId::new(s).unwrap()
    }

    #[test]
    fn site_name_rules() {
        assert_eq!(SiteName::new("North").unwrap().as_str(), "north");
        for bad in ["", "thirteenchars", "a_b", "a.b", "a b", "nörth"] {
            assert!(SiteName::new(bad).is_err(), "{bad:?}");
        }
        assert!(SiteName::new("a-1").is_ok());
    }

    #[test]
    fn local_and_remote_namesakes_differ() {
        let local = Author::local(u("alice"));
        let remote = Author::remote(u("alice"), id("abc"), SiteName::new("north").ok());
        assert_ne!(local, remote);
        assert!(local.is_local_user(&u("alice")));
        assert!(!remote.is_local_user(&u("alice")));
        assert_ne!(local.block_key(), remote.block_key());
    }

    #[test]
    fn label_is_display_only() {
        let a = Author::remote(u("alice"), id("abc"), SiteName::new("north").ok());
        let b = Author::remote(u("alice"), id("abc"), SiteName::new("nord").ok());
        assert_eq!(a, b);
        assert_eq!(a.block_key(), b.block_key());
        assert_eq!(a.to_string(), "alice@north");
        assert_eq!(b.to_string(), "alice@nord");
        assert_eq!(
            Author::remote(u("alice"), id("abc"), None).to_string(),
            "alice@?"
        );
    }

    #[test]
    fn user_address_parsing() {
        let a: UserAddress = "@Alice@North".parse().unwrap();
        assert_eq!(a.username, u("alice"));
        assert_eq!(a.site, SiteName::new("north").ok());
        let b: UserAddress = "alice".parse().unwrap();
        assert_eq!(b.site, None);
        assert!("alice@".parse::<UserAddress>().is_err());
        assert!("alice@a@b".parse::<UserAddress>().is_err());
    }
}

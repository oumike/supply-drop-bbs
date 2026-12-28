//! BBS-to-BBS sync (federation), stage 1: the rules.
//!
//! This module decides what a peer may read and what a peer may write. The
//! HTTP server, client and poll loop live in the `bbs-federation` crate,
//! which only moves [`ExportRequest`] and [`ExportBatch`] values around;
//! the types here have no HTTP in them so a later stage can carry them over
//! radio instead.
//!
//! The exchange, from the caller's side:
//!
//! 1. [`BbsHost::federation_request`] says what to ask a peer for.
//! 2. The peer answers with [`BbsHost::federation_export`].
//! 3. The caller stores the answer with [`BbsHost::federation_import`].
//!
//! Both sides pin each other's site ID on every exchange. See
//! `docs/notes/bbs-federation-design.md`.

use crate::{
    db::{ImportPost, PinError, RoomStore, SiteMeta, StoreError},
    host::BbsHost,
    ids::RoomId,
    message::Message,
    room::Room,
    timestamp::Timestamp,
};
use bbs_plugin_api::{
    Author, DomainEvent, MessageRecipient, PermissionLevel, SiteId, SiteName, Username,
};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use tracing::warn;

/// Protocol version spoken by this build.
pub const PROTOCOL_VERSION: u32 = 1;

/// Most posts in one batch.
pub const MAX_BATCH: u32 = 100;

/// Longest accepted post `uid`.
const MAX_UID_LEN: usize = 64;

/// Log rows read per step while scanning for exportable posts.
const SCAN_STEP: u32 = 500;

/// The room with this ID is Mail; it is never shared.
const MAIL_ROOM_ID: RoomId = RoomId::new(2);

/// What to ask a peer for.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExportRequest {
    /// The peer's epoch as the caller last saw it. `None` on first contact
    /// or after `federation trust`.
    pub epoch: Option<String>,
    /// Last position the caller has read up to.
    pub after: i64,
    /// Most posts wanted. `0` asks only for the head (first contact).
    pub limit: u32,
}

/// One post in a batch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WirePost {
    /// The post's global identity.
    pub uid: String,
    /// Room name; rooms are matched by name.
    pub room: String,
    /// Author's username on the sending site.
    pub username: String,
    /// Original time (RFC 3339).
    pub timestamp: String,
    /// Message text.
    pub content: String,
}

/// A peer's answer to an [`ExportRequest`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExportBatch {
    /// Protocol version of the sender.
    pub version: u32,
    /// Site ID of the sender.
    pub site_id: SiteId,
    /// The sender's current epoch.
    pub epoch: String,
    /// The newest position in the sender's log.
    pub head: i64,
    /// The last position scanned; the caller stores this.
    pub scanned_to: i64,
    /// `true`: ask again straight away.
    pub more: bool,
    /// The posts, oldest first.
    pub posts: Vec<WirePost>,
}

/// Configured peers and the rooms listed for each. Room names match
/// without regard to case, as they do everywhere else.
#[derive(Debug, Clone, Default)]
pub struct FederationRooms {
    /// Peer name → lowercased room name → room name as configured.
    by_peer: HashMap<String, HashMap<String, String>>,
    /// Every listed room, lowercased.
    all: HashSet<String>,
}

impl FederationRooms {
    /// Build from `(peer name, listed rooms)` pairs.
    pub fn new<I, R>(peers: I) -> Self
    where
        I: IntoIterator<Item = (String, R)>,
        R: IntoIterator<Item = String>,
    {
        let by_peer: HashMap<String, HashMap<String, String>> = peers
            .into_iter()
            .map(|(name, rooms)| {
                let rooms = rooms.into_iter().map(|r| (r.to_lowercase(), r)).collect();
                (name, rooms)
            })
            .collect();
        let all = by_peer.values().flat_map(|r| r.keys().cloned()).collect();
        Self { by_peer, all }
    }

    fn peer_names(&self) -> Vec<String> {
        self.by_peer.keys().cloned().collect()
    }

    fn lists(&self, peer: &str, room: &str) -> bool {
        self.by_peer
            .get(peer)
            .is_some_and(|r| r.contains_key(&room.to_lowercase()))
    }
}

/// Whether a room may be shared at all: not Mail, and not staff-only.
pub fn is_shareable(room: &Room) -> bool {
    room.id != MAIL_ROOM_ID && room.min_permission_level < PermissionLevel::Aide
}

/// What a room name listed in the config refers to here.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RoomCheck {
    /// A room that can be shared.
    Shareable,
    /// No room of that name exists.
    Missing,
    /// Mail, or a staff-only room.
    NotShareable,
}

/// Why an exchange with a peer was refused.
#[derive(Debug, thiserror::Error)]
pub enum FederationError {
    /// No peer of this name is configured.
    #[error("no peer named '{0}' is configured")]
    UnknownPeer(String),
    /// The peer's site ID could not be pinned.
    #[error(transparent)]
    Pin(#[from] PinError),
    /// The peer speaks a newer protocol.
    #[error("peer '{peer}' speaks protocol version {version}; this BBS speaks {PROTOCOL_VERSION}")]
    Version {
        /// Peer name.
        peer: String,
        /// Its version.
        version: u32,
    },
    /// Storage failure.
    #[error("storage: {0}")]
    Storage(#[from] StoreError),
}

/// What [`BbsHost::federation_import`] did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ImportReport {
    /// New posts stored.
    pub imported: usize,
    /// Posts skipped (rejected, or for a room not shared here).
    pub skipped: u64,
    /// `true` if this was first contact: only the head was stored.
    pub first_contact: bool,
    /// `true`: ask again straight away.
    pub more: bool,
}

/// One row of `federation status`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerStatus {
    /// Stored state; default if the peer has never synced.
    pub state: crate::db::PeerState,
    /// Listed rooms that do not exist here, or cannot be shared.
    pub missing_rooms: Vec<String>,
}

fn valid_uid(uid: &str) -> bool {
    !uid.is_empty()
        && uid.len() <= MAX_UID_LEN
        && uid.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
}

impl BbsHost {
    /// Set the configured peers and their rooms. Posts in a room listed for
    /// any peer are logged for sync from then on.
    pub fn set_federation_rooms(&self, rooms: FederationRooms) {
        *self
            .federation_rooms
            .write()
            .unwrap_or_else(|e| e.into_inner()) = rooms;
    }

    fn federation_snapshot(&self) -> FederationRooms {
        self.federation_rooms
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Whether a post to `room_id` must be logged for sync.
    pub(crate) async fn is_room_shared(&self, room_id: RoomId) -> Result<bool, StoreError> {
        let listed = {
            let rooms = self
                .federation_rooms
                .read()
                .unwrap_or_else(|e| e.into_inner());
            if rooms.all.is_empty() {
                return Ok(false);
            }
            rooms.all.clone()
        };
        Ok(RoomStore::get_by_id(&self.db, room_id)
            .await?
            .is_some_and(|r| is_shareable(&r) && listed.contains(&r.name.to_lowercase())))
    }

    /// What the room called `name` is, for checking the config at startup.
    pub async fn federation_check_room(&self, name: &str) -> Result<RoomCheck, StoreError> {
        Ok(match RoomStore::get_by_name(&self.db, name).await? {
            None => RoomCheck::Missing,
            Some(r) if is_shareable(&r) => RoomCheck::Shareable,
            Some(_) => RoomCheck::NotShareable,
        })
    }

    /// This BBS's site ID and epoch.
    pub async fn federation_site(&self) -> Result<SiteMeta, StoreError> {
        self.db.site_meta().await
    }

    /// What to ask peer `peer` for next.
    pub async fn federation_request(&self, peer: &str) -> Result<ExportRequest, StoreError> {
        let state = self.db.peer_state(peer).await?;
        Ok(
            match state.and_then(|s| s.position.map(|p| (p, s.remote_epoch))) {
                None => ExportRequest {
                    epoch: None,
                    after: 0,
                    limit: 0,
                },
                Some((after, epoch)) => ExportRequest {
                    epoch,
                    after,
                    limit: MAX_BATCH,
                },
            },
        )
    }

    /// Serve a request from peer `peer`, which presented `caller`.
    ///
    /// The caller must already be authenticated as `peer`. Only local posts
    /// in rooms listed for `peer` that can still be shared are returned.
    pub async fn federation_export(
        &self,
        peer: &str,
        caller: &SiteId,
        req: &ExportRequest,
    ) -> Result<ExportBatch, FederationError> {
        let rooms = self.federation_snapshot();
        if !rooms.by_peer.contains_key(peer) {
            return Err(FederationError::UnknownPeer(peer.to_owned()));
        }
        self.db
            .pin_peer(peer, caller, &rooms.peer_names())
            .await??;
        let meta = self.db.site_meta().await?;
        // Read the head first: rows above it may still be committing.
        let head = self.db.sync_log_head().await?;
        let after = if req.epoch.as_deref() == Some(meta.epoch.as_str()) {
            req.after.clamp(0, head)
        } else {
            0
        };
        let limit = req.limit.min(MAX_BATCH) as usize;
        let mut batch = ExportBatch {
            version: PROTOCOL_VERSION,
            site_id: meta.site_id,
            epoch: meta.epoch,
            head,
            scanned_to: head,
            more: false,
            posts: Vec::new(),
        };
        if limit == 0 {
            return Ok(batch);
        }

        let shareable: HashMap<RoomId, bool> = RoomStore::list_in_order(&self.db)
            .await?
            .iter()
            .map(|r| (r.id, is_shareable(r)))
            .collect();
        let mut cursor = after;
        'scan: while cursor < head {
            let rows = self.db.local_log_rows(cursor, head, SCAN_STEP).await?;
            if rows.is_empty() {
                break;
            }
            for row in rows {
                cursor = row.seq;
                let Some(m) = row.message else { continue };
                if !shareable.get(&m.room_id).copied().unwrap_or(false)
                    || !rooms.lists(peer, &m.room_name)
                {
                    continue;
                }
                batch.posts.push(WirePost {
                    uid: row.uid,
                    room: m.room_name,
                    username: m.sender,
                    timestamp: m.timestamp,
                    content: m.content,
                });
                if batch.posts.len() == limit {
                    break 'scan;
                }
            }
        }
        batch.scanned_to = cursor.max(after);
        if batch.posts.len() == limit && cursor < head {
            batch.more = true;
        } else {
            batch.scanned_to = head;
        }
        Ok(batch)
    }

    /// Store `batch`, received from peer `peer` in answer to `req`.
    ///
    /// The posts' origin is the site ID pinned for `peer`, never anything in
    /// the posts. On first contact nothing is imported: only the peer's head
    /// is stored, so a new peer gets no backlog.
    pub async fn federation_import(
        &self,
        peer: &str,
        req: &ExportRequest,
        batch: ExportBatch,
    ) -> Result<ImportReport, FederationError> {
        if batch.version > PROTOCOL_VERSION {
            return Err(FederationError::Version {
                peer: peer.to_owned(),
                version: batch.version,
            });
        }
        let rooms = self.federation_snapshot();
        if !rooms.by_peer.contains_key(peer) {
            return Err(FederationError::UnknownPeer(peer.to_owned()));
        }
        self.db
            .pin_peer(peer, &batch.site_id, &rooms.peer_names())
            .await??;
        if req.limit == 0 {
            let first_contact = self
                .db
                .peer_state(peer)
                .await?
                .is_none_or(|s| s.position.is_none());
            if first_contact {
                self.db
                    .import_batch(peer, &batch.site_id, &[], 0, &batch.epoch, batch.head)
                    .await?;
            }
            // Otherwise pinning found the peer under an earlier name and
            // kept its position: ask again from there.
            return Ok(ImportReport {
                first_contact,
                more: !first_contact,
                ..ImportReport::default()
            });
        }

        let local_rooms: HashMap<String, Room> = RoomStore::list_in_order(&self.db)
            .await?
            .into_iter()
            .filter(is_shareable)
            .map(|r| (r.name.to_lowercase(), r))
            .collect();
        let now = Timestamp::now();
        let mut posts = Vec::with_capacity(batch.posts.len());
        let mut skipped = 0u64;
        for p in batch.posts {
            match self::check_post(peer, &rooms, &local_rooms, now, p) {
                Ok(post) => posts.push(post),
                Err(why) => {
                    warn!(peer, %why, "skipped a post received from a peer");
                    skipped += 1;
                }
            }
        }
        let imported = self
            .db
            .import_batch(
                peer,
                &batch.site_id,
                &posts,
                skipped,
                &batch.epoch,
                batch.scanned_to,
            )
            .await?;
        let label = SiteName::new(peer).ok();
        for i in &imported {
            let _ = self.events_tx.send(DomainEvent::MessagePosted {
                sender: Author::remote(i.sender.clone(), batch.site_id.clone(), label.clone()),
                recipient: MessageRecipient::Room(i.room_id.as_i64().to_string()),
                message_id: i.message_id.as_i64() as u64,
            });
        }
        Ok(ImportReport {
            imported: imported.len(),
            skipped,
            first_contact: false,
            more: batch.more,
        })
    }

    /// Record a failed exchange with `peer` for `federation status`.
    pub async fn federation_record_error(&self, peer: &str, error: &str) -> Result<(), StoreError> {
        self.db.record_peer_error(peer, error).await
    }

    /// Stored state of every configured peer, with the rooms listed for it
    /// that this BBS cannot share.
    pub async fn federation_status(&self) -> Result<Vec<PeerStatus>, StoreError> {
        federation_status(&self.db, &self.federation_snapshot()).await
    }
}

/// `federation status` against a database, for the one-shot CLI.
pub async fn federation_status(
    db: &crate::db::Database,
    rooms: &FederationRooms,
) -> Result<Vec<PeerStatus>, StoreError> {
    let shareable: HashSet<String> = RoomStore::list_in_order(db)
        .await?
        .into_iter()
        .filter(is_shareable)
        .map(|r| r.name.to_lowercase())
        .collect();
    let mut names = rooms.peer_names();
    names.sort();
    let mut out = Vec::with_capacity(names.len());
    for name in names {
        let state = db
            .peer_state(&name)
            .await?
            .unwrap_or_else(|| crate::db::PeerState {
                name: name.clone(),
                ..Default::default()
            });
        let mut missing_rooms: Vec<String> = rooms.by_peer[&name]
            .iter()
            .filter(|(lower, _)| !shareable.contains(*lower))
            .map(|(_, configured)| configured.clone())
            .collect();
        missing_rooms.sort();
        out.push(PeerStatus {
            state,
            missing_rooms,
        });
    }
    Ok(out)
}

fn check_post(
    peer: &str,
    rooms: &FederationRooms,
    local_rooms: &HashMap<String, Room>,
    now: Timestamp,
    p: WirePost,
) -> Result<ImportPost, String> {
    if !valid_uid(&p.uid) {
        return Err("malformed uid".into());
    }
    if !rooms.lists(peer, &p.room) {
        return Err(format!("room '{}' is not shared with this peer", p.room));
    }
    let room = local_rooms
        .get(&p.room.to_lowercase())
        .ok_or_else(|| format!("room '{}' does not exist here or is staff-only", p.room))?;
    let sender = Username::new(p.username.as_str())
        .map_err(|e| format!("invalid username '{}': {e}", p.username))?;
    Message::validate_content(&p.content).map_err(|e| format!("invalid content: {e}"))?;
    let timestamp = Timestamp::parse_rfc3339(&p.timestamp)
        .map_err(|e| format!("invalid timestamp: {e}"))?
        .min(now);
    Ok(ImportPost {
        uid: p.uid,
        room_id: room.id,
        sender,
        content: p.content,
        timestamp,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        db::{Database, MessageStore, UserStore},
        host::AccessPolicy,
    };
    use bbs_plugin_api::{host::Host, Command, Response, SessionId, UserAddress};
    use std::sync::Arc;
    use tempfile::NamedTempFile;

    struct Site {
        host: Arc<BbsHost>,
        id: SiteId,
        _file: NamedTempFile,
    }

    /// A BBS whose peers are `peers` (name, rooms), with an open access
    /// policy so new users can post straight away.
    async fn site(peers: &[(&str, &[&str])]) -> Site {
        let file = NamedTempFile::new().unwrap();
        let db = Database::open(&file.path().to_string_lossy())
            .await
            .unwrap();
        let policy = AccessPolicy {
            require_verify: false,
            guest_room_name: None,
        };
        let host = Arc::new(BbsHost::with_config(db, None, true, policy, None));
        configure(&host, peers);
        let id = host.federation_site().await.unwrap().site_id;
        Site {
            host,
            id,
            _file: file,
        }
    }

    fn configure(host: &BbsHost, peers: &[(&str, &[&str])]) {
        host.set_federation_rooms(FederationRooms::new(peers.iter().map(|(n, r)| {
            (
                (*n).to_owned(),
                r.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>(),
            )
        })));
    }

    /// Register `name`; the first user of a site is its sysop.
    async fn user(s: &Site, name: &str) -> SessionId {
        let sid = s.host.create_session("test").await.unwrap();
        for c in [
            Command::Register {
                username: name.into(),
            },
            Command::WorkflowReply {
                reply: "password1".into(),
            },
            Command::WorkflowReply {
                reply: "password1".into(),
            },
        ] {
            s.host.process_command(sid, c).await.unwrap();
        }
        sid
    }

    async fn run(s: &Site, sid: SessionId, c: Command) -> Response {
        s.host.process_command(sid, c).await.unwrap()
    }

    async fn post(s: &Site, sid: SessionId, room: &str, text: &str) {
        run(
            s,
            sid,
            Command::ChangeRoom {
                target: room.into(),
            },
        )
        .await;
        run(
            s,
            sid,
            Command::EnterMessage {
                body: Some(text.into()),
            },
        )
        .await;
        let r = run(s, sid, Command::WorkflowReply { reply: ".".into() }).await;
        assert!(
            matches!(&r, Response::Text(t) if t == "Message posted."),
            "{r:?}"
        );
    }

    async fn room_id(s: &Site, room: &str) -> RoomId {
        RoomStore::get_by_name(&s.host.db, room)
            .await
            .unwrap()
            .unwrap()
            .id
    }

    async fn make_room(s: &Site, room: &str, level: PermissionLevel) -> RoomId {
        RoomStore::create(&s.host.db, room, None, false, level, Timestamp::now())
            .await
            .unwrap()
    }

    /// `(sender as shown, content)` of every message in `room`.
    async fn room(s: &Site, room: &str) -> Vec<(String, String)> {
        let rid = room_id(s, room).await;
        MessageStore::list_in_room(&s.host.db, rid, None, 1000)
            .await
            .unwrap()
            .messages
            .into_iter()
            .map(|m| (m.sender.to_string(), m.content))
            .collect()
    }

    /// One request/response: `to` pulls from `from`. `to` knows `from` as
    /// `from_name`; `from` knows `to` as `to_name`.
    async fn pull_once(
        to: &Site,
        from_name: &str,
        from: &Site,
        to_name: &str,
    ) -> Result<(ImportReport, bool), FederationError> {
        let req = to.host.federation_request(from_name).await?;
        let batch = from.host.federation_export(to_name, &to.id, &req).await?;
        let report = to.host.federation_import(from_name, &req, batch).await?;
        Ok((report, report.more))
    }

    /// Pull until the peer has nothing more; returns the requests made.
    async fn pull(to: &Site, from_name: &str, from: &Site, to_name: &str) -> usize {
        let mut n = 0;
        loop {
            n += 1;
            let (_, more) = pull_once(to, from_name, from, to_name).await.unwrap();
            if !more {
                return n;
            }
        }
    }

    /// Two sites, `north` and `south`, sharing Lobby, after first contact.
    async fn pair() -> (Site, Site) {
        let north = site(&[("south", &["Lobby"])]).await;
        let south = site(&[("north", &["Lobby"])]).await;
        pull(&south, "north", &north, "south").await;
        pull(&north, "south", &south, "north").await;
        (north, south)
    }

    fn pair_of(sender: &str, content: &str) -> (String, String) {
        (sender.to_owned(), content.to_owned())
    }

    #[tokio::test]
    async fn posts_sync_both_ways_without_duplicates_or_echo() {
        let (north, south) = pair().await;
        let n_alice = user(&north, "alice").await;
        let s_alice = user(&south, "alice").await;
        post(&north, n_alice, "Lobby", "hi from north").await;
        post(&south, s_alice, "Lobby", "hi from south").await;

        for _ in 0..3 {
            pull(&south, "north", &north, "south").await;
            pull(&north, "south", &south, "north").await;
        }
        assert_eq!(
            room(&south, "Lobby").await,
            [
                pair_of("alice", "hi from south"),
                pair_of("alice@north", "hi from north")
            ]
        );
        assert_eq!(
            room(&north, "Lobby").await,
            [
                pair_of("alice", "hi from north"),
                pair_of("alice@south", "hi from south")
            ]
        );
    }

    #[tokio::test]
    async fn rooms_match_without_regard_to_case() {
        let north = site(&[("south", &["LOBBY"])]).await;
        let south = site(&[("north", &["lobby"])]).await;
        pull(&south, "north", &north, "south").await;
        let alice = user(&north, "alice").await;
        post(&north, alice, "Lobby", "hi").await;
        pull(&south, "north", &north, "south").await;
        assert_eq!(room(&south, "Lobby").await, [pair_of("alice@north", "hi")]);
    }

    #[tokio::test]
    async fn a_new_peer_gets_no_backlog() {
        let north = site(&[("south", &["Lobby"])]).await;
        let south = site(&[("north", &["Lobby"])]).await;
        let alice = user(&north, "alice").await;
        post(&north, alice, "Lobby", "before").await;

        let (report, _) = pull_once(&south, "north", &north, "south").await.unwrap();
        assert!(report.first_contact);
        pull(&south, "north", &north, "south").await;
        assert!(room(&south, "Lobby").await.is_empty());

        post(&north, alice, "Lobby", "after").await;
        pull(&south, "north", &north, "south").await;
        assert_eq!(
            room(&south, "Lobby").await,
            [pair_of("alice@north", "after")]
        );
    }

    #[tokio::test]
    async fn a_peer_added_later_gets_no_backlog_from_an_already_shared_room() {
        let north = site(&[("south", &["Lobby"]), ("east", &["Lobby"])]).await;
        let south = site(&[("north", &["Lobby"])]).await;
        pull(&south, "north", &north, "south").await;
        let alice = user(&north, "alice").await;
        post(&north, alice, "Lobby", "for south").await;
        pull(&south, "north", &north, "south").await;
        assert_eq!(room(&south, "Lobby").await.len(), 1);

        let east = site(&[("north", &["Lobby"])]).await;
        pull(&east, "north", &north, "east").await;
        pull(&east, "north", &north, "east").await;
        assert!(room(&east, "Lobby").await.is_empty());
    }

    #[tokio::test]
    async fn catches_up_across_several_batches() {
        let (north, south) = pair().await;
        user(&north, "alice").await;
        let lobby = room_id(&north, "Lobby").await;
        let alice = Username::new("alice").unwrap();
        for i in 0..250 {
            north
                .host
                .db
                .post_to_room_shared(lobby, &alice, &format!("m{i}"), Timestamp::now())
                .await
                .unwrap();
        }
        let requests = pull(&south, "north", &north, "south").await;
        assert_eq!(requests, 3);
        let got = room(&south, "Lobby").await;
        assert_eq!(got.len(), 250);
        assert_eq!(got[0].1, "m0");
        assert_eq!(got[249].1, "m249");
    }

    #[tokio::test]
    async fn a_lost_or_replayed_response_does_not_duplicate() {
        let (north, south) = pair().await;
        let alice = user(&north, "alice").await;
        post(&north, alice, "Lobby", "one").await;

        let req = south.host.federation_request("north").await.unwrap();
        let lost = north
            .host
            .federation_export("south", &south.id, &req)
            .await
            .unwrap();
        // The reply never arrived; ask again.
        pull(&south, "north", &north, "south").await;
        // Then the lost reply turns up after all.
        let report = south
            .host
            .federation_import("north", &req, lost)
            .await
            .unwrap();
        assert_eq!(report.imported, 0);
        pull(&south, "north", &north, "south").await;
        assert_eq!(room(&south, "Lobby").await, [pair_of("alice@north", "one")]);
    }

    #[tokio::test]
    async fn a_restored_backup_is_read_again_from_the_start() {
        let (north, south) = pair().await;
        let alice = user(&north, "alice").await;
        post(&north, alice, "Lobby", "kept").await;
        post(&north, alice, "Lobby", "lost in the restore").await;
        pull(&south, "north", &north, "south").await;

        // Restore north to before its second post: the log rewinds, and the
        // next post reuses a position south has already passed.
        let head = north.host.db.sync_log_head().await.unwrap();
        let mut conn = north.host.db.write_pool.acquire().await.unwrap();
        for sql in [
            format!("DELETE FROM messages WHERE id IN (SELECT message_id FROM sync_log WHERE seq = {head})"),
            format!("DELETE FROM sync_log WHERE seq = {head}"),
            format!("UPDATE sqlite_sequence SET seq = {} WHERE name = 'sync_log'", head - 1),
        ] {
            sqlx::query(&sql).execute(&mut *conn).await.unwrap();
        }
        crate::db::rotate_epoch_in(&mut conn).await.unwrap();
        drop(conn);
        post(&north, alice, "Lobby", "after the restore").await;
        assert_eq!(north.host.db.sync_log_head().await.unwrap(), head);

        pull(&south, "north", &north, "south").await;
        assert_eq!(
            room(&south, "Lobby").await,
            [
                pair_of("alice@north", "kept"),
                pair_of("alice@north", "lost in the restore"),
                pair_of("alice@north", "after the restore"),
            ]
        );
    }

    #[tokio::test]
    async fn the_same_username_on_two_sites_is_two_people() {
        let north = site(&[("south", &["Lobby"])]).await;
        let south = site(&[("north", &["Lobby"])]).await;
        pull(&south, "north", &north, "south").await;
        user(&south, "sysop").await;
        let s_alice = user(&south, "alice").await;
        let s_bob = user(&south, "bob").await;
        let n_alice = user(&north, "alice").await;
        post(&north, n_alice, "Lobby", "from north").await;
        post(&south, s_alice, "Lobby", "from south").await;
        pull(&south, "north", &north, "south").await;
        let msgs =
            MessageStore::list_in_room(&south.host.db, room_id(&south, "Lobby").await, None, 10)
                .await
                .unwrap()
                .messages;
        let remote = msgs.iter().find(|m| !m.sender.is_local()).unwrap();

        // The local alice cannot delete the remote alice's post.
        let r = run(
            &south,
            s_alice,
            Command::DeleteMessage {
                id: remote.id.as_i64(),
            },
        )
        .await;
        assert!(
            matches!(&r, Response::Error(e) if e.contains("only delete your own")),
            "{r:?}"
        );

        // Blocking alice@north hides only her.
        let target: UserAddress = "alice@north".parse().unwrap();
        let r = run(
            &south,
            s_bob,
            Command::BlockUser {
                target,
                force: Some(true),
            },
        )
        .await;
        assert!(
            matches!(&r, Response::Text(t) if t.contains("now blocked")),
            "{r:?}"
        );
        run(
            &south,
            s_bob,
            Command::ChangeRoom {
                target: "Lobby".into(),
            },
        )
        .await;
        let Response::Text(scan) = run(&south, s_bob, Command::ScanMessages).await else {
            panic!("scan");
        };
        assert!(scan.contains("alice: from south"), "{scan}");
        assert!(!scan.contains("from north"), "{scan}");

        // A local user with no posts may be deleted, though a remote
        // namesake has some.
        user(&south, "dave").await;
        let n_dave = user(&north, "dave").await;
        post(&north, n_dave, "Lobby", "dave from north").await;
        pull(&south, "north", &north, "south").await;
        let dave = UserStore::get_by_username(&south.host.db, &Username::new("dave").unwrap())
            .await
            .unwrap()
            .unwrap();
        UserStore::hard_delete(&south.host.db, dave.id)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn blocking_an_unknown_site_says_so() {
        let south = site(&[("north", &["Lobby"])]).await;
        let sid = user(&south, "alice").await;
        let target: UserAddress = "bob@nowhere".parse().unwrap();
        let r = run(
            &south,
            sid,
            Command::BlockUser {
                target,
                force: None,
            },
        )
        .await;
        assert!(
            matches!(&r, Response::Error(e) if e.contains("Unknown site")),
            "{r:?}"
        );
    }

    #[tokio::test]
    async fn renaming_a_peer_keeps_ownership_and_blocks() {
        let (north, south) = pair().await;
        let n_alice = user(&north, "alice").await;
        user(&south, "sysop").await;
        let s_bob = user(&south, "bob").await;
        post(&north, n_alice, "Lobby", "first").await;
        pull(&south, "north", &north, "south").await;
        let target: UserAddress = "alice@north".parse().unwrap();
        run(
            &south,
            s_bob,
            Command::BlockUser {
                target,
                force: Some(true),
            },
        )
        .await;

        configure(&south.host, &[("ridge", &["Lobby"])]);
        post(&north, n_alice, "Lobby", "second").await;
        pull(&south, "ridge", &north, "south").await;
        assert_eq!(
            room(&south, "Lobby").await,
            [
                pair_of("alice@ridge", "first"),
                pair_of("alice@ridge", "second")
            ]
        );
        run(
            &south,
            s_bob,
            Command::ChangeRoom {
                target: "Lobby".into(),
            },
        )
        .await;
        let r = run(&south, s_bob, Command::ScanMessages).await;
        assert!(
            matches!(&r, Response::Text(t) if t.starts_with("No messages")),
            "{r:?}"
        );
    }

    #[tokio::test]
    async fn a_changed_site_id_stops_sync_until_trusted() {
        let (north, south) = pair().await;
        let alice = user(&north, "alice").await;
        post(&north, alice, "Lobby", "before").await;
        pull(&south, "north", &north, "south").await;

        north.host.db.new_site_identity().await.unwrap();
        post(&north, alice, "Lobby", "after").await;
        let err = pull_once(&south, "north", &north, "south")
            .await
            .unwrap_err();
        assert!(
            matches!(err, FederationError::Pin(PinError::Changed(_))),
            "{err}"
        );
        assert_eq!(room(&south, "Lobby").await.len(), 1);

        south.host.db.trust_peer("north").await.unwrap();
        pull(&south, "north", &north, "south").await;
        assert_eq!(
            room(&south, "Lobby").await,
            [
                pair_of("alice@north", "before"),
                pair_of("alice@north", "after")
            ]
        );
    }

    #[tokio::test]
    async fn a_copied_site_id_is_refused() {
        let south = site(&[("north", &["Lobby"]), ("west", &["Lobby"])]).await;
        let north = site(&[("south", &["Lobby"])]).await;
        // A peer presenting south's own ID: a copy made from its backup.
        let req = south.host.federation_request("north").await.unwrap();
        let mut batch = north
            .host
            .federation_export("south", &south.id, &req)
            .await
            .unwrap();
        batch.site_id = south.id.clone();
        let err = south
            .host
            .federation_import("north", &req, batch)
            .await
            .unwrap_err();
        assert!(
            matches!(err, FederationError::Pin(PinError::SameAsSelf(_))),
            "{err}"
        );

        // Two configured peers with the same ID.
        pull(&south, "north", &north, "south").await;
        let batch = north
            .host
            .federation_export("south", &south.id, &req)
            .await
            .unwrap();
        let err = south
            .host
            .federation_import("west", &req, batch)
            .await
            .unwrap_err();
        assert!(
            matches!(err, FederationError::Pin(PinError::DuplicatePeer(..))),
            "{err}"
        );
    }

    #[tokio::test]
    async fn mail_and_staff_rooms_are_never_exported() {
        let north = site(&[("south", &["Lobby", "Mail", "Aides", "Events"])]).await;
        let south = site(&[("north", &["Lobby", "Mail", "Aides", "Events"])]).await;
        make_room(&north, "Events", PermissionLevel::User).await;
        make_room(&south, "Events", PermissionLevel::User).await;
        pull(&south, "north", &north, "south").await;
        let sysop = user(&north, "sysop").await;
        user(&north, "carol").await;
        post(&north, sysop, "Aides", "staff only").await;
        run(&north, sysop, Command::GoMail).await;
        run(
            &north,
            sysop,
            Command::EnterMessage {
                body: Some("@carol private".into()),
            },
        )
        .await;
        run(&north, sysop, Command::WorkflowReply { reply: ".".into() }).await;
        post(&north, sysop, "Events", "made staff-only later").await;
        let events = room_id(&north, "Events").await;
        RoomStore::update(
            &north.host.db,
            events,
            None,
            None,
            Some(PermissionLevel::Aide),
        )
        .await
        .unwrap();
        post(&north, sysop, "Lobby", "public").await;

        let req = south.host.federation_request("north").await.unwrap();
        let batch = north
            .host
            .federation_export("south", &south.id, &req)
            .await
            .unwrap();
        let rooms: Vec<&str> = batch.posts.iter().map(|p| p.room.as_str()).collect();
        assert_eq!(rooms, ["Lobby"]);
        assert_eq!(batch.scanned_to, batch.head);
    }

    #[tokio::test]
    async fn a_room_only_one_side_lists_is_skipped_and_counted() {
        let north = site(&[("south", &["Lobby", "Events"])]).await;
        let south = site(&[("north", &["Lobby"])]).await;
        make_room(&north, "Events", PermissionLevel::User).await;
        make_room(&south, "Events", PermissionLevel::User).await;
        pull(&south, "north", &north, "south").await;
        pull(&north, "south", &south, "north").await;
        let n = user(&north, "alice").await;
        let s = user(&south, "bob").await;
        post(&north, n, "Events", "north events").await;
        post(&north, n, "Lobby", "north lobby").await;
        post(&south, s, "Events", "south events").await;
        pull(&south, "north", &north, "south").await;
        pull(&north, "south", &south, "north").await;

        assert!(room(&south, "Events")
            .await
            .iter()
            .all(|(_, c)| c != "north events"));
        assert_eq!(
            room(&south, "Lobby").await,
            [pair_of("alice@north", "north lobby")]
        );
        let state = south.host.db.peer_state("north").await.unwrap().unwrap();
        assert_eq!(state.skipped, 1);
        // South never logs its Events posts, so north has nothing to skip.
        assert_eq!(
            room(&north, "Events").await,
            [pair_of("alice", "north events")]
        );
    }

    #[tokio::test]
    async fn a_rejected_post_is_skipped_once_and_counted() {
        let (north, south) = pair().await;
        let req = south.host.federation_request("north").await.unwrap();
        let mut batch = north
            .host
            .federation_export("south", &south.id, &req)
            .await
            .unwrap();
        let good = WirePost {
            uid: "u1".into(),
            room: "Lobby".into(),
            username: "alice".into(),
            timestamp: "2999-01-01T00:00:00Z".into(),
            content: "from the future".into(),
        };
        batch.posts = vec![
            WirePost {
                username: "not valid!".into(),
                uid: "u2".into(),
                ..good.clone()
            },
            WirePost {
                content: String::new(),
                uid: "u3".into(),
                ..good.clone()
            },
            WirePost {
                uid: "bad uid".into(),
                ..good.clone()
            },
            WirePost {
                room: "Nowhere".into(),
                uid: "u4".into(),
                ..good.clone()
            },
            good,
        ];
        let report = south
            .host
            .federation_import("north", &req, batch)
            .await
            .unwrap();
        assert_eq!((report.imported, report.skipped), (1, 4));
        assert_eq!(
            south
                .host
                .db
                .peer_state("north")
                .await
                .unwrap()
                .unwrap()
                .skipped,
            4
        );

        let msg =
            &MessageStore::list_in_room(&south.host.db, room_id(&south, "Lobby").await, None, 10)
                .await
                .unwrap()
                .messages[0];
        assert!(msg.timestamp <= Timestamp::now(), "future time clamped");
    }

    #[tokio::test]
    async fn a_missing_epoch_reads_from_the_start() {
        let (north, south) = pair().await;
        let alice = user(&north, "alice").await;
        post(&north, alice, "Lobby", "one").await;
        post(&north, alice, "Lobby", "two").await;
        let head = north.host.db.sync_log_head().await.unwrap();
        let req = ExportRequest {
            epoch: None,
            after: head,
            limit: MAX_BATCH,
        };
        let batch = north
            .host
            .federation_export("south", &south.id, &req)
            .await
            .unwrap();
        assert_eq!(batch.posts.len(), 2);
    }

    #[tokio::test]
    async fn an_unconfigured_peer_is_refused() {
        let north = site(&[("south", &["Lobby"])]).await;
        let other = site(&[]).await;
        let req = ExportRequest {
            epoch: None,
            after: 0,
            limit: 0,
        };
        let err = north
            .host
            .federation_export("east", &other.id, &req)
            .await
            .unwrap_err();
        assert!(matches!(err, FederationError::UnknownPeer(_)));
    }

    #[tokio::test]
    async fn mail_to_another_site_is_refused() {
        let s = site(&[("north", &["Lobby"])]).await;
        let sid = user(&s, "alice").await;
        run(&s, sid, Command::GoMail).await;
        let r = run(
            &s,
            sid,
            Command::EnterMessage {
                body: Some("@bob@north hi".into()),
            },
        )
        .await;
        assert!(
            matches!(&r, Response::Error(e) if e == REMOTE_MAIL),
            "{r:?}"
        );
    }

    #[tokio::test]
    async fn status_names_rooms_that_cannot_be_shared() {
        let north = site(&[("south", &["Lobby", "Events", "Aides"])]).await;
        let status = north.host.federation_status().await.unwrap();
        assert_eq!(status.len(), 1);
        assert_eq!(status[0].state.name, "south");
        assert_eq!(status[0].state.position, None);
        assert_eq!(status[0].missing_rooms, ["Aides", "Events"]);
    }

    #[tokio::test]
    async fn imported_posts_are_announced_as_remote() {
        let (north, south) = pair().await;
        let mut events = south.host.events_tx.subscribe();
        let alice = user(&north, "alice").await;
        post(&north, alice, "Lobby", "hi").await;
        pull(&south, "north", &north, "south").await;
        loop {
            if let DomainEvent::MessagePosted { sender, .. } = events.recv().await.unwrap() {
                assert!(!sender.is_local());
                assert_eq!(sender.to_string(), "alice@north");
                break;
            }
        }
    }

    const REMOTE_MAIL: &str = "Mail to other sites isn't supported yet.";
}

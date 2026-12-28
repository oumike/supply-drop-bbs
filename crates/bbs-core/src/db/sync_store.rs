//! Storage for BBS-to-BBS sync (federation).
//!
//! Tables (migration `0017_federation.sql`):
//!
//! - `sync_meta`: this BBS's `site_id` and `epoch`.
//! - `sync_log`: one row per post in a shared room, local or received.
//!   Peers read local rows (`origin_site_id IS NULL`) by `seq`.
//! - `sync_peers`: per configured peer, its pinned site ID and our position
//!   in its log.
//!
//! Policy (which rooms are shared, content checks) lives in
//! [`crate::federation`]; this module only stores and reads.

use super::{error::StoreError, Database};
use crate::{
    ids::{MessageId, RoomId},
    timestamp::Timestamp,
};
use bbs_plugin_api::{SiteId, Username};

/// This BBS's federation identity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SiteMeta {
    /// Permanent ID; survives restores.
    pub site_id: SiteId,
    /// Changes whenever a backup is restored.
    pub epoch: String,
}

/// One local post in the log, as read for export.
#[derive(Debug, Clone)]
pub(crate) struct LogRow {
    pub seq: i64,
    pub uid: String,
    /// `None` once the message has been deleted here.
    pub message: Option<LoggedMessage>,
}

/// The message behind a [`LogRow`].
#[derive(Debug, Clone)]
pub(crate) struct LoggedMessage {
    pub room_id: RoomId,
    pub room_name: String,
    pub sender: String,
    pub timestamp: String,
    pub content: String,
}

/// A validated post received from a peer, ready to store.
#[derive(Debug, Clone)]
pub(crate) struct ImportPost {
    pub uid: String,
    pub room_id: RoomId,
    pub sender: Username,
    pub content: String,
    pub timestamp: Timestamp,
}

/// A stored post that was new (not a duplicate).
#[derive(Debug, Clone)]
pub(crate) struct Imported {
    pub message_id: MessageId,
    pub room_id: RoomId,
    pub sender: Username,
}

/// Stored state for one peer.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PeerState {
    /// Configured name of the peer.
    pub name: String,
    /// Site ID pinned on first contact.
    pub site_id: Option<String>,
    /// A different site ID the peer has presented, awaiting
    /// `federation trust`.
    pub pending_site_id: Option<String>,
    /// The peer's epoch as of our last successful read.
    pub remote_epoch: Option<String>,
    /// Our position in the peer's log. `None` until first contact.
    pub position: Option<i64>,
    /// When the last successful sync finished (RFC 3339).
    pub last_success_at: Option<String>,
    /// The last error, cleared by a success.
    pub last_error: Option<String>,
    /// How many received posts were skipped (rejected or for rooms not
    /// shared here). Skipped posts are not fetched again.
    pub skipped: i64,
}

/// Why a peer's site ID could not be pinned.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PinError {
    /// The peer presented our own site ID: one BBS was set up from the
    /// other's backup.
    #[error(
        "peer '{0}' has the same site ID as this BBS (one was set up from the other's backup); \
         run `supply-drop-bbs federation new-id` on the copy"
    )]
    SameAsSelf(String),
    /// The peer presented a site ID different from the one pinned.
    #[error(
        "peer '{0}' presented a different site ID (reinstalled?); sync is paused until \
         `supply-drop-bbs federation trust {0}` is run"
    )]
    Changed(String),
    /// Another configured peer already has this site ID.
    #[error("peers '{0}' and '{1}' have the same site ID")]
    DuplicatePeer(String, String),
}

/// Why `federation trust` did nothing.
#[derive(Debug, thiserror::Error)]
pub enum TrustError {
    /// No stored state for this peer.
    #[error("no peer named '{0}' has ever synced")]
    UnknownPeer(String),
    /// The peer has not presented a changed site ID.
    #[error("peer '{0}' has not presented a changed site ID; nothing to trust")]
    NothingPending(String),
    /// The pending ID is already pinned to another peer.
    #[error("the new site ID of '{0}' is already pinned to peer '{1}'")]
    InUse(String, String),
    /// Storage failure.
    #[error(transparent)]
    Store(#[from] StoreError),
}

type PeerRow = (
    String,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<i64>,
    Option<String>,
    Option<String>,
    i64,
);

const PEER_COLUMNS: &str = "name, site_id, pending_site_id, remote_epoch, position, \
     last_success_at, last_error, skipped";

fn peer_from_row(r: PeerRow) -> PeerState {
    PeerState {
        name: r.0,
        site_id: r.1,
        pending_site_id: r.2,
        remote_epoch: r.3,
        position: r.4,
        last_success_at: r.5,
        last_error: r.6,
        skipped: r.7,
    }
}

fn new_uid() -> String {
    uuid::Uuid::new_v4().simple().to_string()
}

impl Database {
    /// This BBS's site ID and epoch.
    pub async fn site_meta(&self) -> Result<SiteMeta, StoreError> {
        let (site_id, epoch): (String, String) =
            sqlx::query_as("SELECT site_id, epoch FROM sync_meta WHERE id = 1")
                .fetch_one(&self.read_pool)
                .await?;
        let site_id = SiteId::new(site_id)
            .map_err(|e| StoreError::Decode(format!("invalid stored site ID: {e}")))?;
        Ok(SiteMeta { site_id, epoch })
    }

    /// Give this BBS a new site ID and epoch (`federation new-id`).
    pub async fn new_site_identity(&self) -> Result<SiteMeta, StoreError> {
        sqlx::query(
            "UPDATE sync_meta SET site_id = lower(hex(randomblob(16))), \
             epoch = lower(hex(randomblob(16))) WHERE id = 1",
        )
        .execute(&self.write_pool)
        .await?;
        self.site_meta().await
    }

    /// Post to a shared room: the message, its room link and its sync-log
    /// row commit together, so a crash can't lose one of them.
    pub(crate) async fn post_to_room_shared(
        &self,
        room_id: RoomId,
        sender: &Username,
        content: &str,
        timestamp: Timestamp,
    ) -> Result<MessageId, StoreError> {
        let mut tx = self.write_pool.begin().await?;
        let mid = sqlx::query(
            "INSERT INTO messages (sender, recipient, content, timestamp) VALUES (?, NULL, ?, ?)",
        )
        .bind(sender.as_str())
        .bind(content)
        .bind(timestamp.to_rfc3339())
        .execute(&mut *tx)
        .await?
        .last_insert_rowid();
        sqlx::query("INSERT INTO room_messages (room_id, message_id) VALUES (?, ?)")
            .bind(room_id.as_i64())
            .bind(mid)
            .execute(&mut *tx)
            .await?;
        sqlx::query("INSERT INTO sync_log (uid, message_id, origin_site_id) VALUES (?, ?, NULL)")
            .bind(new_uid())
            .bind(mid)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(MessageId::new(mid))
    }

    /// The newest `seq` in the log (0 when empty).
    pub(crate) async fn sync_log_head(&self) -> Result<i64, StoreError> {
        let head: Option<i64> = sqlx::query_scalar("SELECT MAX(seq) FROM sync_log")
            .fetch_one(&self.read_pool)
            .await?;
        Ok(head.unwrap_or(0))
    }

    /// Local log rows with `after < seq <= upto`, oldest first, at most
    /// `limit` of them. Received posts are never returned, which is what
    /// stops posts echoing back to where they came from.
    pub(crate) async fn local_log_rows(
        &self,
        after: i64,
        upto: i64,
        limit: u32,
    ) -> Result<Vec<LogRow>, StoreError> {
        type Row = (
            i64,
            String,
            Option<i64>,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
        );
        let rows: Vec<Row> = sqlx::query_as(
            "SELECT l.seq, l.uid, r.id, r.name, m.sender, m.timestamp, m.content \
             FROM sync_log l \
             LEFT JOIN messages m ON m.id = l.message_id AND m.origin_site_id IS NULL \
             LEFT JOIN room_messages rm ON rm.message_id = m.id \
             LEFT JOIN rooms r ON r.id = rm.room_id \
             WHERE l.seq > ? AND l.seq <= ? AND l.origin_site_id IS NULL \
             ORDER BY l.seq LIMIT ?",
        )
        .bind(after)
        .bind(upto)
        .bind(i64::from(limit))
        .fetch_all(&self.read_pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(
                |(seq, uid, room_id, room_name, sender, timestamp, content)| {
                    let message = match (room_id, room_name, sender, timestamp, content) {
                        (
                            Some(rid),
                            Some(room_name),
                            Some(sender),
                            Some(timestamp),
                            Some(content),
                        ) => Some(LoggedMessage {
                            room_id: RoomId::new(rid),
                            room_name,
                            sender,
                            timestamp,
                            content,
                        }),
                        _ => None,
                    };
                    LogRow { seq, uid, message }
                },
            )
            .collect())
    }

    /// Stored state for `name`, if it has ever synced.
    pub async fn peer_state(&self, name: &str) -> Result<Option<PeerState>, StoreError> {
        let row: Option<PeerRow> = sqlx::query_as(&format!(
            "SELECT {PEER_COLUMNS} FROM sync_peers WHERE name = ?"
        ))
        .bind(name)
        .fetch_optional(&self.read_pool)
        .await?;
        Ok(row.map(peer_from_row))
    }

    /// Stored state for every peer that has ever synced, by name.
    pub async fn list_peer_states(&self) -> Result<Vec<PeerState>, StoreError> {
        let rows: Vec<PeerRow> = sqlx::query_as(&format!(
            "SELECT {PEER_COLUMNS} FROM sync_peers ORDER BY name"
        ))
        .fetch_all(&self.read_pool)
        .await?;
        Ok(rows.into_iter().map(peer_from_row).collect())
    }

    /// The site ID pinned for peer `name`, if it has ever synced.
    pub(crate) async fn pinned_site_id(&self, name: &str) -> Result<Option<SiteId>, StoreError> {
        let id: Option<String> =
            sqlx::query_scalar("SELECT site_id FROM sync_peers WHERE name = ?")
                .bind(name)
                .fetch_optional(&self.read_pool)
                .await?
                .flatten();
        id.map(SiteId::new)
            .transpose()
            .map_err(|e| StoreError::Decode(format!("invalid stored site ID: {e}")))
    }

    /// Pin `site_id` for peer `name`, or check it against the pinned one.
    ///
    /// `configured` lists every peer name in the current config. If the ID
    /// was pinned under a name that is no longer configured, the peer was
    /// renamed: its stored state moves to the new name, so its position,
    /// its posts' ownership and blocks on its users all carry over.
    pub(crate) async fn pin_peer(
        &self,
        name: &str,
        site_id: &SiteId,
        configured: &[String],
    ) -> Result<Result<(), PinError>, StoreError> {
        let own = self.site_meta().await?;
        if &own.site_id == site_id {
            return Ok(Err(PinError::SameAsSelf(name.to_owned())));
        }
        let mut tx = self.write_pool.begin().await?;
        sqlx::query("INSERT OR IGNORE INTO sync_peers (name) VALUES (?)")
            .bind(name)
            .execute(&mut *tx)
            .await?;
        let pinned: Option<String> =
            sqlx::query_scalar("SELECT site_id FROM sync_peers WHERE name = ?")
                .bind(name)
                .fetch_one(&mut *tx)
                .await?;
        match pinned {
            Some(p) if p == site_id.as_str() => {
                tx.commit().await?;
                return Ok(Ok(()));
            }
            Some(_) => {
                sqlx::query("UPDATE sync_peers SET pending_site_id = ? WHERE name = ?")
                    .bind(site_id.as_str())
                    .bind(name)
                    .execute(&mut *tx)
                    .await?;
                tx.commit().await?;
                return Ok(Err(PinError::Changed(name.to_owned())));
            }
            None => {}
        }
        let holder: Option<String> =
            sqlx::query_scalar("SELECT name FROM sync_peers WHERE site_id = ?")
                .bind(site_id.as_str())
                .fetch_optional(&mut *tx)
                .await?;
        match holder {
            Some(other) if configured.iter().any(|c| c == &other) => {
                tx.rollback().await?;
                return Ok(Err(PinError::DuplicatePeer(other, name.to_owned())));
            }
            Some(old_name) => {
                // Renamed in the config: keep the old row's state.
                sqlx::query("DELETE FROM sync_peers WHERE name = ?")
                    .bind(name)
                    .execute(&mut *tx)
                    .await?;
                sqlx::query("UPDATE sync_peers SET name = ? WHERE name = ?")
                    .bind(name)
                    .bind(&old_name)
                    .execute(&mut *tx)
                    .await?;
            }
            None => {
                sqlx::query(
                    "UPDATE sync_peers SET site_id = ?, pending_site_id = NULL WHERE name = ?",
                )
                .bind(site_id.as_str())
                .bind(name)
                .execute(&mut *tx)
                .await?;
            }
        }
        tx.commit().await?;
        Ok(Ok(()))
    }

    /// Record a failed sync attempt with `name`.
    pub(crate) async fn record_peer_error(
        &self,
        name: &str,
        error: &str,
    ) -> Result<(), StoreError> {
        sqlx::query("INSERT OR IGNORE INTO sync_peers (name) VALUES (?)")
            .bind(name)
            .execute(&self.write_pool)
            .await?;
        sqlx::query("UPDATE sync_peers SET last_error = ? WHERE name = ?")
            .bind(error)
            .bind(name)
            .execute(&self.write_pool)
            .await?;
        Ok(())
    }

    /// Store a batch received from peer `name` (whose pinned site ID is
    /// `origin`) and the new position in its log, in one transaction.
    ///
    /// Posts whose `uid` is already in the log are skipped silently; that is
    /// what makes a retried or replayed batch harmless. `skipped` is added
    /// to the peer's skipped total. Returns the posts that were new.
    pub(crate) async fn import_batch(
        &self,
        name: &str,
        origin: &SiteId,
        posts: &[ImportPost],
        skipped: u64,
        epoch: &str,
        position: i64,
    ) -> Result<Vec<Imported>, StoreError> {
        let mut tx = self.write_pool.begin().await?;
        let mut imported = Vec::new();
        for p in posts {
            let fresh = sqlx::query(
                "INSERT OR IGNORE INTO sync_log (uid, message_id, origin_site_id) VALUES (?, NULL, ?)",
            )
            .bind(&p.uid)
            .bind(origin.as_str())
            .execute(&mut *tx)
            .await?
            .rows_affected();
            if fresh == 0 {
                continue;
            }
            let mid = sqlx::query(
                "INSERT INTO messages (sender, recipient, content, timestamp, origin_site_id) \
                 VALUES (?, NULL, ?, ?, ?)",
            )
            .bind(p.sender.as_str())
            .bind(&p.content)
            .bind(p.timestamp.to_rfc3339())
            .bind(origin.as_str())
            .execute(&mut *tx)
            .await?
            .last_insert_rowid();
            sqlx::query("INSERT INTO room_messages (room_id, message_id) VALUES (?, ?)")
                .bind(p.room_id.as_i64())
                .bind(mid)
                .execute(&mut *tx)
                .await?;
            sqlx::query("UPDATE sync_log SET message_id = ? WHERE uid = ?")
                .bind(mid)
                .bind(&p.uid)
                .execute(&mut *tx)
                .await?;
            imported.push(Imported {
                message_id: MessageId::new(mid),
                room_id: p.room_id,
                sender: p.sender.clone(),
            });
        }
        sqlx::query(
            "UPDATE sync_peers SET remote_epoch = ?, position = ?, last_success_at = ?, \
             last_error = NULL, skipped = skipped + ? WHERE name = ?",
        )
        .bind(epoch)
        .bind(position)
        .bind(Timestamp::now().to_rfc3339())
        .bind(i64::try_from(skipped).unwrap_or(i64::MAX))
        .bind(name)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(imported)
    }

    /// `federation trust <peer>`: accept the changed site ID a peer has
    /// presented. Its earlier posts and the blocks on its users move to the
    /// new ID, and the next sync reads the peer's whole log again (duplicates
    /// are recognised by their IDs).
    pub async fn trust_peer(&self, name: &str) -> Result<(String, String), TrustError> {
        let state = self
            .peer_state(name)
            .await?
            .ok_or_else(|| TrustError::UnknownPeer(name.to_owned()))?;
        let new = state
            .pending_site_id
            .ok_or_else(|| TrustError::NothingPending(name.to_owned()))?;
        let mut tx = self.write_pool.begin().await.map_err(StoreError::from)?;
        let holder: Option<String> =
            sqlx::query_scalar("SELECT name FROM sync_peers WHERE site_id = ? AND name <> ?")
                .bind(&new)
                .bind(name)
                .fetch_optional(&mut *tx)
                .await
                .map_err(StoreError::from)?;
        if let Some(other) = holder {
            return Err(TrustError::InUse(name.to_owned(), other));
        }
        let old = state.site_id.unwrap_or_default();
        if !old.is_empty() {
            for sql in [
                "UPDATE messages SET origin_site_id = ? WHERE origin_site_id = ?",
                "UPDATE sync_log SET origin_site_id = ? WHERE origin_site_id = ?",
            ] {
                sqlx::query(sql)
                    .bind(&new)
                    .bind(&old)
                    .execute(&mut *tx)
                    .await
                    .map_err(StoreError::from)?;
            }
            // Blocks are stored as `user@<site id>`; usernames contain no `@`.
            sqlx::query(
                "UPDATE OR IGNORE user_blocks \
                 SET blocked = substr(blocked, 1, instr(blocked, '@')) || ? \
                 WHERE instr(blocked, '@') > 0 \
                   AND substr(blocked, instr(blocked, '@') + 1) = ?",
            )
            .bind(&new)
            .bind(&old)
            .execute(&mut *tx)
            .await
            .map_err(StoreError::from)?;
        }
        sqlx::query(
            "UPDATE sync_peers SET site_id = ?, pending_site_id = NULL, remote_epoch = NULL, \
             position = 0, last_error = NULL WHERE name = ?",
        )
        .bind(&new)
        .bind(name)
        .execute(&mut *tx)
        .await
        .map_err(StoreError::from)?;
        tx.commit().await.map_err(StoreError::from)?;
        Ok((old, new))
    }
}

/// Replace the epoch in a database file that is about to be swapped in by a
/// restore, so peers notice the rewind. A backup from before federation
/// existed has no `sync_meta` yet; the migration creates both IDs later.
pub(crate) async fn rotate_epoch_in(conn: &mut sqlx::SqliteConnection) -> Result<(), sqlx::Error> {
    let exists: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'sync_meta'",
    )
    .fetch_one(&mut *conn)
    .await?;
    if exists > 0 {
        sqlx::query("UPDATE sync_meta SET epoch = lower(hex(randomblob(16))) WHERE id = 1")
            .execute(&mut *conn)
            .await?;
    }
    Ok(())
}

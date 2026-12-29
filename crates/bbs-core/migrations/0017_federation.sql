-- BBS-to-BBS sync (federation), stage 1: selected public rooms shared with
-- peer sites over IP. See docs/notes/bbs-federation-design.md.
--
-- Append-only: never edit this file once applied (sqlx records its checksum).

-- This BBS's own identity. One row. `site_id` is permanent and survives
-- restores; `epoch` is replaced whenever a backup is restored, which tells
-- peers that `sync_log.seq` may have been rewound. Both are random 128-bit
-- hex strings generated here, so they exist before federation is enabled.
CREATE TABLE sync_meta (
    id      INTEGER PRIMARY KEY CHECK (id = 1),
    site_id TEXT    NOT NULL,
    epoch   TEXT    NOT NULL
);
INSERT INTO sync_meta (id, site_id, epoch)
VALUES (1, lower(hex(randomblob(16))), lower(hex(randomblob(16))));

-- For a post received from a peer: the site it came from (its site ID).
-- NULL for every local message. `sender` stays a plain username.
ALTER TABLE messages ADD COLUMN origin_site_id TEXT;

-- One row per post in a shared room, local or received. `seq` is the
-- position peers read from. Rows outlive deleted messages (message_id goes
-- NULL) so a post deleted here is never imported again.
CREATE TABLE sync_log (
    seq            INTEGER PRIMARY KEY AUTOINCREMENT,
    uid            TEXT    NOT NULL UNIQUE,
    message_id     INTEGER REFERENCES messages(id) ON DELETE SET NULL,
    origin_site_id TEXT
);
CREATE INDEX idx_sync_log_message_id ON sync_log(message_id);

-- Per configured peer (keyed by its configured name): the site ID pinned on
-- first contact, a changed ID awaiting `federation trust`, the peer's epoch
-- and our read position in its log (NULL = never synced), and status.
CREATE TABLE sync_peers (
    name            TEXT    PRIMARY KEY,
    site_id         TEXT    UNIQUE,
    pending_site_id TEXT,
    remote_epoch    TEXT,
    position        INTEGER,
    last_success_at TEXT,
    last_error      TEXT,
    skipped         INTEGER NOT NULL DEFAULT 0
);

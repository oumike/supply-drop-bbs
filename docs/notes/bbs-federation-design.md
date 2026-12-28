# BBS-to-BBS sync: design

**Date:** 2026-12-27
**Status:** Stage 1 implemented; see [ADR-0014](../adr/0014-bbs-federation-over-ip.md).
**Code references:** as of commit `2d806a3`
**Branch:** `feat/bbs-federation`

## Intent

Connect two Supply Drop BBS instances on different servers, whose radios use
matching MeshCore settings, so that people on either one can read and reply to
the same public rooms.

"Matching settings" means the same radio parameters and region. Each BBS keeps
its own node key.

## Stages

| Stage | Delivers |
|---|---|
| **1 (this document)** | Selected public rooms sync over IP |
| 2 | The same sync over MeshCore direct messages when IP is down |
| 3 | Private mail between sites (`alice@north`) |

Stages 2 and 3 each get their own design. Stage 1 only has to avoid blocking
them.

### Goals (stage 1)

- A post in a shared room appears once on the other site, labelled with its
  origin.
- After an outage of any length, both sites catch up without help.
- A site with federation off behaves exactly as it does today.

### Non-goals

- MeshCore channels. The BBS keeps ignoring channel messages, as it does now.
- Shared accounts, passwords, sessions or permissions.
- Syncing Mail, Aides, Sysop or System.
- Relaying a third site's posts. Three sites would each peer with the other two.
- Sending edits or deletions to the other site.

### What would make this a failure

- A remote user gaining any local authority because their name matches.
- Private mail or a staff room leaving the server.
- Duplicate or endlessly echoed posts.

## Approaches considered

| Approach | Trade-off | Outcome |
|---|---|---|
| Signpost only | No code, but nothing is shared | Rejected |
| Radio-only sync | Works off-grid; about 156 bytes per packet | Becomes stage 2 |
| IP-only sync | Fast; stops when the network does | Becomes stage 1 |
| **One sync, IP first, radio fallback** | Most work, but stageable | **Chosen by the user** |
| Shared MeshCore channel | No delivery confirmation or catch-up | Out of scope |
| Replicating the SQLite file | IDs collide; copies password hashes and mail | Rejected |

## What users see

In a shared room, remote posts carry the site name. Local posts look the same
as today.

```text
#412 bob: Anyone near the north ridge repeater?
#413 alice@north: Yes, it's back up as of noon.
```

Message numbers stay local, so the same post has a different number on each
site. Remote posts are numbered, and count as unread, in order of arrival. They
show their original time wherever a time is shown.

- **Reply:** works as for any room post, and syncs back.
- **Delete:** aides and sysops can delete the local copy. It stays deleted here
  and is unaffected there. The remote author has no delete right here.
- **Block:** users can block `alice@north` without blocking the local `alice`,
  and the reverse.
- **Mail to `alice@north`:** refused with "Mail to other sites isn't supported
  yet."

## What the sysop sets up

```toml
[plugins.federation]
enabled   = true
site_name = "south"             # how this BBS identifies itself
listen    = "10.8.0.2:8090"     # LAN or VPN address
poll_secs = 30

[[plugins.federation.peers]]
name        = "north"           # shown after the @ on this BBS
url         = "http://10.8.0.1:8090"
secret_file = "/etc/supply-drop-bbs/north.secret"
rooms       = ["Lobby", "Events"]
```

- Off by default.
- A room syncs only if **both** sysops list it, and it has the same name on both.
- Site names are 1-12 characters: `a-z`, `0-9`, `-`. They are kept short because
  they use up space in every radio reply.
- Startup fails with a readable error for a malformed or duplicate site name, an
  unreadable secret, a secret file other users can read, or a listed room that is staff-only or Mail. A room that
  does not exist yet gives a warning and is skipped.
- Only posts made after a room is first shared (with any peer) are synced, so
  enabling this does not hand everyone a backlog of old unread posts. A peer
  added later receives only posts made after its first successful sync, even
  if the room was already shared with someone else (see the exchange below).
- Posts that arrive for a room this site does not list, or does not have, are
  skipped and not fetched again if the room is added later.
- A read-only room can be shared. Read-only limits local users, not the sync.

The web admin's message list shows `alice@north` for remote posts. New commands:

| Command | Does |
|---|---|
| `federation status` | Lists each peer's last successful sync, last error, position, skipped-post count, and any listed room that does not exist here |
| `federation trust <peer>` | Accepts a peer's changed site ID |
| `federation new-id` | Gives this BBS a new site ID and epoch |

They work on the database directly, like the other one-shot commands. The
running service reads IDs and pins from the database on every poll and request,
so no restart is needed. `trust` and `new-id` are audit-logged.

## How it works

Each site **pulls** from the other. Every `poll_secs`, it asks each peer for
posts after the last position it stored.

```text
south                                         north
  | GET /federation/v1/posts?epoch=E&after=118 |
  |------------------------------------------->|
  |        { epoch, posts: [119, 120], more }  |
  |<-------------------------------------------|
  | store posts and position 120 in one tx     |
```

The exchange works like this:

- Both sides send their protocol version and `site_id`, so each can pin and
  check the other, whichever calls first. The bearer token identifies the peer.
- On **first contact** (the caller has not pinned this peer yet) the caller
  asks for the server's current head and stores it as its position, without
  importing anything. This is what stops a newly added peer from receiving the
  log's whole history.
- Otherwise, if the caller's `epoch` is not the server's current one (a restored
  backup), the server ignores `after` and starts from zero. The reply always
  carries the current epoch.
- The reply includes the last position it **scanned**, not just the last post it
  returned. The caller stores that, so posts in rooms it does not share cannot
  stall it.
- `more: true` means ask again immediately.
- Each post carries `uid`, room name, username, original timestamp and content.

A lost reply means asking again, and a repeated post is recognised by its ID.
The internal event bus is documented as lossy, so it is not used as the source
of posts.

### Data model (one new migration, next free number `0017`)

`sync_log`: one row per post in a shared room, local or received.

| Column | Purpose |
|---|---|
| `seq` | `AUTOINCREMENT`; the position peers read from |
| `uid` | Random UUID, unique; the post's global identity |
| `message_id` | Local message, `ON DELETE SET NULL` |
| `origin_site_id` | `NULL` for local posts, otherwise the peer's site ID |

`sync_peers`: per peer, its pinned site ID, current display name, remote epoch,
last position, last success and last error.

`sync_meta`: this BBS's own `site_id` and `epoch`, both random UUIDs. The
migration generates them, so they exist before federation is ever enabled.

Why it has this shape:

- **The log row commits with the post**, so a crash cannot lose one of them.
- **Log rows outlive deleted messages**, so a post deleted here is not imported
  again.
- **Only rows with no `origin_site_id` are served**, which prevents echo loops.
- **`epoch` handles restored backups.** A restore rewinds `seq`, and new posts
  would reuse positions the peer has already passed. Applying a restore creates
  a new epoch (in the restored file, before it is swapped in); a peer that sees
  one starts again from zero, and `uid` removes the duplicates.
- **A restore can bring back deleted remote posts.** Restoring a backup drops
  the log rows for remote posts received after it was taken, so fetching them
  again also brings back any of them that were deleted here since. This is
  accepted: a restore already rewinds local deletions in the same way.

`messages.sender` stays a plain username. Usernames cannot contain `@`, and
storing `alice@north` there would make every page containing it fail to decode.
The site ID is therefore kept beside the username, not inside it.

### Site ID and user identity

Each BBS generates a random `site_id` once. A user's full identity is
**username + site ID**, so `alice` here and `alice` on the other site are never
the same person to the code. The ID is never shown to users; they see the
readable label, `alice@north`.

- **Renaming is safe.** The label is only for display. Changing it does not
  affect who owns a post or who is blocked.
- **It is not derived from the radio's node key**, which can be replaced and does
  not exist on every setup.
- **It is an identifier, not a secret.** The peer's shared secret proves who is
  calling. The first successful sync pins that peer's site ID.
- **If a peer's ID changes** (for example, after a reinstall), sync with it stops
  until the sysop runs `supply-drop-bbs federation trust <peer>`.
- **It survives restores**, unlike `epoch`. If a backup is used to set up a second
  BBS, both have the same ID; they refuse to sync and the error says to run
  `supply-drop-bbs federation new-id` on the copy. That also changes the epoch.

In code, identity is a type holding both parts, and `Message` exposes its author
as that type. Comparing an author with a bare username then fails to compile,
instead of relying on every check being remembered. These places change:

- permission to delete one's own message
- block filtering, and the unread counts that account for blocks (a remote block
  is typed as `alice@north` and stored as `alice@<site_id>`)
- message counts per user in the user store
- sender search in the web admin
- the `MessagePosted` event, which needs an origin field so that listeners do
  not credit a local user. Every listener must be reviewed, not only the web
  admin: the event is part of `bbs-plugin-api`, and its worked example
  (`crates/bbs-plugin-api/tests/worked_example.rs`) shows plugins reacting to it

SQL queries that compare `sender` are not covered by the type check, so the
implementation must search for and review each of them.

Known locations. Treat this as a starting point, not a complete list:

| Where | What it does today |
|---|---|
| `crates/bbs-core/src/host.rs:5822`, `:5835` | Own-message delete, and whether a delete is audited |
| `host.rs:5108`, `:5184`, `:5248`, `:5515`, `:5642` | Hide blocked senders |
| `host.rs:6203`, `crates/bbs-plugin-api/src/command.rs:379` | Block and unblock command. Its target is a `Username`, which rejects `alice@north`, and it requires a local account; a remote target needs a known site instead |
| `host.rs:7407` | Formats the sender in message listings |
| `host.rs:3451`, `:3479` | Posts to a room, then emits `MessagePosted` |
| `crates/bbs-core/src/db/block_store.rs:94` | Counts what a block has hidden |
| `crates/bbs-core/src/db/user_store.rs:443` | Refuses to delete a user who has messages; a remote namesake must not count |
| `crates/bbs-core/src/db/message_store.rs:26` | Builds a `Message` from a row |
| `crates/bbs-web/src/lib.rs:2045`, `:5308` | Sender search; log line for new posts |
| `crates/bbs-web/web/src/pages/MessagesPage.vue` | Shows the sender |

The queries in `message_store.rs` that match `sender = ? OR recipient = ?` are
for direct messages, which are always local in stage 1.

### Security

- Each peer pair shares its own random secret of at least 32 characters, sent as a bearer token and compared in
  constant time. Secrets are never logged.
- Plain HTTP is for a LAN or VPN such as WireGuard. Across an untrusted network,
  use a TLS reverse proxy and an `https://` URL. This follows the project's
  existing position on TLS.
- The receiver assigns the origin from the site ID **it pinned** for the
  authenticated peer, not from anything in the post. A peer cannot post as a
  local user or as another site.
- Received posts pass the same content checks as local ones, and only into rooms
  listed for that peer. Room permissions are checked again on every request, so
  a room that becomes staff-only stops syncing immediately.
- Requests are limited to 100 posts and a fixed body size. Timestamps in the
  future are clamped to the time of arrival.
- An approved peer is trusted with content: its users' posts appear without
  local account validation. Removing the peer from the config stops the sync.

### Failures

| Situation | Behaviour |
|---|---|
| Peer unreachable | Back off up to 2 minutes; log on state change, not on every try |
| Wrong secret | Same, with a distinct error in `federation status` |
| Peer's site ID changed, or matches ours | Stop syncing with it and say how to fix it |
| One bad post in a batch | Skip it, log it, carry on past it. It is not fetched again, so it counts towards a per-peer "skipped" total shown in `federation status` |
| A listed room is missing on this side (for example, renamed) | Its posts are skipped as above, and `federation status` names the room so the sysop can see why it stopped |
| Newer protocol version | Refuse with a clear error; no partial sync |

### Code layout

- A new crate, `bbs-federation`, behind a `federation` Cargo feature that is in
  the default set (the runtime setting is what keeps it off). It holds the HTTP
  server, client and poll loop. It reuses `axum` and `reqwest`, which are
  already in the workspace.
- Inherent `BbsHost` methods (in `bbs_core::federation`) to export and import
  posts, not `Host` trait methods: only the federation crate calls them, so they
  stay off the plugin contract. Storage and permission rules stay in `bbs-core`.
- Config under `PluginsConfig` in `src/config.rs`; startup and shutdown beside
  the other plugins in `src/main.rs`.
- `crates/bbs-core/src/restore_apply.rs` applies restores and is where the epoch
  changes. A backup from before this migration has no `sync_meta`; the migration
  then creates both IDs, so its peers must run `federation trust`.
- Post and batch types that do not depend on HTTP, so stage 2 can encode them
  for radio.

## Testing

- Two in-process hosts syncing both ways: no duplicates and no echo.
- An outage, then catch-up across several batches.
- Lost response, then retry.
- Restoring an old backup on either side.
- `alice` on both sites: deleting, blocking and unread counts stay separate.
- Renaming a site keeps existing blocks and post ownership.
- A changed site ID and a duplicate site ID both stop the sync.
- Mail and staff rooms are never exported, including a room made staff-only
  after it was shared.
- A wrong secret, and a peer claiming another origin, are rejected.
- A new peer added after a room was already shared with another receives no
  backlog.
- A missing epoch, and a room only one side lists.
- A post the receiver rejects is skipped once and counted.
- With federation off, existing tests pass unchanged.

## Documentation to update

An ADR (the architecture document lists federation as deferred and requires
one), `ARCHITECTURE.md`, `CONFIG.md`, `OPERATIONS.md`, `USER_GUIDE.md`,
`CLI.md` and `config.example.toml`.

## Decisions

The user chose the staged IP-then-radio approach, no change to channels, and a
hidden unique ID per BBS. The rest were proposed and accepted with the design:

1. Both servers can reach each other over a LAN or VPN.
2. No history from before a room was shared.
3. Deletions stay local.
4. Rooms are matched by name.
5. A 30-second poll instead of instant push.
6. The readable label (`alice@north`) stays visible; only the ID is hidden.

## Left to the builder

Exact JSON field names, error wording, back-off steps, and how the web admin
styles remote senders.

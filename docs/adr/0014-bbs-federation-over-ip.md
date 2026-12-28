# ADR-0014: BBS-to-BBS sync of public rooms over IP

- **Status:** Accepted
- **Date:** 2026-12-27
- **Deciders:** Mesh-America

## Context

Operators want two Supply Drop BBS instances, on different servers and with
radios on matching MeshCore settings, to share some public rooms, so people on
either one can read and reply to the same conversation.
[ARCHITECTURE.md §13](../ARCHITECTURE.md#13-future--deferred) listed
federation as deferred until it had an ADR. The full design, including the
approaches rejected, is in
[`docs/notes/bbs-federation-design.md`](../notes/bbs-federation-design.md).

The work is staged:

1. Selected public rooms sync over IP (this ADR).
2. The same sync over MeshCore direct messages when IP is down.
3. Private mail between sites (`alice@north`).

## Decision

**Each BBS pulls new posts in shared rooms from each configured peer over
HTTP, every `poll_secs`.** The code is a new crate, `bbs-federation`, behind
a `federation` Cargo feature in the default set. It is off at runtime unless
`[plugins.federation] enabled = true`.

- **Identity is username + site ID.** Each BBS generates a random, hidden
  `site_id` once (migration `0017`). `alice` here and `alice` on a peer are
  different people to the code: `bbs_plugin_api::Author` carries both parts,
  and `messages.origin_site_id` stores the site beside the plain username.
  Users see the peer's configured label, `alice@north`.
- **A pull log, not the event bus.** Posts in shared rooms get a `sync_log`
  row in the same transaction as the message. Peers read the log by position.
  Only local rows are served, so posts are never echoed back, and each post's
  `uid` makes a repeated post harmless.
- **No backlog.** On first contact the caller stores the peer's current
  position without importing anything.
- **Restores.** Applying a restore gives the database a new `epoch`; a peer
  that sees a new epoch reads the log again from the start, and `uid`s remove
  the duplicates.
- **Trust.** Each peer pair shares a secret of at least 32 characters, sent as
  a bearer token and compared in constant time. The first successful exchange
  pins the peer's site ID; a changed or duplicated ID stops the sync until the
  sysop runs `federation trust` or `federation new-id`. The origin of a
  received post comes from the pinned ID, never from the post.
- **Policy stays in `bbs-core`.** Which posts may leave, positions, pinning and
  import checks are inherent `BbsHost` methods in `bbs_core::federation`, not
  `Host` trait methods: only the federation crate calls them, and keeping them
  off the stable plugin contract leaves room to change them for stage 2. The
  wire types do not depend on HTTP, so stage 2 can encode them for radio.
- **Only shareable rooms.** Mail and staff-only rooms are refused at startup
  and re-checked on every request. A room syncs only if both sysops list it
  under the same name.

## Consequences

- A post appears on the other site within about `poll_secs` (default 30).
- Edits and deletions stay local. A restore can bring back remote posts that
  were deleted here after the backup was taken.
- An approved peer is trusted with content: its users' posts appear without
  local account validation.
- Plain HTTP is for a LAN or VPN. Across an untrusted network, use a TLS
  reverse proxy and an `https://` peer URL, as for the web admin.
- `MessagePosted` now carries an `Author`; plugins that react to it must not
  treat a remote author as a local user.
- Three sites need three peerings; posts are not relayed.

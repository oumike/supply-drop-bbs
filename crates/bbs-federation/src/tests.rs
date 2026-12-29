//! End-to-end tests: two BBSes syncing over real HTTP on localhost.

use super::*;
use bbs_core::{AccessPolicy, Database, MessageStore, RoomStore};
use bbs_plugin_api::{host::Host, Command, Response, SessionId, SiteName};
use std::time::Instant;
use tempfile::NamedTempFile;

const NORTH_SECRET: &str = "north-and-south-share-this-secret-0001";
const OTHER_SECRET: &str = "a-different-secret-that-is-long-enough";

struct Site {
    host: Arc<BbsHost>,
    db: Database,
    _file: NamedTempFile,
}

async fn site() -> Site {
    let file = NamedTempFile::new().unwrap();
    let db = Database::open(&file.path().to_string_lossy())
        .await
        .unwrap();
    let policy = AccessPolicy {
        require_verify: false,
        guest_room_name: None,
    };
    let host = Arc::new(BbsHost::with_config(db.clone(), None, true, policy, None));
    Site {
        host,
        db,
        _file: file,
    }
}

fn validated(me: &str, listen: SocketAddr, peer: &str, url: &str, rooms: &[&str]) -> Validated {
    Validated {
        site_name: SiteName::new(me).unwrap(),
        listen,
        poll_secs: 1,
        peers: vec![Peer {
            name: SiteName::new(peer).unwrap(),
            url: url.to_owned(),
            secret: NORTH_SECRET.to_owned(),
            rooms: rooms.iter().map(|r| (*r).to_owned()).collect(),
        }],
    }
}

async fn listener() -> TcpListener {
    TcpListener::bind("127.0.0.1:0").await.unwrap()
}

async fn run(s: &Site, sid: SessionId, c: Command) -> Response {
    s.host.process_command(sid, c).await.unwrap()
}

async fn user(s: &Site, name: &str) -> SessionId {
    let sid = s.host.create_session("test").await.unwrap();
    run(
        s,
        sid,
        Command::Register {
            username: name.into(),
        },
    )
    .await;
    for _ in 0..2 {
        run(
            s,
            sid,
            Command::WorkflowReply {
                reply: "password1".into(),
            },
        )
        .await;
    }
    sid
}

async fn post(s: &Site, sid: SessionId, text: &str) {
    run(
        s,
        sid,
        Command::ChangeRoom {
            target: "Lobby".into(),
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

async fn lobby(s: &Site) -> Vec<(String, String)> {
    let rid = RoomStore::get_by_name(&s.db, "Lobby")
        .await
        .unwrap()
        .unwrap()
        .id;
    MessageStore::list_in_room(&s.db, rid, None, 1000)
        .await
        .unwrap()
        .messages
        .into_iter()
        .map(|m| (m.sender.to_string(), m.content))
        .collect()
}

/// Wait up to ten seconds for `check` to pass.
async fn eventually<F, Fut>(what: &str, mut check: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let start = Instant::now();
    while !check().await {
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "timed out: {what}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn has_synced(s: &Site) -> bool {
    s.host
        .federation_status()
        .await
        .unwrap()
        .iter()
        .all(|p| p.state.position.is_some())
}

#[tokio::test]
async fn two_sites_sync_both_ways_over_http() {
    let (north, south) = (site().await, site().await);
    let (nl, sl) = (listener().await, listener().await);
    let n_url = format!("http://{}", nl.local_addr().unwrap());
    let s_url = format!("http://{}", sl.local_addr().unwrap());
    let n_cfg = validated(
        "north",
        nl.local_addr().unwrap(),
        "south",
        &s_url,
        &["Lobby"],
    );
    let s_cfg = validated(
        "south",
        sl.local_addr().unwrap(),
        "north",
        &n_url,
        &["lobby"],
    );
    let n_svc = FederationService::start_on(nl, n_cfg, Arc::clone(&north.host)).unwrap();
    let s_svc = FederationService::start_on(sl, s_cfg, Arc::clone(&south.host)).unwrap();

    eventually("first contact", || async {
        has_synced(&north).await && has_synced(&south).await
    })
    .await;

    let n_alice = user(&north, "alice").await;
    let s_bob = user(&south, "bob").await;
    post(&north, n_alice, "hi from north").await;
    post(&south, s_bob, "hi from south").await;

    eventually("posts cross", || async {
        lobby(&south).await.len() == 2 && lobby(&north).await.len() == 2
    })
    .await;
    assert!(lobby(&south)
        .await
        .contains(&("alice@north".to_owned(), "hi from north".to_owned())));
    assert!(lobby(&north)
        .await
        .contains(&("bob@south".to_owned(), "hi from south".to_owned())));

    // A few more rounds: nothing is echoed back or duplicated.
    tokio::time::sleep(Duration::from_millis(2500)).await;
    assert_eq!(lobby(&north).await.len(), 2);
    assert_eq!(lobby(&south).await.len(), 2);

    n_svc.stop().await;
    s_svc.stop().await;
}

/// A started `north` that knows one peer, `south`, by [`NORTH_SECRET`].
async fn north_alone() -> (Site, FederationService) {
    let north = site().await;
    let l = listener().await;
    let addr = l.local_addr().unwrap();
    let cfg = validated("north", addr, "south", "http://127.0.0.1:9", &["Lobby"]);
    let svc = FederationService::start_on(l, cfg, Arc::clone(&north.host)).unwrap();
    (north, svc)
}

fn south_peer(url: String, secret: &str) -> Peer {
    Peer {
        name: SiteName::new("north").unwrap(),
        url,
        secret: secret.to_owned(),
        rooms: vec!["Lobby".into()],
    }
}

fn first_contact() -> bbs_core::federation::ExportRequest {
    bbs_core::federation::ExportRequest {
        epoch: None,
        after: 0,
        limit: 0,
    }
}

#[tokio::test]
async fn a_wrong_secret_is_refused() {
    let (_north, svc) = north_alone().await;
    let peer = south_peer(format!("http://{}", svc.local_addr()), OTHER_SECRET);
    let me = bbs_plugin_api::SiteId::new("south-site").unwrap();
    let err = client::Client::new()
        .unwrap()
        .fetch(&peer, &me, &first_contact())
        .await
        .unwrap_err();
    assert!(
        matches!(err, client::FetchError::Refused { status: 401, .. }),
        "{err:?}"
    );

    let peer = south_peer(format!("http://{}", svc.local_addr()), NORTH_SECRET);
    let batch = client::Client::new()
        .unwrap()
        .fetch(&peer, &me, &first_contact())
        .await
        .unwrap();
    assert!(batch.posts.is_empty());
    svc.stop().await;
}

#[tokio::test]
async fn a_newer_protocol_is_refused() {
    let (_north, svc) = north_alone().await;
    let resp = reqwest::Client::new()
        .get(format!("http://{}{}", svc.local_addr(), server::POSTS_PATH))
        .bearer_auth(NORTH_SECRET)
        .header(server::VERSION_HEADER, "99")
        .header(server::SITE_HEADER, "south-site")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 400);
    assert!(resp.text().await.unwrap().contains("protocol version"));
    svc.stop().await;
}

#[tokio::test]
async fn an_oversized_batch_is_refused() {
    let l = listener().await;
    let url = format!("http://{}", l.local_addr().unwrap());
    let app = axum::Router::new().route(
        server::POSTS_PATH,
        axum::routing::get(|| async {
            let chunks = (0..(client::MAX_BODY / 65536 + 2))
                .map(|_| Ok::<_, std::io::Error>(vec![b' '; 65536]));
            axum::body::Body::from_stream(tokio_stream::iter(chunks))
        }),
    );
    let server = tokio::spawn(async move { axum::serve(l, app).await });
    let me = bbs_plugin_api::SiteId::new("south-site").unwrap();
    let err = client::Client::new()
        .unwrap()
        .fetch(&south_peer(url, NORTH_SECRET), &me, &first_contact())
        .await
        .unwrap_err();
    assert!(matches!(err, client::FetchError::TooLarge), "{err:?}");
    server.abort();
}

#[tokio::test]
async fn a_staff_room_stops_startup() {
    let north = site().await;
    let cfg = validated(
        "north",
        "127.0.0.1:0".parse().unwrap(),
        "south",
        "http://127.0.0.1:9",
        &["Lobby", "Aides"],
    );
    let err = FederationService::start(cfg, Arc::clone(&north.host))
        .await
        .err()
        .unwrap();
    assert!(
        matches!(&err, StartError::Config(ConfigError::RoomNotShareable { room, .. }) if room == "Aides"),
        "{err:?}"
    );
}

#[tokio::test]
async fn a_peer_that_is_down_is_recorded_and_retried() {
    let (north, svc) = north_alone().await;
    eventually("error recorded", || async {
        north.host.federation_status().await.unwrap()[0]
            .state
            .last_error
            .as_deref()
            .is_some_and(|e| e.contains("cannot reach peer"))
    })
    .await;
    svc.stop().await;
}

#![expect(
    clippy::unwrap_used,
    reason = "tests unwrap fixture setup for direct failures"
)]

//! The production session's `uid_search` needs the tagged OK. async-imap's
//! own `uid_search` hands back the UIDs it has read when the server answers
//! NO or the connection ends, and a caller diffing against that answer would
//! take mail that is still there for removed.

use mxr_provider_imap::config::ImapConfig;
use mxr_provider_imap::session::{ImapSession, ImapSessionFactory, RealImapSessionFactory};
use std::io::{BufRead, Write};

/// Answers each command line with a tagged OK, except `UID SEARCH`: that gets
/// `* SEARCH 3 1 2 1`, then the tagged `ending`, or with `None` nothing more
/// and a closed connection. Reads whole lines, as the client can send one in
/// more than one write.
fn spawn_bridge(ending: Option<&'static str>) -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        let Ok((mut tcp, _)) = listener.accept() else {
            return;
        };
        let mut lines = std::io::BufReader::new(tcp.try_clone().unwrap());
        if tcp.write_all(b"* OK bridge ready\r\n").is_err() {
            return;
        }
        let mut line = String::new();
        while matches!(lines.read_line(&mut line), Ok(n) if n > 0) {
            let tag = line.split_whitespace().next().unwrap_or("a").to_string();
            if !line.contains("UID SEARCH") {
                if tcp
                    .write_all(format!("{tag} OK done\r\n").as_bytes())
                    .is_err()
                {
                    return;
                }
                line.clear();
                continue;
            }
            let _ = tcp.write_all(b"* SEARCH 3 1 2 1\r\n");
            let Some(status) = ending else {
                return;
            };
            let _ = tcp.write_all(format!("{tag} {status}\r\n").as_bytes());
            line.clear();
        }
    });
    port
}

async fn session_against(ending: Option<&'static str>) -> Box<dyn ImapSession> {
    let port = spawn_bridge(ending);
    let config = ImapConfig::new(
        "127.0.0.1".into(),
        port,
        "user".into(),
        "mxr/test".into(),
        true,
        false,
    )
    .with_password("secret".into());
    RealImapSessionFactory::new(config)
        .create_session()
        .await
        .unwrap()
}

#[tokio::test]
async fn uid_search_returns_the_listed_uids_after_a_tagged_ok() {
    let mut session = session_against(Some("OK SEARCH completed")).await;

    let uids = session.uid_search("ALL").await.unwrap();

    assert_eq!(uids, vec![1, 2, 3]);
}

#[tokio::test]
async fn uid_search_fails_on_a_tagged_no_after_some_uids() {
    let mut session = session_against(Some("NO SEARCH cut short")).await;

    let result = session.uid_search("ALL").await;

    assert!(result.is_err(), "{result:?}");
}

#[tokio::test]
async fn uid_search_fails_when_the_connection_ends_before_the_tagged_reply() {
    let mut session = session_against(None).await;

    let result = session.uid_search("ALL").await;

    assert!(result.is_err(), "{result:?}");
}

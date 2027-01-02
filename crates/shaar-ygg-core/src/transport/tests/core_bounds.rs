//! What the patched core promises to a node that strangers can reach.

use std::collections::HashSet;

use ed25519_dalek::SigningKey;
use ironwood::{Addr, Config, EncryptedPacketConn, PacketConn, new_encrypted_packet_conn};
use tokio::sync::mpsc;
use tokio::time::{Instant, sleep, timeout};

use super::*;

/// More strangers than a node keeps sessions of keys it has sent nothing to (256).
const STRANGERS: u16 = 270;
const BOUND: usize = 256;

async fn linked_to(seed: [u8; 32], port: u16) -> YggTransport {
    let uri = format!("tcp://127.0.0.1:{port}");
    YggTransport::start(config(seed, vec![], vec![uri]))
        .await
        .expect("a linked node starts")
}

/// Reads until cancelled: the in-band messages of the core are handled inside `recv`.
async fn drain(node: &YggTransport) {
    let mut buffer = vec![0; node.mtu() + 1];
    loop {
        let _ = node.recv(&mut buffer).await;
    }
}

#[tokio::test]
async fn an_in_band_question_about_the_links_gets_no_answer() {
    let (node, port) = start_listener([0xD1; 32]).await;
    let linked = linked_to([0xD2; 32], port).await;
    let asker = linked_to([0xD3; 32], port).await;
    wait_for_path(&linked, &node).await;
    wait_for_path(&asker, &node).await;
    wait_for_path(&node, &asker).await;

    let question = asker
        .core
        .proto_handler()
        .send_get_peers_request(node.public_key());
    let answered = tokio::select! {
        answered = timeout(Duration::from_secs(8), question) => answered,
        () = drain(&node) => unreachable!("the reads do not end"),
        () = drain(&asker) => unreachable!("the reads do not end"),
    };
    assert!(!matches!(answered, Ok(Ok(_))), "the node named its links");

    // An ordinary datagram still arrives.
    asker.send_to(&node.public_key(), b"after").await.unwrap();
    let mut buffer = vec![0; node.mtu() + 1];
    timeout(BUDGET, async {
        loop {
            let (length, _) = node.recv(&mut buffer).await.expect("the node reads");
            if &buffer[..length] == b"after" {
                break;
            }
        }
    })
    .await
    .expect("the datagram arrives");
    for transport in [node, linked, asker] {
        transport.close().await.unwrap();
    }
}

#[tokio::test]
async fn a_path_learned_from_a_packet_header_is_replaced_by_a_signed_one() {
    // The far two have no link to each other.
    let (middle, port) = start_listener([0xD4; 32]).await;
    let near = linked_to([0xD5; 32], port).await;
    let far = linked_to([0xD6; 32], port).await;
    // `far` speaks first: `near` learns its path from that packet's header and answers along it.
    wait_for_path(&far, &near).await;
    wait_for_path(&near, &far).await;

    let mut buffer = vec![0; far.mtu() + 1];
    let deadline = Instant::now() + BUDGET;
    loop {
        let paths = near.core.get_paths().await;
        if paths
            .iter()
            .any(|path| path.key == far.public_key() && path.sequence > 0)
        {
            break;
        }
        assert!(Instant::now() < deadline, "the path was never asked for");
        near.send_to(&far.public_key(), PROBE).await.unwrap();
        let _ = timeout(STEP, far.recv(&mut buffer)).await;
        sleep(STEP).await;
    }
    for transport in [near, far, middle] {
        transport.close().await.unwrap();
    }
}

fn node(number: u16) -> Arc<EncryptedPacketConn> {
    let mut seed = *b"ygg-session-bound-node-seed-0000";
    seed[30..].copy_from_slice(&number.to_le_bytes());
    new_encrypted_packet_conn(SigningKey::from_bytes(&seed), Config::default())
}

fn link(near: &Arc<EncryptedPacketConn>, far: &Arc<EncryptedPacketConn>) {
    let (near_end, far_end) = tokio::io::duplex(65_536);
    let (near_key, far_key) = (near.local_addr(), far.local_addr());
    let (near, far) = (Arc::clone(near), Arc::clone(far));
    tokio::spawn(async move {
        let _ = near.handle_conn(far_key, Box::new(near_end), 0).await;
    });
    tokio::spawn(async move {
        let _ = far.handle_conn(near_key, Box::new(far_end), 0).await;
    });
}

/// The keys whose datagrams `conn` reads.
fn senders(conn: &Arc<EncryptedPacketConn>) -> mpsc::UnboundedReceiver<[u8; 32]> {
    let (seen, senders) = mpsc::unbounded_channel();
    let conn = Arc::clone(conn);
    tokio::spawn(async move {
        let mut buffer = vec![0; 2048];
        while let Ok((_, from)) = conn.read_from(&mut buffer).await {
            if seen.send(from.0).is_err() {
                break;
            }
        }
    });
    senders
}

/// Writes from every node of `from` to `to` until `to` has read one datagram of each.
async fn deliver(
    from: &[Arc<EncryptedPacketConn>],
    to: Addr,
    read: &mut mpsc::UnboundedReceiver<[u8; 32]>,
) {
    let mut missing: HashSet<[u8; 32]> = from.iter().map(|node| node.local_addr().0).collect();
    timeout(BUDGET * 3, async {
        while !missing.is_empty() {
            for node in from {
                if missing.contains(&node.local_addr().0) {
                    let _ = node.write_to(b"hello", &to).await;
                }
            }
            let round = Instant::now() + Duration::from_millis(200);
            while !missing.is_empty() {
                match tokio::time::timeout_at(round, read.recv()).await {
                    Ok(Some(key)) => {
                        missing.remove(&key);
                    }
                    _ => break,
                }
            }
        }
    })
    .await
    .expect("every datagram arrives");
}

#[tokio::test]
async fn sessions_of_keys_a_node_never_wrote_to_are_bounded() {
    let (victim, friend) = (node(0), node(1));
    link(&victim, &friend);
    let mut at_victim = senders(&victim);
    let mut at_friend = senders(&friend);
    // The node writes to its friend: that session is not one of the bounded ones.
    let (victim_alone, friend_alone) = ([Arc::clone(&victim)], [Arc::clone(&friend)]);
    deliver(&victim_alone, friend.local_addr(), &mut at_friend).await;
    deliver(&friend_alone, victim.local_addr(), &mut at_victim).await;

    let strangers: Vec<_> = (2..2 + STRANGERS).map(node).collect();
    for stranger in &strangers {
        link(stranger, &victim);
    }
    // A few at a time: each lot is read before newer strangers take its places.
    for lot in strangers.chunks(32) {
        deliver(lot, victim.local_addr(), &mut at_victim).await;
        // The friend stays in use, so that only the bound could take its session away.
        deliver(&victim_alone, friend.local_addr(), &mut at_friend).await;
    }

    let sessions = victim.get_sessions().await;
    assert!(sessions.len() <= BOUND + 1, "{} sessions", sessions.len());
    assert!(sessions.len() > BOUND / 2, "{} sessions", sessions.len());
    let friend_key = friend.local_addr().0;
    assert!(sessions.iter().any(|session| session.key == friend_key));
    // The friend still exchanges; the last strangers got in past the bound.
    deliver(&victim_alone, friend.local_addr(), &mut at_friend).await;
    deliver(&friend_alone, victim.local_addr(), &mut at_victim).await;
}

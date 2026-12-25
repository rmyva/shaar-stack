#![forbid(unsafe_code)]
//! Path eligibility cases: pinned streams, preference, probes, migration.

use bytes::Bytes;

use std::sync::atomic::{AtomicBool, Ordering};

use super::payload_policy::{
    allow, allow_secondary_tuple, assert_no_payload, deny, enqueue, open_backup,
};
use super::util::{ConnPair, ConnPairBuilder, ManyToManyRouting, Pair};
use crate::{Dir, FourTuple, PathId, Side, StreamAffinity};

const SIDES: [Side; 2] = [Side::Client, Side::Server];

/// A connected pair on PathId::ZERO plus one validated Backup path.
fn with_backup(filter: fn(FourTuple) -> bool) -> (ConnPair, PathId) {
    let clients = [Pair::CLIENT_ADDR, "[::1:2]:1".parse().unwrap()];
    let servers = [Pair::SERVER_ADDR, "[::2:2]:1".parse().unwrap()];
    let mut builder = ConnPair::builder()
        .enable_multipath()
        .with_routes(ManyToManyRouting::simple_symmetric(clients, servers));
    builder.client_transport_cfg.application_data_filter(filter);
    builder.server_transport_cfg.application_data_filter(filter);
    let mut pair = builder.connect();
    let tuple = FourTuple::new(servers[1], Some(clients[1].ip()));
    let backup = open_backup(&mut pair, tuple);
    (pair, backup)
}

fn pinned_stream(pair: &mut ConnPair, side: Side, path: PathId) {
    let stream = pair.streams(side).open(Dir::Uni).unwrap();
    pair.send_stream(side, stream)
        .set_affinity(StreamAffinity::Sticky(path))
        .unwrap();
    assert_eq!(pair.send_stream(side, stream).write(b"pinned").unwrap(), 6);
    pair.send_stream(side, stream).finish().unwrap();
}

/// STREAM and DATAGRAM frames sent on one path.
fn payload_on(pair: &mut ConnPair, side: Side, path: PathId) -> (u64, u64) {
    let frames = pair.path_stats(side, path).unwrap().frame_tx;
    (frames.stream, frames.datagram)
}

#[test]
fn payload_policy_pinned_stream_never_leaves_a_refused_available_path() {
    for sender in SIDES {
        let (mut pair, backup) = with_backup(allow_secondary_tuple);
        let pings = pair.path_stats(sender, PathId::ZERO).unwrap().frame_tx.ping;
        pinned_stream(&mut pair, sender, PathId::ZERO);
        pair.ping_path(sender, PathId::ZERO).unwrap();
        assert!(!pair.drive_bounded(100), "a held stream must not spin");
        assert!(pair.path_stats(sender, PathId::ZERO).unwrap().frame_tx.ping > pings);
        assert_eq!(pair.conn_mut(sender).stats().frame_tx.stream, 0);

        // Sent on the allowed path and lost, then repinned: the resend must stay held.
        pair.routes =
            ManyToManyRouting::simple_symmetric([Pair::CLIENT_ADDR], [Pair::SERVER_ADDR]).into();
        let stream = pair.streams(sender).open(Dir::Uni).unwrap();
        assert_eq!(pair.send_stream(sender, stream).write(b"lost").unwrap(), 4);
        pair.drive_client();
        pair.drive_server();
        assert!(payload_on(&mut pair, sender, backup).0 > 0);
        pair.send_stream(sender, stream)
            .set_affinity(StreamAffinity::Sticky(PathId::ZERO))
            .unwrap();
        let sent = pair.conn_mut(sender).stats().frame_tx.stream;
        let lost = pair.conn_mut(sender).stats().lost_bytes;
        pair.close_path(sender, backup, 0u8.into()).unwrap();
        assert!(!pair.drive_bounded(100));
        assert!(pair.conn_mut(sender).stats().lost_bytes > lost);
        pair.ping_path(sender, PathId::ZERO).unwrap();
        assert!(!pair.drive_bounded(100));
        assert_eq!(pair.conn_mut(sender).stats().frame_tx.stream, sent);
        assert_eq!(payload_on(&mut pair, sender, PathId::ZERO), (0, 0));
    }
}

#[test]
fn payload_policy_pinned_stream_uses_an_allowed_backup() {
    for sender in SIDES {
        let (mut pair, backup) = with_backup(allow);
        pinned_stream(&mut pair, sender, backup);
        assert!(!pair.drive_bounded(100));
        assert!(payload_on(&mut pair, sender, backup).0 > 0);
        assert_eq!(payload_on(&mut pair, sender, PathId::ZERO).0, 0);
    }
}

#[test]
fn payload_policy_unpinned_data_avoids_an_allowed_backup() {
    let (mut pair, backup) = with_backup(allow);
    for side in SIDES {
        enqueue(&mut pair, side);
    }
    assert!(!pair.drive_bounded(100));
    for side in SIDES {
        let (stream, datagram) = payload_on(&mut pair, side, PathId::ZERO);
        assert!(stream > 0 && datagram > 0);
        assert_eq!(payload_on(&mut pair, side, backup), (0, 0));
    }
}

#[test]
fn payload_policy_backup_beside_refused_available_carries_each_kind_alone() {
    for datagram_only in [false, true] {
        let (mut pair, backup) = with_backup(allow_secondary_tuple);
        for side in SIDES {
            if datagram_only {
                pair.datagrams(side)
                    .send(Bytes::from_static(b"alone"), false)
                    .unwrap();
            } else {
                let stream = pair.streams(side).open(Dir::Uni).unwrap();
                assert_eq!(pair.send_stream(side, stream).write(b"alone").unwrap(), 5);
            }
        }
        assert!(!pair.drive_bounded(100), "payload must not spin");
        for side in SIDES {
            let (stream, datagram) = payload_on(&mut pair, side, backup);
            assert_eq!((stream > 0, datagram > 0), (!datagram_only, datagram_only));
            assert_eq!(payload_on(&mut pair, side, PathId::ZERO), (0, 0));
        }
    }
}

#[test]
fn payload_policy_refusal_holds_during_mtu_discovery() {
    let mut builder = ConnPairBuilder::default().enable_mtud();
    builder.client_transport_cfg.application_data_filter(deny);
    builder.server_transport_cfg.application_data_filter(deny);
    let mut pair = builder.connect();
    for side in SIDES {
        enqueue(&mut pair, side);
        pair.conn_mut(side).ping();
    }
    assert!(!pair.drive_bounded(200), "probing must settle");
    for side in SIDES {
        let probes = pair.path_stats(side, PathId::ZERO).unwrap();
        assert!(probes.sent_plpmtud_probes > 0, "MTU probes keep flowing");
        assert_no_payload(&mut pair, side);
    }
}

// The default client port; a passive migration moves to another one.
fn allow_first_client_port(path: FourTuple) -> bool {
    path.remote().port() == 1
}

#[test]
fn payload_policy_migration_to_a_refused_address_holds_payload() {
    let mut builder = ConnPairBuilder::default();
    builder
        .server_transport_cfg
        .application_data_filter(allow_first_client_port);
    let mut pair = builder.connect();
    let migrated = pair.routes.as_basic_mut().passive_migration(Side::Client);
    pair.ping(Side::Client);
    assert!(!pair.drive_bounded(100));
    let path = pair.network_path(Side::Server, PathId::ZERO).unwrap();
    assert_eq!(path.remote(), migrated, "the server followed the client");

    enqueue(&mut pair, Side::Server);
    pair.ping(Side::Server);
    assert!(!pair.drive_bounded(100));
    let frames = pair.conn_mut(Side::Server).stats().frame_tx;
    assert_eq!((frames.stream, frames.datagram), (0, 0));
    assert!(frames.ping > 0);
    assert!(!pair.is_closed(Side::Server));
}

#[test]
fn payload_policy_follows_the_filter_answer_at_each_transmit() {
    static OPEN: AtomicBool = AtomicBool::new(false);
    fn switched(_: FourTuple) -> bool {
        OPEN.load(Ordering::SeqCst)
    }
    let mut builder = ConnPairBuilder::default();
    builder
        .client_transport_cfg
        .application_data_filter(switched);
    let mut pair = builder.connect();
    enqueue(&mut pair, Side::Client);
    assert!(!pair.drive_bounded(100));
    assert_no_payload(&mut pair, Side::Client);

    OPEN.store(true, Ordering::SeqCst);
    // No requeue: the held data leaves as soon as the path is allowed.
    assert!(!pair.drive_bounded(100));
    let released = pair.conn_mut(Side::Client).stats().frame_tx;
    assert!(released.stream > 0 && released.datagram > 0);

    OPEN.store(false, Ordering::SeqCst);
    enqueue(&mut pair, Side::Client);
    pair.ping(Side::Client);
    assert!(!pair.drive_bounded(100));
    let held = pair.conn_mut(Side::Client).stats().frame_tx;
    assert_eq!(
        (held.stream, held.datagram),
        (released.stream, released.datagram)
    );
}

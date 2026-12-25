#![forbid(unsafe_code)]
//! Public-API cancellation and connection-budget contracts through the real Noq harness.

use super::util::{ConnPairBuilder, client_config};
use crate::{Dir, FourTuple, Side, WriteError};

fn deny(_: FourTuple) -> bool {
    false
}

#[test]
fn cancelling_queued_stream_restores_window_without_stream_egress() {
    for sender in [Side::Client, Side::Server] {
        let mut builder = ConnPairBuilder::default();
        builder
            .client_transport_cfg
            .application_data_filter(deny)
            .send_window(4);
        builder
            .server_transport_cfg
            .application_data_filter(deny)
            .send_window(4);
        let mut pair = builder.connect();
        let first = pair.streams(sender).open(Dir::Uni).unwrap();
        assert_eq!(pair.send_stream(sender, first).write(b"held").unwrap(), 4);
        assert!(matches!(
            pair.send_stream(sender, first).write(b"x"),
            Err(WriteError::Blocked)
        ));
        pair.send_stream(sender, first).reset(0u8.into()).unwrap();
        let next = pair.streams(sender).open(Dir::Uni).unwrap();
        assert_eq!(pair.send_stream(sender, next).write(b"next").unwrap(), 4);
        assert!(!pair.drive_bounded(100));
        assert_eq!(pair.conn_mut(sender).stats().frame_tx.stream, 0);
        assert!(pair.conn_mut(sender).stats().frame_tx.reset_stream > 0);
        assert!(matches!(
            pair.send_stream(sender, next).write(b"x"),
            Err(WriteError::Blocked)
        ));
    }
}

#[test]
fn allocated_connection_budget_is_held_until_drained_not_just_closed() {
    let mut builder = ConnPairBuilder::default();
    builder.client_endpoint_cfg.max_connections(1);
    builder.server_endpoint_cfg.max_connections(1);
    let mut pair = builder.connect();
    let client = *pair.client.connections.keys().next().unwrap();
    let remote = pair.routes.public_server_addr();
    let now = pair.time;
    assert!(matches!(
        pair.client
            .endpoint
            .connect(now, client_config(), remote, "localhost"),
        Err(crate::ConnectError::TooManyConnections)
    ));
    pair.close(Side::Server, 0, b"finish allocation");
    pair.drive_server();
    pair.drive_client();
    assert!(pair.client.draining_connections.contains(&client));
    let now = pair.time;
    assert!(matches!(
        pair.client
            .endpoint
            .connect(now, client_config(), remote, "localhost"),
        Err(crate::ConnectError::TooManyConnections)
    ));
    pair.drive();
    assert!(pair.is_drained(Side::Client));
    assert!(pair.is_drained(Side::Server));
    // A fresh allocation requires the protocol's Drained release, not app-level close.
    let now = pair.time;
    assert!(
        pair.client
            .endpoint
            .connect(now, client_config(), remote, "localhost")
            .is_ok()
    );
}

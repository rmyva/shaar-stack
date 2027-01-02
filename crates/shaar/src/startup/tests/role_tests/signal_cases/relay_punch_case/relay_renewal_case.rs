//! A live Server that loses its pinned relay reserves it again once the relay returns, and its
//! renewal watch is gone after the shutdown.

use std::net::{Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use libp2p_identity::PeerId;
use shaar_p2p::RelayAddr;
use shaar_p2p::relay_server::{Config as RelayConfig, Server as RelayServer};
use tokio::sync::oneshot;
use tokio::time::timeout;

use super::super::super::fixtures::Wide;
use super::{
    Allowlist, Identity, PeerKey, RELAY_PUNCH_BUDGET, carrier_server, echo_target,
    probe_claim_free, silent_bootstrap, start_listener,
};
use crate::network::observe::{SinkContext, SinkHandle};
use crate::startup::facade::tests::Flake959Guard;
use crate::startup::tests::resources::{Seed, reserve_tcp_port};
use crate::startup::tests::role_tests::fixtures::ROLE_BUDGET;

const RENEW_TRANSIT: Wide = Wide(0xA9, 0x41);
const LOST: &str = "shaar-server: relay reservation outcome=lost";

/// The seed of a renewal identity, usable for the key-claim release probes.
#[derive(Clone, Copy)]
struct RenewalSeed(u8);

impl Seed for RenewalSeed {
    fn bytes(self) -> [u8; 32] {
        let mut seed = [self.0; 32];
        seed[..4].copy_from_slice(b"rnew");
        seed
    }
}

fn renewal_identity(tag: u8) -> Identity {
    let mut seed = [tag; 32];
    seed[..4].copy_from_slice(b"rnew");
    Identity::from_seed(seed)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_live_server_reserves_its_relay_again_after_loss() {
    let _flake = Flake959Guard::new("setup", || "live server relay renewal".into());
    timeout(
        RELAY_PUNCH_BUDGET,
        Box::pin(async {
            let lines = Arc::new(Mutex::new(Vec::<String>::new()));
            let captured = Arc::clone(&lines);
            let context = SinkContext::from_sink(SinkHandle::new(move |line: &str| {
                captured
                    .lock()
                    .expect("the line log locks")
                    .push(line.to_owned());
            }));
            context
                .wrap_scope(async move {
                    let (transit, transit_port) = start_listener(RENEW_TRANSIT).await;
                    let (echo, echo_address) = echo_target().await;
                    let (_silent, bootstrap_address) = silent_bootstrap();
                    let relay_identity = renewal_identity(1);
                    let service = renewal_identity(2);
                    let caller = renewal_identity(3);
                    let relay_sock = SocketAddr::from((Ipv4Addr::LOCALHOST, reserve_tcp_port()));
                    let relay_peer = PeerId::from_bytes(&relay_identity.peer_id_bytes())
                        .expect("relay identity gives a PeerId");
                    let service_peer = PeerId::from_bytes(&service.peer_id_bytes())
                        .expect("service identity gives a PeerId");
                    let caller_peer = PeerId::from_bytes(&caller.peer_id_bytes())
                        .expect("caller identity gives a PeerId");
                    let allowed = [service_peer, caller_peer];
                    let relay = RelayServer::start(
                        relay_identity.signaling_key().expect("relay signaling key"),
                        relay_sock,
                        allowed,
                        RelayConfig::default(),
                        || {},
                    )
                    .await
                    .expect("the relay starts");
                    let pin = RelayAddr::new(relay_peer, relay.address()).expect("usable relay");
                    let mut server = carrier_server(
                        &service,
                        Allowlist::new(&[PeerKey::of(&caller)]).expect("service allowlist"),
                        pin,
                        transit_port,
                        echo_address,
                        bootstrap_address,
                    )
                    .await;
                    let mut leases = server
                        .relay_leases_for_tests()
                        .expect("a pinned server exposes its relay leases");
                    assert!(
                        leases.borrow().iter().any(|lease| lease.relay() == pin),
                        "the started server reserved its pinned relay"
                    );

                    let (stop_server, server_stop_rx) = oneshot::channel::<()>();
                    let mut server_shutdown = std::pin::pin!(async move {
                        let _ = server_stop_rx.await;
                    });
                    // The ONE drive loop of this case: every phase below polls this
                    // future instead of creating (and dropping) fresh `run` futures.
                    let mut server_run = Box::pin(server.run(&mut server_shutdown));

                    // Watch-start: the first poll of `run` spawns the renewal watch
                    // before its first await, so one biased polled slice arms it.
                    timeout(Duration::from_secs(5), async {
                        tokio::select! {
                            biased;
                            result = &mut server_run => {
                                panic!("server ended before its relay watch started: {result:?}");
                            }
                            _ = tokio::time::sleep(Duration::from_millis(20)) => {}
                        }
                    })
                    .await
                    .expect("the relay renewal watch starts within 5s");

                    relay.stop().await.expect("first relay stops");
                    let lost_count = || {
                        lines
                            .lock()
                            .expect("the line log locks")
                            .iter()
                            .filter(|line| line.as_str() == LOST)
                            .count()
                    };
                    timeout(Duration::from_secs(15), async {
                        loop {
                            tokio::select! {
                                biased;
                                result = &mut server_run => {
                                    panic!("server ended while losing its relay: {result:?}");
                                }
                                _ = tokio::time::sleep(Duration::from_millis(20)) => {}
                            }
                            if leases.borrow_and_update().is_empty() && lost_count() >= 1 {
                                break;
                            }
                        }
                    })
                    .await
                    .expect("the lost relay reservation is observed within 15s");
                    assert_eq!(lost_count(), 1, "one lost-reservation line");

                    let restarted = RelayServer::start(
                        relay_identity
                            .clone()
                            .signaling_key()
                            .expect("relay signaling key"),
                        relay_sock,
                        allowed,
                        RelayConfig::default(),
                        || {},
                    )
                    .await
                    .expect("the relay restarts");
                    timeout(Duration::from_secs(20), async {
                        loop {
                            tokio::select! {
                                biased;
                                result = &mut server_run => {
                                    panic!(
                                        "server ended before reserving its relay again: {result:?}"
                                    );
                                }
                                _ = tokio::time::sleep(Duration::from_millis(20)) => {}
                            }
                            if leases
                                .borrow_and_update()
                                .iter()
                                .any(|lease| lease.relay() == pin)
                            {
                                break;
                            }
                        }
                    })
                    .await
                    .expect("the server reserves its relay again within 20s");

                    let _ = stop_server.send(());
                    timeout(ROLE_BUDGET, &mut server_run)
                        .await
                        .expect("the server run loop joins within the budget")
                        .expect("server run ends successfully");
                    drop(server_run);
                    assert_eq!(
                        server.relay_watch_active_for_tests(),
                        Some(true),
                        "the renewal watch stayed live across the whole run"
                    );

                    timeout(ROLE_BUDGET, server.shutdown())
                        .await
                        .expect("server shutdown completes within the budget")
                        .expect("server shutdown succeeds");
                    assert!(
                        server.relay_watch_active_for_tests().is_none(),
                        "no renewal watch is left after the shutdown"
                    );
                    restarted.stop().await.expect("restarted relay stops");

                    echo.close().await;
                    timeout(ROLE_BUDGET, transit.close())
                        .await
                        .expect("transit closes within the budget")
                        .expect("transit closes cleanly");
                    probe_claim_free(RenewalSeed(1), "relay identity claim released").await;
                    probe_claim_free(RenewalSeed(2), "service identity claim released").await;
                    probe_claim_free(RenewalSeed(3), "caller identity claim released").await;
                    probe_claim_free(RENEW_TRANSIT, "renewal transit claim released").await;
                })
                .await;
        }),
    )
    .await
    .expect("relay renewal case completes within its budget");
}

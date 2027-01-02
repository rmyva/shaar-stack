//! A Client opens the carrier link to a Server on a relay that is already full, and the dial
//! succeeds without a reservation of its own.

use std::net::{Ipv4Addr, SocketAddr};

use iroh_base::PublicKey;
use libp2p_identity::PeerId;
use shaar_p2p::RelayAddr;
use shaar_p2p::relay_server::{Config as RelayConfig, Server as RelayServer};
use tokio::sync::oneshot;
use tokio::time::timeout;

use super::super::super::fixtures::Wide;
use super::{
    Allowlist, ClientRole, Identity, Limits, PathKind, PeerKey, RELAY_PUNCH_BUDGET, RoleEvent,
    bare_client, carrier_server, client_role_config, echo_target, forward_and_echo,
    probe_claim_free, pub_key_hex, role_logs, silent_bootstrap, start_listener, tuned_policy,
};
use crate::startup::facade::tests::Flake959Guard;
use crate::startup::tests::resources::{Seed, reserve_tcp_port};

const NO_RESERVE_TRANSIT: Wide = Wide(0xA9, 0x42);

/// The seed of a no-reserve identity, usable for the key-claim release probes.
#[derive(Clone, Copy)]
struct NoReserveSeed(u8);

impl Seed for NoReserveSeed {
    fn bytes(self) -> [u8; 32] {
        let mut seed = [self.0; 32];
        seed[..4].copy_from_slice(b"nors");
        seed
    }
}

fn no_reserve_identity(tag: u8) -> Identity {
    let mut seed = [tag; 32];
    seed[..4].copy_from_slice(b"nors");
    Identity::from_seed(seed)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_opens_the_carrier_link_on_a_full_relay_without_reserving() {
    let _flake = Flake959Guard::new("setup", || "client dial without relay reservation".into());
    timeout(
        RELAY_PUNCH_BUDGET,
        Box::pin(async {
            let (transit, transit_port) = start_listener(NO_RESERVE_TRANSIT).await;
            let (echo, echo_address) = echo_target().await;
            let (_silent, bootstrap) = silent_bootstrap();
            let relay_identity = no_reserve_identity(4);
            let service = no_reserve_identity(1);
            let caller = no_reserve_identity(2);
            let probe_identity = no_reserve_identity(3);
            let relay_sock = SocketAddr::from((Ipv4Addr::LOCALHOST, reserve_tcp_port()));
            let transit_uri = format!("tcp://{}:{transit_port}", Ipv4Addr::LOCALHOST);
            let relay_peer = PeerId::from_bytes(&relay_identity.peer_id_bytes())
                .expect("relay identity gives a PeerId");
            let service_peer = PeerId::from_bytes(&service.peer_id_bytes())
                .expect("service identity gives a PeerId");
            let caller_peer = PeerId::from_bytes(&caller.peer_id_bytes())
                .expect("caller identity gives a PeerId");
            let probe_peer = PeerId::from_bytes(&probe_identity.peer_id_bytes())
                .expect("probe identity gives a PeerId");
            let relay = RelayServer::start(
                relay_identity.signaling_key().expect("relay signaling key"),
                relay_sock,
                [service_peer, caller_peer, probe_peer],
                RelayConfig {
                    max_reservations: 1,
                    max_reservations_per_peer: 1,
                    ..RelayConfig::default()
                },
                || {},
            )
            .await
            .expect("the relay starts");
            let pin = RelayAddr::new(relay_peer, relay_sock).expect("usable relay");
            let mut server = carrier_server(
                &service,
                Allowlist::new(&[PeerKey::of(&caller)]).expect("service allowlist"),
                pin,
                transit_port,
                echo_address,
                bootstrap,
            )
            .await;
            let (_, log) = role_logs();
            let config = client_role_config(
                &pub_key_hex(&service),
                bootstrap,
                &relay_peer.to_string(),
                relay_sock,
                &transit_uri,
                "signal",
                None,
            );
            let mut client = ClientRole::with_events(
                config,
                &caller,
                Limits::new(4).expect("limits"),
                tuned_policy(),
                log.clone(),
            )
            .expect("client builds");
            client.start().await.expect("client starts");

            let (stop_server, stopped_server) = oneshot::channel::<()>();
            let (stop_client, stopped_client) = oneshot::channel::<()>();
            {
                let mut server_shutdown = std::pin::pin!(async move {
                    let _ = stopped_server.await;
                });
                let mut client_shutdown = std::pin::pin!(async move {
                    let _ = stopped_client.await;
                });
                let mut server_run = Box::pin(server.run(&mut server_shutdown));
                let mut client_run = Box::pin(client.run(&mut client_shutdown));
                let native =
                    |event: &RoleEvent| matches!(event, RoleEvent::RouteActive(PathKind::Native));
                tokio::select! {
                    result = &mut server_run => {
                        panic!("server ended during the dial: {result:?}")
                    }
                    result = &mut client_run => {
                        panic!("client ended during the dial: {result:?}")
                    }
                    _ = log.wait(&native) => {}
                }
                let ready = |event: &RoleEvent| matches!(event, RoleEvent::ListenerReady(_));
                let Some(RoleEvent::ListenerReady(listener)) = log.find(&ready) else {
                    panic!("client listener missing after the carrier dial");
                };
                forward_and_echo(
                    listener,
                    b"client-no-reserve",
                    &mut server_run,
                    &mut client_run,
                    "client no reserve",
                )
                .await;
                assert_eq!(echo.count(), 1);
                // The relay's only place is taken, by the Server: the Client got in without one.
                let key = PublicKey::from_bytes(&service.public_key_bytes()).expect("service key");
                let probe = bare_client(&probe_identity, key).await;
                assert!(
                    probe.reserve_relay(pin).await.is_err(),
                    "the single reservation place is held"
                );
                probe.close().await.expect("probe endpoint closes");
                stop_server.send(()).expect("server running");
                stop_client.send(()).expect("client running");
                let (s, c) = tokio::join!(server_run, client_run);
                s.expect("server run joins");
                c.expect("client run joins");
            }
            let (s, c) = tokio::join!(server.shutdown(), client.shutdown());
            s.expect("server closes");
            c.expect("client closes");

            relay.stop().await.expect("relay stops");
            echo.close().await;
            transit.close().await.expect("transit closes");
            probe_claim_free(NoReserveSeed(1), "service identity claim released").await;
            probe_claim_free(NoReserveSeed(2), "caller identity claim released").await;
            probe_claim_free(NoReserveSeed(3), "probe identity claim released").await;
            probe_claim_free(NO_RESERVE_TRANSIT, "no-reserve transit claim released").await;
        }),
    )
    .await
    .expect("client no-reserve case completes within its budget");
}

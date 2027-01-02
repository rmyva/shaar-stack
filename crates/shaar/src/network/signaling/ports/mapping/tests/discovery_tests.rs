use super::super::upnp::fake::{self, Fake, Script};
use super::super::{Gateway, MapError, Protocol, map_upnp, upnp};
use std::{
    net::{IpAddr, Ipv4Addr},
    time::Duration,
};

const LOCAL: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);
const PORT: u16 = 48_896;
const BUDGET: Duration = Duration::from_secs(2);

#[tokio::test]
async fn map_upnp_uses_discovered_service_and_counts_each_request() {
    let server = fake::start(fake::Script {
        answer_destination: Some("239.255.255.250:1900".parse().unwrap()),
        ..fake::Script::standard()
    })
    .await;
    let mapping = map_upnp(
        Gateway {
            address: server.ssdp,
            upnp: server.ssdp,
            local: LOCAL,
        },
        PORT,
        Duration::from_secs(7200),
        BUDGET,
    )
    .await
    .unwrap();
    assert_eq!(mapping.protocol, Protocol::Upnp);
    server.wait_for_searches(2).await;
    assert_eq!(server.searches(), 2);
    assert_eq!(server.searches_to(server.ssdp), 1);
    assert_eq!(server.searches_to(server.multicast), 1);
    assert_eq!(server.gets(), ["/rootDesc.xml"]);
    assert_eq!(server.actions(), ["AddPortMapping", "GetExternalIPAddress"]);
}

#[tokio::test]
async fn map_upnp_accepts_a_unicast_only_ssdp_response() {
    let server = fake::start(fake::Script {
        answer_unicast_only: true,
        ..fake::Script::standard()
    })
    .await;
    let mapping = map_upnp(
        Gateway {
            address: server.ssdp,
            upnp: server.ssdp,
            local: LOCAL,
        },
        PORT,
        Duration::from_secs(7200),
        BUDGET,
    )
    .await
    .unwrap();
    assert_eq!(mapping.protocol, Protocol::Upnp);
    server.wait_for_searches(2).await;
    assert_eq!(server.searches(), 2);
    assert_eq!(server.searches_to(server.ssdp), 1);
    assert_eq!(server.searches_to(server.multicast), 1);
    assert_eq!(server.gets(), ["/rootDesc.xml"]);
    assert_eq!(server.actions(), ["AddPortMapping", "GetExternalIPAddress"]);
}

#[tokio::test]
async fn wrong_ssdp_target_and_off_host_location_do_not_fetch() {
    let wrong = fake::Script {
        st: "urn:schemas-upnp-org:device:Basic:1".to_owned(),
        ..fake::Script::standard()
    };
    let server = fake::start(wrong).await;
    let result = map_upnp(
        Gateway {
            address: server.ssdp,
            upnp: server.ssdp,
            local: LOCAL,
        },
        PORT,
        Duration::from_secs(7200),
        Duration::from_millis(600),
    )
    .await;
    assert_eq!(result, Err(MapError::Silent));
    server.wait_for_searches(4).await;
    assert_eq!(server.searches(), 4);
    assert_eq!(server.searches_to(server.ssdp), 2);
    assert_eq!(server.searches_to(server.multicast), 2);
    assert!(server.gets().is_empty());
    assert!(server.posts().is_empty());
    drop(server);

    let off_host = fake::Script {
        location_host: Some("192.0.2.99".to_owned()),
        ..fake::Script::standard()
    };
    let server = fake::start(off_host).await;
    let result = map_upnp(
        Gateway {
            address: server.ssdp,
            upnp: server.ssdp,
            local: LOCAL,
        },
        PORT,
        Duration::from_secs(7200),
        BUDGET,
    )
    .await;
    assert_eq!(result, Err(MapError::Unsupported));
    server.wait_for_searches(2).await;
    assert_eq!(server.searches(), 2);
    assert_eq!(server.searches_to(server.ssdp), 1);
    assert_eq!(server.searches_to(server.multicast), 1);
    assert!(server.gets().is_empty());
    assert!(server.posts().is_empty());
    drop(server);

    let wrong_source = fake::Script {
        response_source: Some(Ipv4Addr::new(192, 0, 2, 99)),
        ..fake::Script::standard()
    };
    let server = fake::start(wrong_source).await;
    let result = map_upnp(
        Gateway {
            address: server.ssdp,
            upnp: server.ssdp,
            local: LOCAL,
        },
        PORT,
        Duration::from_secs(7200),
        Duration::from_millis(600),
    )
    .await;
    assert_eq!(result, Err(MapError::Silent));
    server.wait_for_searches(4).await;
    assert_eq!(server.searches(), 4);
    assert_eq!(server.searches_to(server.ssdp), 2);
    assert_eq!(server.searches_to(server.multicast), 2);
    assert!(server.gets().is_empty());
    assert!(server.posts().is_empty());
}

#[tokio::test]
async fn one_valid_service_maps_without_status_probe() {
    let standard = Script::standard();
    let script = Script {
        soap: Box::new(|name, body| {
            if name == "GetStatusInfo" {
                (401, String::new())
            } else {
                (Script::standard().soap)(name, body)
            }
        }),
        ..standard
    };
    let server = fake::start(script).await;
    let result = map_upnp(
        Gateway {
            address: server.ssdp,
            upnp: server.ssdp,
            local: LOCAL,
        },
        PORT,
        Duration::from_secs(7200),
        BUDGET,
    )
    .await
    .unwrap();
    assert_eq!(result.protocol, Protocol::Upnp);
    server.wait_for_searches(2).await;
    assert_eq!(server.searches(), 2);
    assert_eq!(server.searches_to(server.ssdp), 1);
    assert_eq!(server.searches_to(server.multicast), 1);
    assert_eq!(server.gets(), ["/rootDesc.xml"]);
    assert_eq!(server.actions(), ["AddPortMapping", "GetExternalIPAddress"]);
}

fn gateway_for(server: &Fake) -> Gateway {
    Gateway {
        address: server.ssdp,
        upnp: server.ssdp,
        local: LOCAL,
    }
}

#[tokio::test]
async fn ssdp_search_finds_the_answer_on_the_capth_datagram() {
    let server = fake::start(Script {
        junk_answers: upnp::SSDP_RECEIVE_CAP - 1,
        ..Script::standard()
    })
    .await;
    let mapping = map_upnp(
        gateway_for(&server),
        PORT,
        Duration::from_secs(7200),
        BUDGET,
    )
    .await
    .unwrap();
    assert_eq!(mapping.protocol, Protocol::Upnp);
    assert_eq!(server.gets(), ["/rootDesc.xml"]);
}

#[tokio::test]
async fn ssdp_search_stops_after_the_cap_of_ignored_datagrams() {
    let server = fake::start(Script {
        junk_answers: upnp::SSDP_RECEIVE_CAP,
        ..Script::standard()
    })
    .await;
    let started = std::time::Instant::now();
    let result = map_upnp(
        gateway_for(&server),
        PORT,
        Duration::from_secs(7200),
        BUDGET,
    )
    .await;
    assert_eq!(result, Err(MapError::Silent));
    // The cap ended the search, not the 2 s budget: the junk arrives within milliseconds.
    assert!(started.elapsed() < BUDGET / 2, "{:?}", started.elapsed());
    assert!(server.gets().is_empty());
    assert!(server.posts().is_empty());
}

#[tokio::test]
async fn an_oversized_datagram_consumes_one_slot_of_the_cap() {
    // One oversized datagram plus CAP - 2 junk ones are CAP - 1 ignored datagrams: the valid
    // answer is the CAP-th and is read.
    let server = fake::start(Script {
        junk_answers: upnp::SSDP_RECEIVE_CAP - 2,
        oversized_junk: true,
        ..Script::standard()
    })
    .await;
    let mapping = map_upnp(
        gateway_for(&server),
        PORT,
        Duration::from_secs(7200),
        BUDGET,
    )
    .await
    .unwrap();
    assert_eq!(mapping.protocol, Protocol::Upnp);
    // One oversized datagram plus CAP - 1 junk ones are CAP ignored datagrams: the search ends
    // before the valid answer.
    let server = fake::start(Script {
        junk_answers: upnp::SSDP_RECEIVE_CAP - 1,
        oversized_junk: true,
        ..Script::standard()
    })
    .await;
    let result = map_upnp(
        gateway_for(&server),
        PORT,
        Duration::from_secs(7200),
        BUDGET,
    )
    .await;
    assert_eq!(result, Err(MapError::Silent));
    assert!(server.gets().is_empty());
}

#[tokio::test]
async fn an_oversized_ssdp_datagram_is_ignored_and_the_valid_answer_is_used() {
    let server = fake::start(Script {
        oversized_junk: true,
        ..Script::standard()
    })
    .await;
    let mapping = map_upnp(
        gateway_for(&server),
        PORT,
        Duration::from_secs(7200),
        BUDGET,
    )
    .await
    .unwrap();
    assert_eq!(mapping.protocol, Protocol::Upnp);
    assert_eq!(server.gets(), ["/rootDesc.xml"]);
}

#[test]
fn production_ipv4_search_destination_is_ssdp_multicast() {
    assert_eq!(
        upnp::ssdp_destination("192.0.2.1:1900".parse().unwrap()),
        "239.255.255.250:1900".parse().unwrap()
    );
}

#[tokio::test]
async fn an_empty_url_base_resolves_relative_control_url_against_the_description() {
    let _flake = crate::startup::facade::tests::Flake959Guard::new("upnp_empty_url_base", || {
        "empty URLBase must resolve relative controlURL".to_owned()
    });
    for url_base in ["<URLBase></URLBase>", "<URLBase/>"] {
        let desc = fake::description(&[(
            "urn:schemas-upnp-org:service:WANIPConnection:1",
            "ctl/IPConn",
        )])
        .replacen("<device>", &format!("{url_base}<device>"), 1);
        let server = fake::start(Script {
            path: "/upnp/rootDesc.xml".to_owned(),
            description: desc,
            ..Script::standard()
        })
        .await;
        let mapping = map_upnp(
            gateway_for(&server),
            PORT,
            Duration::from_secs(7200),
            BUDGET,
        )
        .await
        .unwrap();
        assert_eq!(mapping.protocol, Protocol::Upnp);
        assert_eq!(server.gets(), ["/upnp/rootDesc.xml"]);
        assert_eq!(server.actions(), ["AddPortMapping", "GetExternalIPAddress"]);
        assert_eq!(server.posts()[0].path, "/upnp/ctl/IPConn");
    }
}

#[tokio::test]
async fn a_url_base_naming_another_host_is_refused() {
    let _flake = crate::startup::facade::tests::Flake959Guard::new("upnp_foreign_url_base", || {
        "foreign URLBase must be refused".to_owned()
    });
    let desc = fake::description(&[(
        "urn:schemas-upnp-org:service:WANIPConnection:1",
        "/ctl/IPConn",
    )])
    .replacen(
        "<device>",
        "<URLBase>http://192.0.2.99:5000/upnp/</URLBase><device>",
        1,
    );
    let server = fake::start(Script {
        description: desc,
        ..Script::standard()
    })
    .await;
    let result = map_upnp(
        gateway_for(&server),
        PORT,
        Duration::from_secs(7200),
        BUDGET,
    )
    .await;
    assert_eq!(result, Err(MapError::Unsupported));
    assert_eq!(server.gets(), ["/rootDesc.xml"]);
    assert!(server.posts().is_empty());
}

#[tokio::test]
async fn upnp_renewal_cap_renews_within_cap_even_for_long_lease() {
    assert_eq!(super::super::keeper::UPNP_RENEW, Duration::from_secs(600));
    let _flake = crate::startup::facade::tests::Flake959Guard::new("upnp_renewal_cap", || {
        "UPnP renewal must fire within the cap".to_owned()
    });
    let pcp = super::fake(|_, _| Vec::new()).await;
    let server = fake::start(Script::standard()).await;
    let control = crate::native_discovery::runtime::clock::TestClock::new(1_000_000_000);
    let keeper = super::super::Keeper::start_with_tuning(
        Gateway {
            address: pcp.address,
            upnp: server.ssdp,
            local: LOCAL,
        },
        PORT,
        super::super::Timing {
            lifetime: Duration::from_secs(7200),
            request_budget: Duration::from_secs(2),
            min_renew: Duration::from_secs(30),
            retry: Duration::from_millis(100),
            silent_retry: Duration::from_secs(600),
            recheck: Duration::from_secs(180),
        },
        super::super::keeper::Tuning {
            upnp_renew: Duration::from_millis(250),
            wake: super::super::keeper::Wake::with_clock(control.clock(), Duration::from_secs(60)),
        },
    );
    let mut state = keeper.watch();
    tokio::time::timeout(
        Duration::from_secs(5),
        state.wait_for(|now| {
            matches!(now, super::super::State::Mapped(mapping) if mapping.protocol == Protocol::Upnp)
        }),
    )
    .await
    .expect("UPnP mapped in time")
    .expect("keeper alive");
    let first_sent = server
        .posts()
        .iter()
        .find(|post| post.action.ends_with("#AddPortMapping"))
        .expect("first mapping post")
        .sent;
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if server
                .posts()
                .iter()
                .filter(|post| post.action.ends_with("#AddPortMapping"))
                .count()
                >= 2
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("second mapping post in time");
    let second_sent = server
        .posts()
        .iter()
        .filter(|post| post.action.ends_with("#AddPortMapping"))
        .nth(1)
        .expect("second mapping post")
        .sent;
    let elapsed = second_sent.duration_since(first_sent);
    assert!(elapsed >= Duration::from_millis(200) && elapsed < Duration::from_secs(2));
    tokio::time::timeout(Duration::from_secs(5), keeper.stop())
        .await
        .expect("keeper stopped in time");
}

#[tokio::test]
async fn wall_clock_jump_triggers_immediate_upnp_renewal() {
    let _flake = crate::startup::facade::tests::Flake959Guard::new("upnp_wake_renewal", || {
        "wall-clock jump must trigger immediate UPnP renewal".to_owned()
    });
    let pcp = super::fake(|_, _| Vec::new()).await;
    let server = fake::start(Script::standard()).await;
    let control = crate::native_discovery::runtime::clock::TestClock::new(1_000_000_000);
    let keeper = super::super::Keeper::start_with_tuning(
        Gateway {
            address: pcp.address,
            upnp: server.ssdp,
            local: LOCAL,
        },
        PORT,
        super::super::Timing {
            lifetime: Duration::from_secs(7200),
            request_budget: Duration::from_secs(2),
            min_renew: Duration::from_secs(30),
            retry: Duration::from_secs(30),
            silent_retry: Duration::from_secs(600),
            recheck: Duration::from_secs(180),
        },
        super::super::keeper::Tuning {
            upnp_renew: Duration::from_secs(600),
            wake: super::super::keeper::Wake::with_clock(
                control.clock(),
                Duration::from_millis(20),
            ),
        },
    );
    let mut state = keeper.watch();
    tokio::time::timeout(
        Duration::from_secs(5),
        state.wait_for(|now| {
            matches!(now, super::super::State::Mapped(mapping) if mapping.protocol == Protocol::Upnp)
        }),
    )
    .await
    .expect("UPnP mapped in time")
    .expect("keeper alive");
    let adds_before = server
        .posts()
        .iter()
        .filter(|post| post.action.ends_with("#AddPortMapping"))
        .count();
    control.set_wall(1_000_000_000 + 3 * 3_600 * 1_000_000);
    control.set_monotonic(5_000_000);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if server
                .posts()
                .iter()
                .filter(|post| post.action.ends_with("#AddPortMapping"))
                .count()
                > adds_before
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("renewal after wall-clock jump in time");
    tokio::time::timeout(Duration::from_secs(5), keeper.stop())
        .await
        .expect("keeper stopped in time");
}

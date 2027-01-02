//! A router whose UPnP service moves to another port while its SSDP address stays, as after a
//! restart: the keeper finds it again, and until then keeps what it holds.

use super::*;
use crate::network::signaling::ports::mapping::tests::fake as fake_udp;
use crate::network::signaling::ports::mapping::upnp::{self, fake};
use crate::network::signaling::ports::recv_past_reset;
use crate::startup::facade::tests::Flake959Guard;
use std::{
    net::{IpAddr, Ipv4Addr, SocketAddr},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream, UdpSocket},
    sync::Notify,
    task::JoinHandle,
};

const LOCAL: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);
const PORT: u16 = 48_896;
const SERVICE: &str = "urn:schemas-upnp-org:service:WANIPConnection:1";
/// The renewal cap of these tests: a renewal is due soon after every grant.
const CAP: Duration = Duration::from_millis(300);
/// The bound of one wait of a test; a failed request takes at most its budget of one second.
const LIMIT: Duration = Duration::from_secs(10);

/// How the service at the old port stops working.
#[derive(Clone, Copy, Debug)]
enum Failure {
    /// Nothing listens there.
    Closed,
    /// It answers with an HTTP status and no SOAP error.
    NotFound,
    /// It takes the request and never answers.
    Silent,
}

/// One of the two HTTP services of the router and what it was asked.
#[derive(Clone, Default)]
struct Service {
    /// `AddPortMapping` requests received, and those answered with a grant.
    adds: Arc<AtomicUsize>,
    grants: Arc<AtomicUsize>,
    deletes: Arc<AtomicUsize>,
    /// Holds every `AddPortMapping` without an answer.
    hold: Arc<AtomicBool>,
    not_found: Arc<AtomicBool>,
    close: Arc<Notify>,
}

struct MovingRouter {
    ssdp: SocketAddr,
    moved: Arc<AtomicBool>,
    old: Service,
    new: Service,
    tasks: [JoinHandle<()>; 3],
}

impl MovingRouter {
    async fn start(permanent: bool) -> Self {
        let socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let ssdp = socket.local_addr().unwrap();
        // The searches of the product stay on the loopback: no multicast leaves a test.
        upnp::note_search_endpoint(ssdp);
        let old_http = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let new_http = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let old_address = old_http.local_addr().unwrap();
        let new_address = new_http.local_addr().unwrap();
        let moved = Arc::new(AtomicBool::new(false));
        let (old, new) = (Service::default(), Service::default());
        let seen = Arc::clone(&moved);
        let search = tokio::spawn(async move {
            let mut buffer = [0; 2048];
            while let Ok((length, from)) = recv_past_reset(&socket, &mut buffer).await {
                if !buffer[..length].starts_with(b"M-SEARCH") {
                    continue;
                }
                let location = if seen.load(Ordering::SeqCst) {
                    new_address
                } else {
                    old_address
                };
                let response = format!(
                    "HTTP/1.1 200 OK\r\nLOCATION: http://{location}/root.xml\r\n\
                     ST: urn:schemas-upnp-org:device:InternetGatewayDevice:1\r\n\r\n"
                );
                let _ = socket.send_to(response.as_bytes(), from).await;
            }
        });
        let tasks = [
            search,
            serve(old_http, old.clone(), permanent),
            serve(new_http, new.clone(), permanent),
        ];
        Self {
            ssdp,
            moved,
            old,
            new,
            tasks,
        }
    }

    /// The service leaves its old port: later searches name the new one.
    fn restart(&self, failure: Failure) {
        self.moved.store(true, Ordering::SeqCst);
        match failure {
            Failure::Closed => self.old.close.notify_one(),
            Failure::NotFound => self.old.not_found.store(true, Ordering::SeqCst),
            Failure::Silent => self.old.hold.store(true, Ordering::SeqCst),
        }
    }

    fn keeper(&self, silent_gateway: SocketAddr) -> Keeper {
        let tuning = Tuning {
            upnp_renew: CAP,
            ..Tuning::system()
        };
        Keeper::start_with_tuning(
            Gateway {
                address: silent_gateway,
                upnp: self.ssdp,
                local: LOCAL,
            },
            PORT,
            Timing {
                lifetime: Duration::from_secs(7200),
                request_budget: Duration::from_secs(1),
                min_renew: Duration::from_millis(50),
                retry: Duration::from_millis(100),
                silent_retry: Duration::from_secs(600),
                recheck: Duration::from_secs(60),
            },
            tuning,
        )
    }
}

impl Drop for MovingRouter {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
        upnp::forget_search_endpoint(self.ssdp);
    }
}

fn serve(listener: TcpListener, service: Service, permanent: bool) -> JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            let accepted = tokio::select! {
                biased;
                () = service.close.notified() => break,
                accepted = listener.accept() => accepted,
            };
            let Ok((stream, _)) = accepted else {
                break;
            };
            tokio::spawn(answer(stream, service.clone(), permanent));
        }
    })
}

async fn answer(mut stream: TcpStream, service: Service, permanent: bool) {
    let Some(text) = read_request(&mut stream).await else {
        return;
    };
    if text.starts_with("GET") {
        let body = fake::description(&[(SERVICE, "/ctl/IPConn")]);
        let _ = reply_status(&mut stream, 200, &body).await;
        return;
    }
    let action = text
        .lines()
        .find_map(|line| line.strip_prefix("SOAPAction:"))
        .and_then(|line| line.trim().trim_matches('"').rsplit('#').next())
        .unwrap_or_default();
    let add = action == "AddPortMapping";
    if action == "DeletePortMapping" {
        service.deletes.fetch_add(1, Ordering::SeqCst);
    }
    if add {
        assert!(text.contains(&format!("<NewExternalPort>{PORT}</NewExternalPort>")));
        assert!(text.contains(&format!("<NewInternalPort>{PORT}</NewInternalPort>")));
        service.adds.fetch_add(1, Ordering::SeqCst);
        if service.hold.load(Ordering::SeqCst) {
            hold_connection(&mut stream).await;
            return;
        }
    }
    let (status, body) = if service.not_found.load(Ordering::SeqCst) {
        (404, "<html>gone</html>".to_owned())
    } else if add && permanent && !text.contains("<NewLeaseDuration>0<") {
        fake::fault(725)
    } else if action == "GetExternalIPAddress" {
        (200, fake::external_answer())
    } else {
        (200, fake::answer(action, ""))
    };
    if add && status == 200 {
        service.grants.fetch_add(1, Ordering::SeqCst);
    }
    let _ = reply_status(&mut stream, status, &body).await;
}

async fn read_request(stream: &mut TcpStream) -> Option<String> {
    let mut bytes = Vec::new();
    let mut chunk = [0; 4096];
    let header_end;
    loop {
        let n = stream.read(&mut chunk).await.ok()?;
        if n == 0 {
            return None;
        }
        bytes.extend_from_slice(&chunk[..n]);
        if let Some(index) = bytes.windows(4).position(|window| window == b"\r\n\r\n") {
            header_end = index + 4;
            break;
        }
    }
    let headers = String::from_utf8_lossy(&bytes[..header_end]);
    let content_length = headers
        .lines()
        .find_map(|line| {
            line.split_once(':')
                .filter(|(key, _)| key.eq_ignore_ascii_case("content-length"))
                .and_then(|(_, value)| value.trim().parse::<usize>().ok())
        })
        .unwrap_or(0);
    while bytes.len() < header_end + content_length {
        let n = stream.read(&mut chunk).await.ok()?;
        if n == 0 {
            return None;
        }
        bytes.extend_from_slice(&chunk[..n]);
    }
    Some(String::from_utf8_lossy(&bytes[..header_end + content_length]).into_owned())
}

async fn hold_connection(stream: &mut TcpStream) {
    let mut buf = [0; 1024];
    while stream.read(&mut buf).await.unwrap_or(0) != 0 {}
}

async fn reply_status(stream: &mut TcpStream, status: u16, body: &str) -> std::io::Result<()> {
    let reason = match status {
        200 => "OK",
        404 => "Not Found",
        500 => "Internal Server Error",
        _ => "Error",
    };
    let response = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: text/xml\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(response.as_bytes()).await
}

/// Waits, within `LIMIT`, until `count` reaches `wanted`.
async fn reached(count: &AtomicUsize, wanted: usize) {
    timeout(LIMIT, async {
        while count.load(Ordering::SeqCst) < wanted {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the router was asked in time");
}

/// Waits, within `LIMIT`, until the keeper publishes a UPnP mapping.
async fn mapped(state: &mut watch::Receiver<State>) {
    timeout(
        LIMIT,
        state.wait_for(
            |now| matches!(now, State::Mapped(mapping) if mapping.protocol == Protocol::Upnp),
        ),
    )
    .await
    .expect("mapped in time")
    .expect("keeper alive");
}

#[tokio::test]
async fn upnp_renewal_rediscovers_after_failures_for_finite_and_permanent_leases() {
    let _flake = Flake959Guard::new("upnp_recovery", || "UPnP recovery regression".to_owned());
    for permanent in [false, true] {
        for failure in [Failure::Closed, Failure::NotFound, Failure::Silent] {
            let pcp = fake_udp(|_, _| Vec::new()).await;
            let router = MovingRouter::start(permanent).await;
            let keeper = router.keeper(pcp.address);
            let mut state = keeper.watch();
            mapped(&mut state).await;

            router.restart(failure);
            reached(&router.new.adds, 1).await;
            // Nothing says that a lease ended: the port stays published while it is asked for.
            if !permanent && matches!(failure, Failure::Closed | Failure::Silent) {
                assert!(
                    matches!(*state.borrow(), State::Mapped(_)),
                    "{failure:?}: the held mapping stays published"
                );
            }
            // A second grant is a renewal of what the search found, at its new port.
            reached(&router.new.grants, 2).await;
            mapped(&mut state).await;

            timeout(LIMIT, keeper.stop()).await.expect("keeper stopped");
            reached(&router.new.deletes, 1).await;
        }
    }
}

#[tokio::test]
async fn stop_during_upnp_rediscovery_releases_the_old_grant() {
    let _flake = Flake959Guard::new("upnp_stop_rediscovery", || {
        "stop releases old UPnP grant".to_owned()
    });
    let pcp = fake_udp(|_, _| Vec::new()).await;
    let router = MovingRouter::start(false).await;
    router.new.hold.store(true, Ordering::SeqCst);
    let keeper = router.keeper(pcp.address);
    let mut state = keeper.watch();
    mapped(&mut state).await;

    router.restart(Failure::NotFound);
    reached(&router.new.adds, 1).await;
    timeout(LIMIT, keeper.stop()).await.expect("keeper stopped");
    reached(&router.old.deletes, 1).await;
    assert_eq!(router.new.grants.load(Ordering::SeqCst), 0);
}

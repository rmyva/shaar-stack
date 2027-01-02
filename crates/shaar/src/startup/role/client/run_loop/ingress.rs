//! The local ingress of the composed Client: accepted connections, tracked SDK opens, the workers
//! that forward them, and the inputs that wait for a route.

use std::collections::VecDeque;
use std::future::Future;
use std::time::Duration;

use tokio::time::Instant;

use super::*;

/// How long after its accept an input whose open was lost with a session may still be opened.
const PARK_BOUND: Duration = Duration::from_secs(10);

/// Pause after a failed local accept (for example descriptor exhaustion, which
/// fails again immediately): 10 ms doubling to 1 s, reset by a successful accept.
#[derive(Default)]
struct AcceptBackoff(u32);

impl AcceptBackoff {
    const BASE: Duration = Duration::from_millis(10);
    const CAP: Duration = Duration::from_secs(1);

    fn failed(&mut self) -> Duration {
        let delay = Self::BASE
            .saturating_mul(1_u32 << self.0.min(16))
            .min(Self::CAP);
        self.0 = self.0.saturating_add(1);
        delay
    }

    fn succeeded(&mut self) {
        self.0 = 0;
    }
}

/// [`AcceptBackoff`] for a loop that keeps serving other events during the pause:
/// the pause is part of the next accept, not of the loop.
#[derive(Default)]
pub struct PacedAccept {
    backoff: AcceptBackoff,
    resume: Option<Instant>,
}

impl PacedAccept {
    /// cancel-safe: YES if `accept` is; the end of the pause is kept.
    pub async fn wait<T>(
        &self,
        accept: impl Future<Output = std::io::Result<T>>,
    ) -> std::io::Result<T> {
        if let Some(at) = self.resume {
            tokio::time::sleep_until(at).await;
        }
        accept.await
    }

    /// The accepted value, or `None` after a failure, which starts the next pause.
    pub fn settle<T>(&mut self, accepted: std::io::Result<T>) -> Option<T> {
        match accepted {
            Ok(value) => {
                self.backoff.succeeded();
                self.resume = None;
                Some(value)
            }
            Err(_) => {
                crate::network::observe::emit_str("shaar: local accept failed");
                self.resume = Some(Instant::now() + self.backoff.failed());
                None
            }
        }
    }
}

/// One admitted ingress event: an accepted local TCP connection or one
/// tracked SDK open request (`None` = the tracked receiver closed).
pub(super) enum Ingress {
    Tcp(std::io::Result<(TcpStream, SocketAddr)>),
    Tracked(Option<OpenReply>),
}

/// Waits for the next ingress event; `accept` is the accept of the listener, when there is one,
/// and starts after the pause of `accepts`. When both sources are enabled the
/// default (fair) select chooses between ready sources; a closed tracked
/// receiver disables only that source. Both primitives are cancel-safe.
pub(super) async fn next_ingress(
    accept: Option<impl Future<Output = std::io::Result<(TcpStream, SocketAddr)>>>,
    accepts: &PacedAccept,
    openings: &mut Option<tokio::sync::mpsc::Receiver<OpenReply>>,
) -> Ingress {
    let accept = async {
        match accept {
            Some(accept) => accepts.wait(accept).await,
            None => std::future::pending().await,
        }
    };
    match openings.as_mut() {
        Some(openings) => {
            tokio::select! {
                accepted = accept => Ingress::Tcp(accepted),
                request = openings.recv() => Ingress::Tracked(request),
            }
        }
        None => Ingress::Tcp(accept.await),
    }
}

/// Resolves at `at`; never without one. cancel-safe: YES — the instant is the caller's.
pub(super) async fn due_at(at: Option<Instant>) {
    match at {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending().await,
    }
}

/// The live lease and the worker set: borrowed field by field, because the
/// owned pump keeps `parts.payload` borrowed across the whole loop.
pub(super) type Lease = Option<(PathKind, Arc<dyn RouteLink>)>;
pub(in crate::startup::role::client) type Workers = JoinSet<Finished>;

/// What one forward worker ended with.
pub(in crate::startup::role::client) struct Finished {
    pub(super) kind: PathKind,
    pub(super) outcome: Result<ForwardStats, ForwardError>,
    /// The input, when its open was lost with the session.
    unopened: Option<Parked>,
}

/// An input whose open was lost with its session: not one byte of it was read.
struct Parked {
    input: LocalForward,
    /// The session that lost it: it is opened on another one only.
    lost: Arc<dyn RouteLink>,
    accepted: Instant,
}

impl Parked {
    /// Gives the input up: a tracked caller learns `why`, a local connection is closed.
    fn give_up(self, why: ForwardError) {
        if let LocalForward::Tracked { reply, .. } = self.input {
            let _ = reply.send(Err(why));
        }
    }
}

/// The inputs of the loop that wait for a route.
#[derive(Default)]
pub(in crate::startup::role::client) struct Waiting {
    /// The connection that ended a pause of the command-line Client: it waits for the new round.
    pub(in crate::startup::role::client) round: Option<TcpStream>,
    /// Inputs whose open was lost with a session, in the order of their loss.
    parked: VecDeque<Parked>,
}

impl Waiting {
    /// How many inputs are parked: each keeps its place among the forwards.
    pub(super) fn parked(&self) -> usize {
        self.parked.len()
    }

    /// Parks the lost input of `finished` while its bound lasts and returns nothing; every other
    /// end of a worker is returned as it is, a tracked caller past the bound being told.
    pub(super) fn settle(
        &mut self,
        finished: Finished,
    ) -> Option<(PathKind, Result<ForwardStats, ForwardError>)> {
        if let Some(parked) = finished.unopened {
            if parked.accepted.elapsed() < PARK_BOUND {
                self.parked.push_back(parked);
                return None;
            }
            parked.give_up(ForwardError::PathUnavailable);
        }
        Some((finished.kind, finished.outcome))
    }

    /// The first parked input that the session of `link` did not lose, made ready for it. A
    /// tracked caller that went away is dropped on the way.
    fn take_for(
        &mut self,
        kind: PathKind,
        link: &Arc<dyn RouteLink>,
    ) -> Option<(LocalForward, Instant)> {
        loop {
            let at = self
                .parked
                .iter()
                .position(|parked| !Arc::ptr_eq(&parked.lost, link))?;
            let parked = self.parked.remove(at)?;
            match parked.input {
                LocalForward::Tracked { reply, .. } if reply.is_closed() => {}
                LocalForward::Tracked { reply, .. } => {
                    return Some((LocalForward::Tracked { kind, reply }, parked.accepted));
                }
                input @ LocalForward::Tcp(_) => return Some((input, parked.accepted)),
            }
        }
    }

    /// When the next bound runs out.
    pub(super) fn due(&self) -> Option<Instant> {
        self.parked
            .iter()
            .map(|parked| parked.accepted + PARK_BOUND)
            .min()
    }

    /// Gives up the inputs whose bound ran out.
    pub(super) fn expire(&mut self) {
        let now = Instant::now();
        for _ in 0..self.parked.len() {
            if let Some(parked) = self.parked.pop_front() {
                if now < parked.accepted + PARK_BOUND {
                    self.parked.push_back(parked);
                } else {
                    parked.give_up(ForwardError::PathUnavailable);
                }
            }
        }
    }

    /// Gives every parked input up with why the role ends.
    pub(super) fn refuse(&mut self, why: ForwardError) {
        while let Some(parked) = self.parked.pop_front() {
            parked.give_up(why);
        }
    }
}

/// Starts one worker that forwards `input` over `link`.
fn spawn_worker(
    (kind, link): (PathKind, &Arc<dyn RouteLink>),
    workers: &mut Workers,
    input: LocalForward,
    accepted: Instant,
    context: &SinkContext,
) {
    let link = Arc::clone(link);
    let context = context.clone();
    workers.spawn(context.wrap_gated(
        async move {
            let (outcome, unopened) = match link.forward(input).await {
                Ok(stats) => (Ok(stats), None),
                Err(failed) => {
                    let unopened = failed.input.map(|input| Parked {
                        input,
                        lost: Arc::clone(&link),
                        accepted,
                    });
                    (Err(failed.error), unopened)
                }
            };
            Finished {
                kind,
                outcome,
                unopened,
            }
        },
        WorkLane::Worker,
    ));
}

/// Admits one TCP stream under the live lease and the worker cap.
pub(super) fn spawn_tcp_forward(
    lease: &Lease,
    workers: &mut Workers,
    stream: TcpStream,
    context: &SinkContext,
) {
    if let Some((kind, link)) = lease.as_ref() {
        let input = LocalForward::Tcp(stream);
        spawn_worker((*kind, link), workers, input, Instant::now(), context);
    }
}

/// Admits one tracked SDK open request: the captured lease is re-checked,
/// already-cancelled callers are skipped, and a missing lease answers
/// `PathUnavailable` — never a remembered kind. No `ForwardStarted` is
/// emitted: only raw TCP probes count as forward starts.
pub(super) fn spawn_tracked_forward(
    lease: &Lease,
    workers: &mut Workers,
    reply: OpenReply,
    context: &SinkContext,
) {
    if reply.is_closed() {
        return;
    }
    match lease.as_ref() {
        Some((kind, link)) => {
            let input = LocalForward::Tracked { kind: *kind, reply };
            spawn_worker((*kind, link), workers, input, Instant::now(), context);
        }
        None => {
            let _ = reply.send(Err(ForwardError::PathUnavailable));
        }
    }
}

/// Opens the parked inputs that the live lease can take, up to the worker cap.
pub(super) fn spawn_parked(
    lease: &Lease,
    workers: &mut Workers,
    waiting: &mut Waiting,
    context: &SinkContext,
) {
    let Some((kind, link)) = lease.as_ref() else {
        return;
    };
    while workers.len() < MAX_FORWARDS
        && let Some((input, accepted)) = waiting.take_for(*kind, link)
    {
        spawn_worker((*kind, link), workers, input, accepted, context);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Error, Result};
    use tokio::time::timeout;

    /// The pause delays the next accept only, outlives a dropped waiter and ends
    /// with a success.
    #[tokio::test(start_paused = true)]
    async fn a_failed_accept_paces_the_next_one_across_dropped_waiters() {
        let mut accepts = PacedAccept::default();
        let failed: Result<()> = Err(Error::other("no descriptors"));
        let started = Instant::now();
        assert!(accepts.settle(failed).is_none());
        let early = timeout(Duration::from_millis(5), accepts.wait(async { Ok(()) })).await;
        assert!(early.is_err(), "the accept waits for the pause");
        accepts.wait(async { Ok(()) }).await.unwrap();
        let paused = started.elapsed();
        assert!(paused >= Duration::from_millis(10), "{paused:?}");
        assert!(paused < Duration::from_millis(15), "{paused:?}");
        assert_eq!(accepts.settle(Ok(7)), Some(7));
        let resumed = Instant::now();
        accepts.wait(async { Ok(()) }).await.unwrap();
        assert_eq!(resumed.elapsed(), Duration::ZERO);
    }

    #[test]
    fn failed_accepts_back_off_to_a_cap_and_success_resets() {
        let mut backoff = AcceptBackoff::default();
        let delays: Vec<Duration> = (0..12).map(|_| backoff.failed()).collect();
        assert_eq!(delays[0], Duration::from_millis(10));
        assert_eq!(delays[1], Duration::from_millis(20));
        assert!(delays.windows(2).all(|pair| pair[0] <= pair[1]));
        assert_eq!(delays[11], Duration::from_secs(1));
        assert!(delays.iter().all(|delay| *delay <= Duration::from_secs(1)));
        backoff.succeeded();
        assert_eq!(backoff.failed(), Duration::from_millis(10));
    }

    #[test]
    fn a_very_long_failure_run_never_overflows_or_exceeds_the_cap() {
        let mut backoff = AcceptBackoff(u32::MAX);
        assert_eq!(backoff.failed(), Duration::from_secs(1));
        assert_eq!(backoff.failed(), Duration::from_secs(1));
    }

    /// The pause after a failed accept is part of the next accept: an open is served during it.
    #[tokio::test(start_paused = true)]
    async fn a_tracked_open_is_served_during_the_pause_after_a_failed_accept() {
        let failing = || {
            let error = Error::other("no descriptors");
            Some(std::future::ready(Err::<(TcpStream, SocketAddr), _>(error)))
        };
        let mut accepts = PacedAccept::default();
        let (opens, receiver) = tokio::sync::mpsc::channel::<OpenReply>(1);
        let mut openings = Some(receiver);
        // Enough failures that the pause has reached its cap of one second.
        for _ in 0..8 {
            let Ingress::Tcp(failed) = next_ingress(failing(), &accepts, &mut openings).await
            else {
                panic!("only the accept can be ready");
            };
            assert!(accepts.settle(failed).is_none());
        }
        let (reply, _answer) = tokio::sync::oneshot::channel();
        opens.try_send(reply).expect("the queue has room");
        let started = Instant::now();
        let next = next_ingress(failing(), &accepts, &mut openings).await;
        assert!(matches!(next, Ingress::Tracked(Some(_))));
        assert_eq!(started.elapsed(), Duration::ZERO);
    }

    fn link() -> Arc<dyn RouteLink> {
        Arc::new(())
    }

    /// A worker that ended with a tracked open lost with the session of `lost`.
    fn lost_open(lost: &Arc<dyn RouteLink>) -> (Finished, OpenAnswer) {
        let (reply, answer) = tokio::sync::oneshot::channel();
        let finished = Finished {
            kind: PathKind::Native,
            outcome: Err(ForwardError::PathUnavailable),
            unopened: Some(Parked {
                input: LocalForward::Tracked {
                    kind: PathKind::Native,
                    reply,
                },
                lost: Arc::clone(lost),
                accepted: Instant::now(),
            }),
        };
        (finished, answer)
    }

    /// A lost open waits for another session, is made there as that path's, and is never handed
    /// back to the session that lost it.
    #[tokio::test(start_paused = true)]
    async fn a_lost_open_is_made_on_another_session_only() {
        let (dead, next) = (link(), link());
        let mut waiting = Waiting::default();
        let (finished, _answer) = lost_open(&dead);
        assert!(waiting.settle(finished).is_none(), "parked, not reported");
        assert_eq!(waiting.parked(), 1);
        assert!(waiting.take_for(PathKind::Native, &dead).is_none());
        assert!(matches!(
            waiting.take_for(PathKind::Yggdrasil, &next),
            Some((
                LocalForward::Tracked {
                    kind: PathKind::Yggdrasil,
                    ..
                },
                _
            ))
        ));
        assert_eq!(waiting.parked(), 0);
    }

    /// The bound runs from the accept: at its end the caller learns that no path took the open,
    /// and an open that is lost past it is reported at once.
    #[tokio::test(start_paused = true)]
    async fn a_parked_open_ends_at_its_bound_and_tells_its_caller() {
        let dead = link();
        let mut waiting = Waiting::default();
        let (finished, mut answer) = lost_open(&dead);
        assert!(waiting.settle(finished).is_none());
        assert_eq!(waiting.due(), Some(Instant::now() + PARK_BOUND));
        tokio::time::advance(PARK_BOUND - Duration::from_millis(1)).await;
        waiting.expire();
        assert_eq!(waiting.parked(), 1);
        tokio::time::advance(Duration::from_millis(1)).await;
        waiting.expire();
        assert_eq!(waiting.parked(), 0);
        assert_eq!(waiting.due(), None);
        assert!(matches!(
            answer.try_recv(),
            Ok(Err(ForwardError::PathUnavailable))
        ));

        let (late, mut answer) = lost_open(&dead);
        tokio::time::advance(PARK_BOUND).await;
        assert!(waiting.settle(late).is_some(), "past its bound");
        assert!(matches!(
            answer.try_recv(),
            Ok(Err(ForwardError::PathUnavailable))
        ));
    }

    /// The end of the role answers every parked open with its reason.
    #[tokio::test]
    async fn parked_opens_learn_why_the_role_ends() {
        let mut waiting = Waiting::default();
        let (finished, mut answer) = lost_open(&link());
        assert!(waiting.settle(finished).is_none());
        waiting.refuse(ForwardError::AccessDenied);
        assert_eq!(waiting.parked(), 0);
        assert!(matches!(
            answer.try_recv(),
            Ok(Err(ForwardError::AccessDenied))
        ));
    }
}

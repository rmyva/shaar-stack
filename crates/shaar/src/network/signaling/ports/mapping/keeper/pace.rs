//! How a keeper paces itself, what it is asked for and what it publishes.

use std::time::Duration;

use tokio::time::Instant;

use super::super::{Gateway, MapError, Mapping};
use super::wake::Wake;

/// How the keeper paces itself.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Timing {
    /// The lifetime asked for at every request.
    pub lifetime: Duration,
    /// The bound of one request.
    pub request_budget: Duration,
    /// The shortest wait before a renewal, however short the granted lifetime.
    pub min_renew: Duration,
    /// The wait before trying again after a refusal or a socket error.
    pub retry: Duration,
    /// The wait before trying again when the gateway did not answer at all.
    pub silent_retry: Duration,
    /// How often the home router is looked up while its mapping is held. The lookup is local,
    /// and a few minutes bounds how long a changed network keeps a stale port published.
    pub recheck: Duration,
}

/// The pace of the products: two hours asked and renewed at their half, three seconds per
/// request, and a new try after half a minute, or after ten minutes from a gateway that is silent.
pub const DEFAULT_TIMING: Timing = Timing {
    lifetime: Duration::from_secs(7200),
    request_budget: Duration::from_secs(3),
    min_renew: Duration::from_secs(30),
    retry: Duration::from_secs(30),
    silent_retry: Duration::from_secs(600),
    recheck: Duration::from_secs(180),
};

/// How long a stop waits for the answer of a first request that is in flight, so that a grant
/// the gateway has made is learned and released. The release that follows has its own bound.
pub(super) const STOP_GRACE: Duration = Duration::from_millis(500);

/// The longest wait before a UPnP mapping is asked for again: a restarted router loses its
/// table, and half of a long lease is too late to notice.
pub(in super::super) const UPNP_RENEW: Duration = Duration::from_secs(600);

/// Pacing beyond `Timing`: the UPnP renewal cap and the sleep detector. Tests replace both.
pub(in super::super) struct Tuning {
    pub(in super::super) upnp_renew: Duration,
    pub(in super::super) wake: Wake,
}

impl Tuning {
    pub(super) fn system() -> Self {
        Self {
            upnp_renew: UPNP_RENEW,
            wake: Wake::system(),
        }
    }
}

/// What the keeper holds now.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum State {
    /// No mapping is known to be live: the first request is not answered yet, or the granted
    /// lease ended before the renewal was due.
    Pending,
    /// The gateway granted this mapping (its external port may differ from the one asked for).
    Mapped(Mapping),
    /// The last request failed; the keeper tries again.
    Unavailable(MapError),
}

/// Which gateway the keeper asks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Source {
    /// This one.
    Fixed(Gateway),
    /// The home router the system names, looked up by the task, again after a failure and
    /// periodically while its mapping is held.
    Home,
}

/// Whether a role asks its router for a mapping of the port its endpoint is bound to.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum RouterMapping {
    /// No mapping is asked for.
    #[default]
    Off,
    /// The home router the system names is asked; the products use this.
    HomeRouter,
    /// This gateway is asked, at this pace: for tests and measurements.
    Gateway(Gateway, Timing),
}

/// Whether the grant of `mapping` is still live at the gateway.
pub(super) fn is_live(mapping: &Mapping) -> bool {
    match mapping.details.lease_deadline {
        None => true,
        Some(deadline) => Instant::now() < deadline,
    }
}

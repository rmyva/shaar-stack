//! What the keeper reports: the outcome lines and the published state.

use tokio::sync::watch;

use super::super::{MapError, Mapping, Protocol, Transport};
use super::State;

/// The class of a request result: a line is printed only when it changes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in super::super) enum Outcome {
    Granted(Protocol),
    Failed(MapError),
}

impl Outcome {
    pub(in super::super) fn of(result: &Result<Mapping, MapError>) -> Self {
        match result {
            Ok(mapping) => Self::Granted(mapping.protocol),
            Err(error) => Self::Failed(*error),
        }
    }
}

/// The line for `result` when its class differs from `previous`, else nothing. A grant names the
/// protocol and the granted lifetime, a failure its reason; never an address or a port.
pub(in super::super) fn outcome_line(
    previous: Option<Outcome>,
    result: &Result<Mapping, MapError>,
) -> Option<String> {
    if previous == Some(Outcome::of(result)) {
        return None;
    }
    Some(match result {
        Ok(mapping) => format!(
            "shaar: router mapping outcome=granted protocol={} lifetime_s={}",
            mapping.protocol.token(),
            mapping.lifetime.as_secs()
        ),
        Err(error) => format!("shaar: router mapping outcome=unavailable reason={error}"),
    })
}

pub(super) fn announce(
    transport: Transport,
    reported: &mut Option<Outcome>,
    result: &Result<Mapping, MapError>,
) {
    if let Some(line) = reported_line(transport, *reported, result) {
        crate::network::observe::emit(line);
    }
    *reported = Some(Outcome::of(result));
}

/// A transport-specific line only when the request outcome changed.
fn reported_line(
    transport: Transport,
    previous: Option<Outcome>,
    result: &Result<Mapping, MapError>,
) -> Option<String> {
    outcome_line(previous, result).map(|line| {
        if transport == Transport::Tcp {
            line.replace("router mapping outcome=", "router TCP mapping outcome=")
        } else {
            line
        }
    })
}

/// Publishes `Pending`, but only once: after a `Pending`, no identical state is published again
/// until another state was seen. A watch receiver keeps only the latest value, so a repeated
/// `Pending` would overwrite the first unseen one and could never be observed as a new change;
/// without the flag, `wait_for_renewal` could send a second `Pending` on top of the one the
/// expiry already published.
pub(super) fn publish_pending(pending: &mut bool, state: &watch::Sender<State>) {
    if !*pending {
        state.send_replace(State::Pending);
        *pending = true;
    }
}

/// Publishes the expired mapping's transient failure, or the original pending state.
pub(super) fn publish_expiry(
    pending: &mut bool,
    state: &watch::Sender<State>,
    transient: Option<MapError>,
) {
    if let Some(error) = transient {
        state.send_replace(State::Unavailable(error));
        *pending = false;
    } else {
        publish_pending(pending, state);
    }
}

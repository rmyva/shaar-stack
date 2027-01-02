//! The relay phase of a native dial: the end of the negotiation.

#![forbid(unsafe_code)]

use std::future::Future;

use tokio::time::{Instant, timeout_at};

use super::Denial;
use crate::network::{NetworkError, Session};
use crate::path::DialError;

/// The session that `dial` negotiates, once it carries a Native path: a Custom negotiation
/// connection is not yet a Native payload route. A denial in either step is noted.
/// cancel-safe: NO — handshakes may complete after cancellation.
pub(in crate::startup::role) async fn negotiated(
    dial: impl Future<Output = Result<Session, NetworkError>>,
    deadline: Instant,
    denial: &Denial,
) -> Result<Session, DialError> {
    let session = match timeout_at(deadline, dial).await {
        Ok(Ok(session)) => session,
        Ok(Err(error)) => {
            denial.note(error);
            return Err(DialError);
        }
        Err(_) => return Err(DialError),
    };
    match timeout_at(deadline, session.native_ready()).await {
        Ok(Ok(())) => Ok(session),
        Ok(Err(error)) => {
            denial.note(error);
            Err(DialError)
        }
        Err(_) => Err(DialError),
    }
}

//! In-process service streams: the application, not a TCP target, is the
//! other end of an admitted QUIC stream.
//!
//! Server side: [`Session::serve_streams`] hands every admitted stream and the
//! authenticated peer key to a handler. Client side: [`Session::open_stream`]
//! opens one stream after the same one-byte request/status exchange that
//! `forward` uses, on the wire protocol `shaar/tcp/2`. The worker of one forwarded
//! input of the Client is here too.

use std::{
    future::Future,
    io,
    panic::AssertUnwindSafe,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};

use futures::FutureExt;
use iroh::endpoint::VarInt;
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    sync::{oneshot, watch},
};

use super::{
    ForwardError, ForwardStats, LocalForward, ServeReport, Unforwarded, observe, protocol,
    pump::{self, Stream, Throttle, WaitDirection},
};
use crate::identity::PeerKey;
use crate::network::Session;
use crate::path::PathKind;

/// The longest a finished and dropped stream keeps the holder of its session waiting for the
/// peer to have all of it.
const DELIVERY_BOUND: Duration = Duration::from_secs(30);

/// One bidirectional byte stream to the service.
///
/// Reads end with end-of-file when the other side finishes its direction;
/// `shutdown` (or `AsyncWriteExt::shutdown`) finishes ours and keeps the
/// already written bytes deliverable. Dropping an unfinished QUIC stream
/// resets it: unsent bytes are discarded and the peer sees a reset.
/// In-memory pairs instead drain buffered bytes before EOF.
pub struct ServiceStream {
    inner: Inner,
    /// Present only for a slowed QUIC stream; both directions draw on one bucket.
    read_throttle: Option<Throttle>,
    write_throttle: Option<Throttle>,
    /// Held for the life of the stream, so that who holds its session learns when it is gone.
    user: Option<watch::Receiver<()>>,
}

enum Inner {
    Quic(Stream),
    /// Bounded local half of a tracked SDK open: the worker pumps the other
    /// half into the QUIC stream (`Session::forward_input`).
    Duplex(tokio::io::DuplexStream),
    /// Left behind while the stream is being dropped.
    Gone,
}

impl ServiceStream {
    pub(super) fn from_quic(stream: Stream) -> Self {
        let read_throttle = stream
            .limiter
            .clone()
            .map(|limiter| Throttle::new(limiter, WaitDirection::Read));
        let write_throttle = stream
            .limiter
            .clone()
            .map(|limiter| Throttle::new(limiter, WaitDirection::Write));
        Self {
            inner: Inner::Quic(stream),
            read_throttle,
            write_throttle,
            user: None,
        }
    }

    /// Creates two connected in-memory streams without a network session.
    /// Each direction buffers up to `buffer` bytes (at least one) before
    /// writes wait for the other end to read.
    pub fn pair(buffer: usize) -> (Self, Self) {
        let (left, right) = tokio::io::duplex(buffer.max(1));
        (Self::from_duplex(left), Self::from_duplex(right))
    }

    pub(crate) fn from_duplex(stream: tokio::io::DuplexStream) -> Self {
        Self {
            inner: Inner::Duplex(stream),
            read_throttle: None,
            write_throttle: None,
            user: None,
        }
    }

    /// Ties `user` to the life of this stream: it is dropped with the handle, or, for a QUIC
    /// stream that was finished, once the peer has all of it.
    pub(crate) fn tie(&mut self, user: watch::Receiver<()>) {
        self.user = Some(user);
    }
}

impl Drop for ServiceStream {
    fn drop(&mut self) {
        let Some(user) = self.user.take() else {
            return;
        };
        let Inner::Quic(stream) = std::mem::replace(&mut self.inner, Inner::Gone) else {
            return;
        };
        // An unfinished stream is reset as it drops: nothing of it is left to deliver.
        if stream.finished
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            runtime.spawn(delivered(stream, user));
        }
    }
}

/// Holds `user` until the peer has acknowledged all of the finished `stream` or has stopped
/// it, the session has ended, or [`DELIVERY_BOUND`] has passed.
async fn delivered(mut stream: Stream, user: watch::Receiver<()>) {
    // As the dropped handle would have done for its receive half.
    let _ = stream.recv.stop(VarInt::from_u32(0));
    let _ = tokio::time::timeout(DELIVERY_BOUND, stream.send.stopped()).await;
    drop(user);
}

impl std::fmt::Debug for ServiceStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServiceStream").finish_non_exhaustive()
    }
}

impl AsyncRead for ServiceStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let Self {
            inner,
            read_throttle,
            ..
        } = &mut *self;
        match inner {
            Inner::Quic(stream) => match read_throttle {
                Some(throttle) => throttle.poll_read(&mut stream.recv, cx, buf),
                None => AsyncRead::poll_read(Pin::new(&mut stream.recv), cx, buf),
            },
            Inner::Duplex(stream) => AsyncRead::poll_read(Pin::new(stream), cx, buf),
            Inner::Gone => Poll::Ready(Err(io::ErrorKind::NotConnected.into())),
        }
    }
}

impl AsyncWrite for ServiceStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let Self {
            inner,
            write_throttle,
            ..
        } = &mut *self;
        match inner {
            Inner::Quic(stream) => match write_throttle {
                Some(throttle) => throttle.poll_write(&mut stream.send, cx, buf),
                None => AsyncWrite::poll_write(Pin::new(&mut stream.send), cx, buf),
            },
            Inner::Duplex(stream) => AsyncWrite::poll_write(Pin::new(stream), cx, buf),
            Inner::Gone => Poll::Ready(Err(io::ErrorKind::NotConnected.into())),
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match &mut self.inner {
            Inner::Quic(stream) => AsyncWrite::poll_flush(Pin::new(&mut stream.send), cx),
            Inner::Duplex(stream) => AsyncWrite::poll_flush(Pin::new(stream), cx),
            Inner::Gone => Poll::Ready(Err(io::ErrorKind::NotConnected.into())),
        }
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match &mut self.inner {
            Inner::Quic(stream) => {
                let result = AsyncWrite::poll_shutdown(Pin::new(&mut stream.send), cx);
                // A finished send side must not be reset when the handle is dropped.
                if matches!(result, Poll::Ready(Ok(()))) {
                    stream.finished = true;
                }
                result
            }
            Inner::Duplex(stream) => AsyncWrite::poll_shutdown(Pin::new(stream), cx),
            Inner::Gone => Poll::Ready(Err(io::ErrorKind::NotConnected.into())),
        }
    }
}

impl Session {
    /// Opens one service stream after the request/status exchange; the Server
    /// must serve this session with [`Session::serve_streams`] or `serve`.
    /// At most 16 streams may be in setup at once (`ForwardError::Capacity`
    /// otherwise, no queue); the transport caps open streams at 16 as well.
    /// A peer stream budget that refuses a valid OPEN is the typed
    /// `ForwardError::LimitReached` (wire status 3), never a path failure.
    /// cancel-safe: NO — cancellation resets the QUIC stream being set up.
    pub async fn open_stream(&self) -> Result<ServiceStream, ForwardError> {
        let permit = self
            .streams
            .try_acquire()
            .map_err(|_| ForwardError::Capacity)?;
        // The permit bounds concurrent streams; a returned stream outlives
        // this call, so the bound covers the setup only, like `forward`.
        let result = protocol::open(&self.connection).await;
        drop(permit);
        match result {
            Ok(stream) => Ok(ServiceStream::from_quic(stream)),
            Err(error) => Err(ForwardError::classify_open_error(error, || {
                let reason = self.connection.close_reason();
                // Probe: the close code or the redacted kind only; never the reason string.
                #[cfg(feature = "peer-probe")]
                if let Some(origin) = self.origin {
                    match reason.as_ref() {
                        Some(reason) => crate::network::session::record_close(
                            origin.local,
                            self.peer_id(),
                            "open",
                            reason,
                        ),
                        None => crate::network::refusal_probe::record(
                            origin.local,
                            self.peer_id(),
                            format_args!("open no-close kind={error:?}"),
                        ),
                    }
                }
                reason
            })),
        }
    }

    /// Serves every admitted stream of this session to `handler`, with the
    /// authenticated peer key. At most 16 handlers run at once; a panicking
    /// handler is counted in `failed` and never ends the session. `stop`
    /// closes the QUIC session, aborts the running handlers and joins them.
    /// The report's byte counters stay zero: the handler owns the bytes.
    /// cancel-safe: NO — see [`Session::serve`].
    pub async fn serve_streams<H, F>(
        &mut self,
        handler: H,
        stop: impl Future<Output = ()>,
    ) -> Result<ServeReport, ForwardError>
    where
        H: Fn(PeerKey, ServiceStream) -> F + Send + Sync + 'static,
        F: Future<Output = ()> + Send + 'static,
    {
        self.serve_streams_with_gate(None, handler, stop).await
    }

    /// [`Session::serve_streams`] under a stream gate: the authenticated peer
    /// key is charged per admitted stream, and the charge lives as long as the
    /// handler's `ServiceStream` handle — including while it is held outside
    /// this callback or after its write half was shut down.
    pub(crate) async fn serve_streams_gated<H, F>(
        &mut self,
        gate: super::StreamGate,
        handler: H,
        stop: impl Future<Output = ()>,
    ) -> Result<ServeReport, ForwardError>
    where
        H: Fn(PeerKey, ServiceStream) -> F + Send + Sync + 'static,
        F: Future<Output = ()> + Send + 'static,
    {
        self.serve_streams_with_gate(Some(&gate), handler, stop)
            .await
    }

    /// Shared handler-serving body over the optional gate.
    async fn serve_streams_with_gate<H, F>(
        &mut self,
        gate: Option<&super::StreamGate>,
        handler: H,
        stop: impl Future<Output = ()>,
    ) -> Result<ServeReport, ForwardError>
    where
        H: Fn(PeerKey, ServiceStream) -> F + Send + Sync + 'static,
        F: Future<Output = ()> + Send + 'static,
    {
        let peer = self.peer_id();
        let handler = Arc::new(handler);
        self.serve_loop(
            stop,
            gate,
            // The OPEN read belongs to the worker; this half only acknowledges.
            Arc::new(|mut stream: Stream| {
                Box::pin(async move {
                    protocol::send_ready(&mut stream).await?;
                    Ok((stream, ()))
                })
            }),
            Arc::new(move |stream: Stream, (): ()| {
                let handler = Arc::clone(&handler);
                Box::pin(async move {
                    let service = ServiceStream::from_quic(stream);
                    AssertUnwindSafe(async move { handler(peer, service).await })
                        .catch_unwind()
                        .await
                        .map_err(|_| ForwardError::TaskFailure)?;
                    Ok(ForwardStats {
                        to_peer: 0,
                        from_peer: 0,
                    })
                })
            }),
        )
        .await
    }
}

impl Session {
    /// Shared worker body for both forwarding inputs. The stream permit is
    /// taken here; setup, reply and pumping keep it, the worker and the
    /// cloned link until copying ends. An open that was lost with the session
    /// gives the input back unanswered and unread.
    /// cancel-safe: NO — like `forward`.
    pub(crate) async fn forward_input(
        &self,
        input: LocalForward,
    ) -> Result<ForwardStats, Unforwarded> {
        match input {
            LocalForward::Tcp(tcp) => {
                let _permit = self
                    .streams
                    .try_acquire()
                    .map_err(|_| ForwardError::Capacity)?;
                let stream = match protocol::open(&self.connection).await {
                    Ok(stream) => stream,
                    Err(error) => {
                        let error = Self::failure(error, || self.connection.close_reason());
                        // Only a lost session: an answer of the peer ends the input.
                        let lost = matches!(error, ForwardError::PathUnavailable);
                        let input = lost.then_some(LocalForward::Tcp(tcp));
                        return Err(Unforwarded { error, input });
                    }
                };
                let result = pump::pump(stream, tcp).await;
                Ok(Self::classified(result, || self.connection.close_reason())?)
            }
            LocalForward::Tracked { kind, mut reply } => {
                let _permit = match self.streams.try_acquire() {
                    Ok(permit) => permit,
                    Err(_) => {
                        // A failed permit is classified for the caller, never `Closed`.
                        let failed = Self::failed_tracked(reply, ForwardError::Capacity, || None);
                        return Ok(failed?);
                    }
                };
                // Caller disappearance during setup is selected against
                // `open`; the vanished caller's guarded stream is dropped.
                let opened = tokio::select! {
                    biased;
                    opened = protocol::open(&self.connection) => opened,
                    () = std::future::poll_fn(|cx| reply.poll_closed(cx)) => {
                        // An abandoned request is not a path failure.
                        return Ok(ForwardStats { to_peer: 0, from_peer: 0 });
                    }
                };
                let stream = match opened {
                    Ok(stream) => stream,
                    Err(error) => {
                        let error = Self::failure(error, || self.connection.close_reason());
                        if matches!(error, ForwardError::PathUnavailable) {
                            // The caller is not answered yet: the open may still be made.
                            let input = Some(LocalForward::Tracked { kind, reply });
                            return Err(Unforwarded { error, input });
                        }
                        // Every other classified setup failure reaches the
                        // caller unchanged.
                        let _ = reply.send(Err(error));
                        return Err(error.into());
                    }
                };
                let (app, worker_half) = tokio::io::duplex(8192);
                if reply
                    .send(Ok((ServiceStream::from_duplex(app), kind)))
                    .is_err()
                {
                    return Ok(ForwardStats {
                        to_peer: 0,
                        from_peer: 0,
                    });
                }
                let (read, write) = tokio::io::split(worker_half);
                let copied = pump::copy_halves(stream, read, write).await;
                Ok(Self::classified(copied, || self.connection.close_reason())?)
            }
        }
    }

    /// The single close-reason classification of one worker result.
    fn classified(
        result: Result<ForwardStats, ForwardError>,
        close_reason: impl FnOnce() -> Option<iroh::endpoint::ConnectionError>,
    ) -> Result<ForwardStats, ForwardError> {
        result.map_err(|error| Self::failure(error, close_reason))
    }

    /// What one failure means, given why the session closed, if it did.
    fn failure(
        error: ForwardError,
        close_reason: impl FnOnce() -> Option<iroh::endpoint::ConnectionError>,
    ) -> ForwardError {
        if matches!(error, ForwardError::LimitReached) {
            return error;
        }
        match close_reason() {
            Some(reason) => {
                observe::emit(observe::forward_lost_line(observe::close_cause(&reason)));
                if matches!(error, ForwardError::TargetUnavailable) {
                    error
                } else {
                    ForwardError::from_connection_error(reason)
                }
            }
            None => {
                if matches!(error, ForwardError::PathUnavailable) {
                    observe::emit(observe::forward_lost_line("open-failed"));
                }
                error
            }
        }
    }

    /// Delivers one classified failure to the tracked caller via the oneshot.
    pub(super) fn failed_tracked(
        reply: oneshot::Sender<Result<(ServiceStream, PathKind), ForwardError>>,
        error: ForwardError,
        close_reason: impl FnOnce() -> Option<iroh::endpoint::ConnectionError>,
    ) -> Result<ForwardStats, ForwardError> {
        let error = Self::failure(error, close_reason);
        let _ = reply.send(Err(error));
        Err(error)
    }
}

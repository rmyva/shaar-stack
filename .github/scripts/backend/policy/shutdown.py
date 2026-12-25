"""Joined actor shutdown, bounded protocol close and native socket close."""
from pathlib import Path

from .common import replace

NATIVE_SOCKET_HANDLE = """    pub(super) fn native_socket_handle(&self) -> Arc<UdpSocket> {
        self.socket.clone()
    }

"""
NATIVE_SOCKET_HANDLES = """    #[cfg(not(wasm_browser))]
    pub(crate) fn native_socket_handles(&self) -> Vec<Arc<netwatch::UdpSocket>> {
        self.ip.iter().map(|transport| transport.native_socket_handle()).collect()
    }

"""


PROTOCOL_CLOSE_OLD = '''        trace!("wait_all_draining start");
        self.noq_endpoint().wait_all_draining().await;
        trace!("wait_all_draining done");'''
PROTOCOL_CLOSE_NEW = '''        trace!(shutdown_barrier = "wait_all_draining start", "wait_all_draining start");
        // Peer-controlled PTO must not postpone joined local shutdown indefinitely.
        let protocol_draining = crate::actor_shutdown::wait_for_protocol_close(
            self.noq_endpoint().wait_all_draining(),
        ).await;
        trace!(protocol_draining, shutdown_barrier = "wait_all_draining done", "wait_all_draining done");'''


PROTOCOL_CLOSE_DOC_OLD = """    /// It will then make a best effort to wait for all close notifications to be
    /// acknowledged by the peers, re-transmitting them if needed. This ensures the
    /// peers are aware of the closed connections instead of having to wait for a timeout
    /// on the connection. Once all connections are closed or timed out, the future
    /// finishes.
    ///
    /// The maximum time-out that this future will wait for depends on QUIC transport
    /// configurations of non-drained connections at the time of calling, and their current
    /// estimates of round trip time. With default parameters and a conservative estimate
    /// of round trip time, this call's future should take 3 seconds to resolve in cases of
    /// bad connectivity or failed connections. In the usual case, this call's future should
    /// return much more quickly.
"""
PROTOCOL_CLOSE_DOC_NEW = """    /// Gives peers up to three seconds to respond to close notifications before
    /// canceling and joining local drivers and explicitly closing native sockets.
    /// Peer notification is best-effort, not a remote-delivery or full-drain guarantee.
    /// A peer that misses the close still has its own protocol timeout.
    ///
    /// The grace period is independent of connection RTT and PTO estimates. Local
    /// task destruction and native socket close are always awaited afterward;
    /// three seconds is not a bound on executor or kernel cleanup latency.
"""


def joined_actor_shutdown(root: Path):
    library_path = root / "src/lib.rs"
    socket_path = root / "src/socket.rs"
    endpoint_path = root / "src/endpoint.rs"
    module = root / "src/actor_shutdown.rs"
    if module.exists():
        raise ValueError("actor shutdown module already exists")
    library = replace(library_path.read_text(encoding="utf-8"), "pub(crate) mod runtime;", "mod actor_shutdown;\npub(crate) mod runtime;")
    socket = replace(socket_path.read_text(encoding="utf-8"), """        if let Some(task) = task {
            // give the tasks a moment to shutdown cleanly
            let shutdown_done = time::timeout(Duration::from_millis(100), async move {
                if let Err(err) = task.await {
                    warn!("unexpected error in task shutdown: {:?}", err);
                }
            })
            .await;
            match shutdown_done {
                Ok(_) => trace!("tasks finished in time, shutdown complete"),
                Err(time::Elapsed { .. }) => {
                    // Dropping the task will abort it
                    warn!("tasks didn't finish in time, aborting");
                }
            }
        }""", """        if let Some(task) = task {
            if let Err(err) = crate::actor_shutdown::finish_actor(task).await {
                warn!("actor joined after shutdown: {:?}", err);
            }
        }""")
    socket = replace(socket, PROTOCOL_CLOSE_OLD, PROTOCOL_CLOSE_NEW)
    endpoint = replace(endpoint_path.read_text(encoding="utf-8"), PROTOCOL_CLOSE_DOC_OLD, PROTOCOL_CLOSE_DOC_NEW)
    endpoint = replace(endpoint, """    /// Be aware however that the underlying UDP sockets are only closed once all clones of
    /// the respective [`Endpoint`] are dropped.""", """    /// Native UDP sockets are explicitly closed even if endpoint or connection handles remain.
    /// cancel-safe: NO — cancellation does not finish the remaining local joins or socket closes.""")
    runtime_path = root / "src/runtime.rs"
    remote_path = root / "src/socket/remote_map.rs"
    child_path = root / "src/socket/remote_map/remote_state.rs"
    runtime = replace(runtime_path.read_text(encoding="utf-8"), "impl Runtime {", """impl Runtime {
    /// Tracks child destruction even when its parent JoinSet is aborted.
    pub(crate) fn track_child<F: Future>(
        &self,
        future: F,
    ) -> impl Future<Output = F::Output> + use<F> {
        #[cfg(not(wasm_browser))]
        { crate::actor_shutdown::track_child(&self.tasks, future) }
        #[cfg(wasm_browser)]
        { future }
    }
""")
    # Construct the runtime before RemoteMap, whose child leases share its tracker.
    socket = replace(socket, "        let remote_map = {", "        let runtime = Arc::new(Runtime::new(secret_key.public()));\n\n        let remote_map = {")
    socket = replace(socket, "                path_selector,\n                span.clone(),", "                path_selector,\n                runtime.clone(),\n                span.clone(),")
    socket = replace(socket, "        let runtime = Arc::new(Runtime::new(secret_key.public()));\n\n        let endpoint =", "        let endpoint =")
    remote = replace(remote_path.read_text(encoding="utf-8"), "    tasks: JoinSet<(EndpointId, Vec<RemoteStateMessage>)>,", "    tasks: JoinSet<(EndpointId, Vec<RemoteStateMessage>)>,\n    runtime: Arc<crate::runtime::Runtime>,")
    remote = replace(remote, "        path_selector: Arc<dyn PathSelector>,\n        span: Span,", "        path_selector: Arc<dyn PathSelector>,\n        runtime: Arc<crate::runtime::Runtime>,\n        span: Span,")
    remote = replace(remote, "                tasks: Default::default(),", "                tasks: Default::default(),\n                runtime,")
    remote = replace(remote, "            &mut self.tasks,\n            self.shutdown_token.clone(),", "            &mut self.tasks,\n            &self.runtime,\n            self.shutdown_token.clone(),")
    remote = replace(remote, "            Arc::new(BiasedRttPathSelector::default()),\n            Span::none(),", "            Arc::new(BiasedRttPathSelector::default()),\n            Arc::new(crate::runtime::Runtime::new(crate::SecretKey::from_bytes(&[0; 32]).public())),\n            Span::none(),")
    child = replace(child_path.read_text(encoding="utf-8"), "        tasks: &mut JoinSet<(EndpointId, Vec<RemoteStateMessage>)>,", "        tasks: &mut JoinSet<(EndpointId, Vec<RemoteStateMessage>)>,\n        runtime: &crate::runtime::Runtime,")
    child = replace(child, "        tasks.spawn(\n            self.run(initial_msgs, rx, shutdown_token)", "        tasks.spawn(runtime.track_child(\n            self.run(initial_msgs, rx, shutdown_token)")
    child = replace(child, "                    remote = %endpoint_id.fmt_short(),\n                )),\n        );", "                    remote = %endpoint_id.fmt_short(),\n                )),\n        ));")
    transports_path = root / "src/socket/transports.rs"
    ip_path = root / "src/socket/transports/ip.rs"
    transports = replace(transports_path.read_text(encoding="utf-8"),
                         "    pub(crate) fn create_sender(&self) -> TransportsSender {",
                         NATIVE_SOCKET_HANDLES + "    pub(crate) fn create_sender(&self) -> TransportsSender {")
    ip = replace(ip_path.read_text(encoding="utf-8"), "impl IpTransport {\n", "impl IpTransport {\n" + NATIVE_SOCKET_HANDLE)
    socket = replace(socket, "    // Runtime used by noq\n    runtime: Arc<Runtime>,",
                     "    // Runtime used by noq\n    runtime: Arc<Runtime>,\n    #[cfg(not(wasm_browser))]\n    native_sockets: Vec<Arc<netwatch::UdpSocket>>,")
    socket = replace(socket, "        let local_addrs_watch = transports.local_addrs_watch();",
                     "        #[cfg(not(wasm_browser))]\n        let native_sockets = transports.native_socket_handles();\n\n        let local_addrs_watch = transports.local_addrs_watch();")
    socket = replace(socket, "            runtime,\n            static_config,",
                     "            runtime,\n            #[cfg(not(wasm_browser))]\n            native_sockets,\n            static_config,")
    socket = replace(socket, "        self.runtime.shutdown().await;", """        trace!("endpoint actor joined");
        self.runtime.shutdown().await;
        trace!("endpoint runtime joined");
        #[cfg(not(wasm_browser))]
        crate::actor_shutdown::close_native_sockets(&self.native_sockets).await;
        trace!("endpoint native sockets closed");""")
    for barrier in ("endpoint actor joined", "endpoint runtime joined", "endpoint native sockets closed"):
        socket = replace(socket, f'trace!("{barrier}");',
                         f'trace!(shutdown_barrier = "{barrier}", "{barrier}");')
    owned = Path(__file__).parent.with_name("actor_shutdown.rs").read_bytes()
    for path, text in ((runtime_path, runtime), (remote_path, remote), (child_path, child),
                       (transports_path, transports), (ip_path, ip)):
        path.write_text(text, encoding="utf-8", newline="\n")
    library_path.write_text(library, encoding="utf-8", newline="\n")
    socket_path.write_text(socket, encoding="utf-8", newline="\n")
    endpoint_path.write_text(endpoint, encoding="utf-8", newline="\n")
    module.write_bytes(owned)

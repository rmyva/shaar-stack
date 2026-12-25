"""Payload scheduling: application-data eligibility and its iroh forwarder."""
from .common import replace


def transport(text):
    text = replace(text, "    pub(crate) send_fairness: bool,", """    pub(crate) send_fairness: bool,
    pub(crate) application_data_filter: Option<fn(crate::FourTuple) -> bool>,""")
    text = replace(text, "impl TransportConfig {", """impl TransportConfig {
    /// Immutable payload eligibility, independent of QUIC control traffic.
    /// The trusted callback must be pure, deterministic and nonblocking.
    pub fn application_data_filter(&mut self, filter: fn(crate::FourTuple) -> bool) -> &mut Self {
        self.application_data_filter = Some(filter);
        self
    }
""")
    text = replace(text, "            send_fairness: true,", """            send_fairness: true,
            application_data_filter: None,""")
    text = replace(text, "            send_fairness,", """            send_fairness,
            application_data_filter: _,""")
    return text


def connection(text):
    """STREAM and DATAGRAM leave only on allowed paths; control frames use every path."""
    text = replace(text, "        // CONNECTION_CLOSE is allowed", """        // Payload prefers allowed paths; a refused Available path must not shadow a Backup.
        let filter = self.config.application_data_filter;
        let application_path = filter.is_none_or(|filter| filter(path_data.network_path));
        let may_send_application_data = can_send_data
            && application_path
            && (is_handshaking
                || status == PathStatus::Available
                || !self.paths.iter().any(|(id, other)| {
                    self.remote_cids.contains_key(id)
                        && !self.abandoned_paths.contains(id)
                        && other.data.validated
                        && other.data.local_status() == PathStatus::Available
                        && filter.is_none_or(|filter| filter(other.data.network_path))
                }));

        // CONNECTION_CLOSE is allowed""")
    text = replace(text, """            status_allows_data,
            may_send_close,""", """            status_allows_data,
            application_path,
            may_send_application_data,
            may_send_close,""")
    text = replace(text, "    status_allows_data: bool,", """    status_allows_data: bool,
    /// Whether the application filter allows payload on this network path.
    application_path: bool,
    /// Whether unpinned STREAM and DATAGRAM data may use this path.
    may_send_application_data: bool,""")
    text = replace(text, """                    !can_send.is_empty()
                        && scheduling_info.can_send_data
                        && scheduling_info.status_allows_data
""", """                    (!can_send.is_empty()
                        && scheduling_info.can_send_data
                        && scheduling_info.status_allows_data)
                        // `other` also means control frames: ask for payload itself.
                        || (space_id == SpaceId::Data
                            && can_send.other
                            && scheduling_info.may_send_application_data
                            && self.has_unpinned_payload(path_id, max_packet_size))
""")
    text = replace(text, "    /// Computes the packet scheduling information for this path.\n", """    /// Whether unpinned STREAM data or a DATAGRAM that fits the packet is waiting.
    fn has_unpinned_payload(&mut self, path_id: PathId, packet_size: usize) -> bool {
        let pn = self.spaces[SpaceId::Data].for_path(path_id).peek_tx_number();
        let max_size = packet_size.saturating_sub(self.predict_1rtt_overhead(pn, path_id));
        self.streams.can_send_any_stream_data() || self.datagrams.outgoing.can_send_1rtt(max_size)
    }

    /// Computes the packet scheduling information for this path.
""")
    text = replace(text, """        let space_specific = self.streams.can_send_sticky_stream_data(path_id);
""", """        let allowed = self
            .config
            .application_data_filter
            .is_none_or(|filter| filter(network_path));
        let space_specific = allowed && self.streams.can_send_sticky_stream_data(path_id);
""")
    text = replace(text, """        let other = self.streams.can_send_any_stream_data()
            || self.datagrams.outgoing.can_send_1rtt(max_size);""", """        let other = allowed
            && (self.streams.can_send_any_stream_data()
                || self.datagrams.outgoing.can_send_1rtt(max_size));""")
    text = replace(text, """        // DATAGRAM
        let mut sent_datagrams = false;
        while !scheduling_info.is_abandoned
            && scheduling_info.can_send_data
            && scheduling_info.status_allows_data""", """        // DATAGRAM
        let mut sent_datagrams = false;
        while !scheduling_info.is_abandoned
            && scheduling_info.may_send_application_data""")
    # A pinned stream stays queued on a refused path; unpinned data follows the preference.
    text = replace(text, """        if scheduling_info.can_send_data && space_id == SpaceId::Data {
            self.streams.write_stream_frames(
                builder,
                stats,
                path_id,
                scheduling_info.status_allows_data,
            );""", """        if scheduling_info.can_send_data
            && scheduling_info.application_path
            && space_id == SpaceId::Data
        {
            self.streams.write_stream_frames(
                builder,
                stats,
                path_id,
                scheduling_info.may_send_application_data,
            );""")
    text = replace(text, "        let pto_max = self.max_pto_for_space(self.highest_space);", """        let pto_max = self.max_pto_for_space(self.highest_space);
        trace!(?now, ?pto_max, close_deadline = ?(now + 3 * pto_max), "connection close timer");""")
    text = replace(text, "                    ConnTimer::Close => {", """                    ConnTimer::Close => {
                        trace!(?now, close_timer_expired = true, "connection close timer expired");""")
    return text


def forwarder(text):
    method = """    pub fn send_fairness(mut self, value: bool) -> Self {
        #[allow(deprecated)]
        self.0.send_fairness(value);
        self
    }"""
    return replace(text, method, method + """

    /// Immutable application-payload policy; control remains enabled.
    pub fn application_data_filter(mut self, filter: fn(noq_proto::FourTuple) -> bool) -> Self {
        self.0.application_data_filter(filter);
        self
    }""")

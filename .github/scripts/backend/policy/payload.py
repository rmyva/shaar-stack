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
    for direction in ("send", "receive"):
        method = f"    pub fn datagram_{direction}_buffer_size"
        text = replace(text, method, "    /// Empty datagrams consume one budget unit; zero budgets admit none.\n" + method)
    return text


def spaces(text):
    text = replace(text, "    pub(super) other: bool,", """    pub(super) other: bool,
    /// Application STREAM/DATAGRAM readiness, separate from control frames.
    pub(super) application_data: bool,""")
    text = replace(text, "            space_specific,\n            other,", """            space_specific,
            other,
            application_data: false,""", count=1 + 3)
    # Three destructures bind the field; only the PacketSpace constructor is false.
    text = replace(text, "            application_data: false,\n        } =", """            application_data,
        } =""", count=3)
    text = replace(text, "            other: false,", """            other: false,
            application_data: false,""")
    text = replace(text, "        space_specific || other", "        space_specific || other || application_data")
    text = replace(text, "        !acks && !close && !space_specific && !other", "        !acks && !close && !space_specific && !other && !application_data")
    text = replace(text, "        self.other |= other;", """        self.other |= other;
        self.application_data |= application_data;""")
    return text


def connection(text):
    # A two-datagram ClientHello can fail before its path is validated; tell the peer at once.
    # The anti-amplification limit of the send path still applies.
    text = replace(text, "                .map(|p| p.data.validated && p.data.network_path == network_path)", """                .map(|p| {
                    (p.data.validated || self.highest_space == SpaceKind::Initial)
                        && p.data.network_path == network_path
                })""")
    text = replace(text, "        // CONNECTION_CLOSE is allowed", """        // Prefer application-eligible paths without changing control preference.
        let may_send_application_data = match self.config.application_data_filter {
            None => may_send_data,
            Some(filter) => {
                has_cids
                    && !is_abandoned
                    && filter(path_data.network_path)
                    && (is_handshaking
                        || (validated
                            && (status == PathStatus::Available
                                || !self.paths.iter().any(|(id, candidate)| {
                                    self.remote_cids.contains_key(id)
                                        && !self.abandoned_paths.contains(id)
                                        && candidate.data.validated
                                        && candidate.data.local_status() == PathStatus::Available
                                        && filter(candidate.data.network_path)
                                }))))
            }
        };

        // CONNECTION_CLOSE is allowed""")
    text = replace(text, "            may_send_data,\n            may_send_close,", """            may_send_data,
            may_send_application_data,
            may_send_close,""")
    text = replace(text, "    may_send_data: bool,", """    may_send_data: bool,
    /// Payload permission never disables handshake, ACK or path-control frames.
    may_send_application_data: bool,""")
    text = replace(text, "                    !can_send.is_empty() && scheduling_info.may_send_data", """                    ((can_send.acks || can_send.other) && scheduling_info.may_send_data)
                        || (can_send.application_data && scheduling_info.may_send_application_data)""")
    text = replace(text, "&& (can_send.other || can_send.space_specific)", "&& (can_send.other || can_send.application_data || can_send.space_specific)")
    text = replace(text, "if can_send.other && !need_loss_probe && !can_send.close {", "if (can_send.other || can_send.application_data) && !need_loss_probe && !can_send.close {")
    text = replace(text, """        // DATAGRAM
        let mut sent_datagrams = false;
        while !scheduling_info.is_abandoned
            && scheduling_info.may_send_data""", """        // DATAGRAM
        let mut sent_datagrams = false;
        while !scheduling_info.is_abandoned
            && scheduling_info.may_send_application_data""")
    text = replace(text, """        // STREAM
        if !scheduling_info.is_abandoned
            && scheduling_info.may_send_data""", """        // STREAM
        if !scheduling_info.is_abandoned
            && scheduling_info.may_send_application_data""")
    text = replace(text, """        let other = self.streams.can_send_stream_data()
            || self
                .datagrams
                .outgoing
                .front()
                .is_some_and(|x| x.size(true) <= max_size);""", """        let payload_allowed = self.config.application_data_filter
            .is_none_or(|filter| filter(network_path));
        let application_data = payload_allowed
            && (self.streams.can_send_stream_data()
                || self.datagrams.outgoing.front().is_some_and(|x| x.size(true) <= max_size));""")
    text = replace(text, """            space_specific,
            other,
        }""", """            space_specific,
            other: false,
            application_data,
        }""")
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

# QUIC 1.7: how the patches of iroh and noq move from 1.3.0 to 1.7.0

Design of 2026-12-25 from a reading of both source trees; nothing here was compiled when it was
written. Functions are named, not lines: the lines move with every patch. The recipes live in
`.github/scripts/backend` (`policy/`, `runtime.py`, `limits/`) and `.github/probes/iroh-paths/gate`.

## 1. Payload scheduling (`policy/payload.py`, noq-proto)

**Rule that must hold:** application payload (STREAM, DATAGRAM) leaves only on a path that the
application filter allows. Control frames, acknowledgements and probes keep using every path.

**What changed upstream.** `scheduling_info` now has `can_send_data` (connection IDs, not abandoned,
handshaking or validated) and `status_allows_data` (handshaking, Available, or Backup without a
validated Available path). `space_will_send` sends `space_specific` data whatever the status is, and
that now includes a stream pinned to a path (`set_affinity`; iroh does not call it). `can_send_1rtt`
splits pinned data from the rest. The DATAGRAM writer needs both flags, the STREAM writer only
`can_send_data` and passes `status_allows_data` on as `include_affinity_any`.

**Ways out for payload:** a stream of any affinity, a pinned stream, a DATAGRAM, a retransmission (it
keeps its affinity and uses the same writer), 0-RTT, 0.5-RTT and the resend after a refused 0-RTT (the
handshake must not bypass the filter). Loss probes, MTU probes, path challenges and
CONNECTION_CLOSE carry no stream payload and stay unfiltered, as on 1.3.

**Design,** with no change of `spaces.rs`; without a filter it is exactly the upstream behavior:

1. `PathSchedulingInfo` gets `application_path` (the filter allows the network path) and
   `may_send_application_data`: `can_send_data`, `application_path`, and (handshaking, or Available, or
   no other path that is validated, Available, has connection IDs, is not abandoned and is allowed).
2. `can_send_1rtt`: both results are false on a path that the filter refuses.
3. The last branch of `space_will_send` keeps the upstream expression and adds: space Data,
   `may_send_application_data`, and payload that is not pinned is waiting. Do not use
   `can_send.other` for that: it also means control frames, and the loop would build empty packets.
4. The DATAGRAM writer needs `may_send_application_data`. The STREAM writer needs `can_send_data` and
   `application_path`, with `include_affinity_any = may_send_application_data`.
5. A stream pinned to a refused or dead path stays queued; it never spills to another path.

**Tests.** The eight cases of `payload_policy.rs` and two of `payload_policy_resources.rs` carry over.
`payload_policy_bounds.rs` and the three datagram budget cases of the resources file assert our old
units and go: 1.7 charges `memory_used` itself. Missing: a pinned stream on a refused Available path
(no STREAM, also after a loss, and a PING still flows); a pinned stream on an allowed Backup beside an
allowed Available; two allowed paths (other data avoids the Backup); a refused Available beside an
allowed Backup with STREAM only and with DATAGRAM only, without a busy loop; a refusal with MTU
discovery on; a path that migrates to a refused address; a filter that changes on a refused path.

## 2. Ingress budget (`runtime.py`, `limits/ingress_budget.rs`, noq)

**Still needed in full.** The channels between the endpoint and the connection drivers are unbounded in
1.7. The patch bounds them to 256 datagrams per connection and 8 MiB per endpoint; a lease lives
until the driver has processed the event. No limit of the SDK covers that queue.

**New problem.** 1.7 copies a whole received batch into one `BytesMut` and splits it. A slice reports
its own length as capacity but keeps the whole block alive, so one small packet could pin tens of KiB.

**Design:** one exact allocation for each received datagram group, as on 1.3: drop the batch buffer and
its copy, walk the metadata together with the receive buffers, copy `buf[..meta.len]`, reserve its
capacity or skip it. The module of the budget does not change. Trap: never skip a refused group while
a shared buffer is still being split, or the next groups are read at wrong offsets.

**Tests missing today as well:** a stalled driver under a flood stays inside both bounds and recovers; a
refused group in the middle does not damage the next one; a group of coalesced packets is charged
once; a queued slice is backed by its own allocation only.

## 3. What else changes

1. Goes, because upstream has it: the memory limits of `limits/proto_memory.py`, `datagrams()`,
   `spaces()` and the hunk about a CONNECTION_CLOSE before validation. Stays: `endpoint_capacity`, the
   CID event, path retention, the native path bridge, listener limits, the connection limit, the joined
   shutdown, local abort, the packet gate.
2. Known broken anchor: `forwarder()` in iroh; `send_fairness` is deprecated and has a new body.
3. Helps: idle and close timers are extended by at most 60 s; the end of a key update is tracked per path;
   direct addresses are refreshed at once after a network change when there is no relay.
4. To watch: pacing before the first round-trip sample may burst up to the congestion window (time to
   first byte and loss on the phone); the clock of iroh follows the clock of tokio, so tests with paused
   time and real endpoints can see idle timers expire at once; the UDP socket code changed on Windows
   and Android and was not compared.

## 4. Order

The recipes and their tests (four lanes: payload, runtime, iroh, DNS), then one commit that moves the
manifests, the lock, the digests, the notices and the guards, then full CI, the backend gate, the
controlled network and a series on the phone with both ends on 1.7.

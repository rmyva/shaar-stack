# Copyright 2026 PHPCraftdream
# SPDX-License-Identifier: MIT OR Apache-2.0
"""Exact hunks for crates/ironwood/src/pathfinder.rs: a path learned from a packet header is
provisional until a signed answer replaces it.
"""

ORIGINAL_SHA256 = "4ed22224794d653ad682469975265bd5831700caa7eb19bea22703830cde5664"
PATCHED_SHA256 = "49f37c7395584c14cc562c4afae94f9dfe5aad61ef17f6231b01d03269df89b8"

HUNKS = ()

# A learned path is provisional.
HUNKS += (
    (
        b'''            if !info.broken && info.path == notify_path {
''',
        b'''            // A path learned from a packet header (seq 0) takes the signed answer even with
            // the same coords, which ends the asking.
            if !info.broken && info.seq != 0 && info.path == notify_path {
''',
    ),
    (
        b'''            seq: 0,
            req_time: Instant::now(),
''',
        b'''            seq: 0,
            // In the past, so that the first packet sent along it asks for the signed path.
            req_time: Instant::now()
                .checked_sub(Duration::from_secs(60))
                .unwrap_or_else(Instant::now),
''',
    ),
    (
        b'''    /// Reset the timeout for a destination (called when we receive traffic from them).
''',
        b'''    /// Whether the path to `dest` was only learned from the unsigned header of a packet: it
    /// is used, and a signed answer is still asked for.
    pub fn is_provisional(&self, dest: &PublicKey) -> bool {
        self.paths.get(dest).is_some_and(|info| info.seq == 0)
    }

    /// Reset the timeout for a destination (called when we receive traffic from them).
''',
    ),
)

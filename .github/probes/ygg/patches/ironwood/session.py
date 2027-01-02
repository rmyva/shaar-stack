# Copyright 2026 PHPCraftdream
# SPDX-License-Identifier: MIT OR Apache-2.0
"""Exact hunks for crates/ironwood/src/encrypted/session.rs (OWN-LIMITS-4, STANDBY-FIRST).

A peer drops a session request that is not newer, in whole seconds, than the last
one it took from the same key. The core repeated an unanswered request unchanged,
so a device that came back within a second of its last handshake stayed unheard
for up to a minute. A repeated request now carries the time of the repeat.

A payload written before the session stood replaced the one before it and sent a
request of its own. The first flight of a QUIC handshake is two datagrams: the
first was lost, and two requests at once left the two ends with different key
counts, so every answer was dropped until a later second. The payloads now wait
in order, at most eight, and a request is repeated after 0.9 s at the earliest.
The messages on the wire are the same.
"""

ORIGINAL_SHA256 = "4c67ff61c8a45ac5a90b0d3a3d1015450caed0975aa11f5fa3dcb4f1cbb92aed"
PATCHED_SHA256 = "32610befc0173d351c8c5bc5142cd8623280972ceec64056b16c90e9f43782b0"

HUNKS = (
    (
        b"    pub data: Option<Vec<u8>>,\n"
        b"    pub init: SessionInit,\n",
        b"    /// The payloads written since the last request, oldest first.\n"
        b"    pub data: Vec<Vec<u8>>,\n"
        b"    /// When the last request was sent.\n"
        b"    pub sent: Option<Instant>,\n"
        b"    pub init: SessionInit,\n",
    ),
    (
        b"// SessionBuffer \xe2\x80\x94 queued outgoing data before session established\n"
        b"// ---------------------------------------------------------------------------\n"
        b"\n",
        b"// SessionBuffer \xe2\x80\x94 queued outgoing data before session established\n"
        b"// ---------------------------------------------------------------------------\n"
        b"\n"
        b"/// Most payloads that wait for a session.\n"
        b"const MAX_PENDING: usize = 8;\n"
        b"\n"
        b"/// The least time between two requests for one session. Two that both arrive shift the keys of\n"
        b"/// the peer twice and those of the sender once, and its answers are dropped until the next\n"
        b"/// whole second.\n"
        b"const INIT_REPEAT: Duration = Duration::from_millis(900);\n"
        b"\n",
    ),
    (
        b"                data: None,\n"
        b"                init: SessionInit::new(&current_pub, &next_pub, 0),\n",
        b"                data: Vec::new(),\n"
        b"                sent: None,\n"
        b"                init: SessionInit::new(&current_pub, &next_pub, 0),\n",
    ),
    (
        b"        buf.data = Some(msg.to_vec());\n",
        b"        if buf.sent.is_some_and(|sent| sent.elapsed() < INIT_REPEAT) {\n"
        b"            if buf.data.len() < MAX_PENDING {\n"
        b"                buf.data.push(msg.to_vec());\n"
        b"            }\n"
        b"            return actions;\n"
        b"        }\n"
        b"        buf.sent = Some(Instant::now());\n"
        b"        buf.data.clear();\n"
        b"        buf.data.push(msg.to_vec());\n"
        b"        // A repeat carries the time of the repeat, or a peer that knows a newer one drops it.\n"
        b"        buf.init = SessionInit::new(&buf.init.current, &buf.init.next, 0);\n",
    ),
    (
        b"    ) -> (Option<Vec<u8>>, SessionInfo) {\n",
        b"    ) -> (Vec<Vec<u8>>, SessionInfo) {\n",
    ),
    (
        b"            buf.data\n"
        b"        } else {\n"
        b"            None\n"
        b"        };\n",
        b"            buf.data\n"
        b"        } else {\n"
        b"            Vec::new()\n"
        b"        };\n",
    ),
    (
        b"                // Send buffered data if any\n"
        b"                if let Some(buf_data) = buffered_data {\n",
        b"                // Send buffered data if any\n"
        b"                for buf_data in buffered_data {\n",
    ),
    (
        b"                // Send buffered data\n"
        b"                if let Some(buf_data) = buffered_data {\n",
        b"                // Send buffered data\n"
        b"                for buf_data in buffered_data {\n",
    ),
)

# Sessions of keys this node has sent nothing to are bounded.
HUNKS += (
    (
        b'''    // Stats
    pub rx: u64,
    pub tx: u64,
}
''',
        b'''    // Stats
    pub rx: u64,
    pub tx: u64,

    /// Whether this node has sent the key something: such a session never makes room for a
    /// newer one.
    pub ours: bool,
}
''',
    ),
    (
        b'''            rx: 0,
            tx: 0,
        }
    }

    /// Recompute all shared secrets''',
        b'''            rx: 0,
            tx: 0,
            ours: false,
        }
    }

    /// Recompute all shared secrets''',
    ),
    (
        b'''/// Buffer for data waiting for a session to be established.
''',
        b'''/// Most sessions of keys this node has sent nothing to. A stranger's first message makes a
/// session, so the least recently used of these gives way to a newer one.
const MAX_UNASKED: usize = 256;

/// Makes room for `new` among the sessions of keys this node has sent nothing to.
fn make_room(map: &mut HashMap<PublicKey, Arc<std::sync::Mutex<SessionInfo>>>, new: &SessionInfo) {
    if new.ours {
        return;
    }
    let mut unasked = 0;
    let mut oldest: Option<(Instant, PublicKey)> = None;
    for (key, session) in map.iter() {
        let info = session.lock().unwrap();
        if info.ours {
            continue;
        }
        unasked += 1;
        if oldest.is_none_or(|(used, _)| info.last_activity < used) {
            oldest = Some((info.last_activity, *key));
        }
    }
    if let (true, Some((_, key))) = (unasked >= MAX_UNASKED, oldest) {
        map.remove(&key);
    }
}

/// Buffer for data waiting for a session to be established.
''',
    ),
    (
        b'''                let mut info = session_arc.lock().unwrap();
                match info.send_snapshot() {''',
        b'''                let mut info = session_arc.lock().unwrap();
                info.ours = true;
                match info.send_snapshot() {''',
    ),
    (
        b'''        let buffered_data = if let Some(buf) = buffers.remove(ed) {
''',
        b'''        let buffered_data = if let Some(buf) = buffers.remove(ed) {
            // A buffer is what this node wrote before the session stood.
            info.ours = true;
''',
    ),
    (
        b'''                let session_arc = Arc::new(std::sync::Mutex::new(info));
                map.insert(*from, session_arc);
                drop(map);
''',
        b'''                make_room(&mut map, &info);
                let session_arc = Arc::new(std::sync::Mutex::new(info));
                map.insert(*from, session_arc);
                drop(map);
''',
    ),
    (
        b'''                let session_arc = Arc::new(std::sync::Mutex::new(info));
                map.insert(*from, session_arc);
            }
        }
''',
        b'''                make_room(&mut map, &info);
                let session_arc = Arc::new(std::sync::Mutex::new(info));
                map.insert(*from, session_arc);
            }
        }
''',
    ),
)

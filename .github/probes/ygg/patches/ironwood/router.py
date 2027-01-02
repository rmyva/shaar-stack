# Copyright 2026 PHPCraftdream
# SPDX-License-Identifier: MIT OR Apache-2.0
"""Exact hunks for crates/ironwood/src/router.rs: traffic on a provisional path asks for the
signed one.
"""

ORIGINAL_SHA256 = "3ba303b0b4da2433377972635bd5c3a0d2f8a854a53deb1473dcfbd4df940f3c"
PATCHED_SHA256 = "f4e5972f8aa5345535d6d55811afe9740297e5043d3cc4db3ced36ec14499f92"

HUNKS = ()

# A provisional path asks for the signed one.
HUNKS += (
    (
        b'''                let cached = tr.clone();
                self.pathfinder.cache_traffic(&tr.dest, cached);
            }

            return self.route_traffic(tr);
''',
        b'''                let cached = tr.clone();
                self.pathfinder.cache_traffic(&tr.dest, cached);
            }

            // A path learned from a packet header is used, and the signed one is asked for.
            // (`do_send_lookup` keeps its own pace for each destination.)
            let mut actions = Vec::new();
            if self.pathfinder.is_provisional(&tr.dest) {
                actions = self.do_send_lookup(&tr.dest);
            }
            actions.extend(self.route_traffic(tr));
            return actions;
''',
    ),
)

//! The wait for the next renewal, with the sleep detection of a held UPnP mapping. It shares the
//! wall/monotonic rule of the record publisher.

use std::time::Duration;

use tokio::{
    sync::watch,
    time::{Instant, Interval, MissedTickBehavior, interval_at, sleep_until},
};

use super::super::MapError;
use super::State;
use super::report::publish_expiry;
use crate::native_discovery::runtime::clock::{Clock, ClockSample, woke};

/// How often the wall and monotonic clocks are compared while a UPnP mapping is held.
const WAKE_CHECK: Duration = Duration::from_secs(5);

/// The clock and cadence used to detect a sleep.
pub(in super::super) struct Wake {
    clock: Clock,
    every: Duration,
}

impl Wake {
    pub(super) fn system() -> Self {
        Self {
            clock: Clock::system(),
            every: WAKE_CHECK,
        }
    }

    #[cfg(test)]
    pub(in super::super) fn with_clock(clock: Clock, every: Duration) -> Self {
        Self { clock, every }
    }
}

/// A rolling baseline and ticker for the sleep check (one sample per tick).
pub(super) struct WakeCheck {
    clock: Clock,
    previous: Option<ClockSample>,
    tick: Interval,
}

impl WakeCheck {
    pub(super) fn new(wake: Wake) -> Self {
        let clock = wake.clock;
        let previous = clock.wake_sample();
        let mut tick = interval_at(Instant::now() + wake.every, wake.every);
        tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        Self {
            clock,
            previous,
            tick,
        }
    }

    /// Returns when the wall clock has gained far more than the monotonic clock since the
    /// previous sample: one detected sleep.
    /// cancel-safe: yes — a cancelled tick is taken by the next call.
    async fn slept(&mut self) {
        loop {
            self.tick.tick().await;
            if self
                .clock
                .wake_sample()
                .is_some_and(|sample| woke(&mut self.previous, sample))
            {
                return;
            }
        }
    }
}

/// Waits until `due`, leaving `Mapped` at the original grant's deadline even when that deadline
/// comes first. With `wake`, a detected sleep ends the wait at once.
pub(super) async fn wait_until_due(
    deadline: Option<Instant>,
    due: Instant,
    state: &watch::Sender<State>,
    pending: &mut bool,
    transient: Option<MapError>,
    wake: Option<&mut WakeCheck>,
) {
    let slept = async {
        match wake {
            Some(wake) => wake.slept().await,
            None => std::future::pending().await,
        }
    };
    let waited = async {
        if let Some(deadline) = deadline.filter(|deadline| *deadline <= due) {
            sleep_until(deadline).await;
            publish_expiry(pending, state, transient);
        }
        sleep_until(due).await;
    };
    tokio::select! {
        biased;
        () = slept => {}
        () = waited => {}
    }
}

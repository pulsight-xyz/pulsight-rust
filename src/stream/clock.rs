use std::sync::Mutex;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::time::Instant;

const CLOCK_SAMPLES: usize = 16;

/// The server's clock against this host's, measured from the stream's own pings: of the latest
/// samples on the current connection, the one with the shortest round trip.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ClockOffset {
    /// The server's clock minus this host's, in microseconds: add it to a local time to read that
    /// instant on the server's clock.
    pub offset_us: i64,
    /// Half the sample's round trip; the true offset lies within `offset_us ± uncertainty`.
    pub uncertainty: Duration,
    /// When the sample's pong arrived, on this host's clock.
    pub measured_at: SystemTime,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Stamp {
    pub(crate) wall_us: i64,
    pub(crate) wall: SystemTime,
    pub(crate) mono: Instant,
}

impl Stamp {
    pub(crate) fn now() -> Stamp {
        let wall = SystemTime::now();
        let wall_us = match wall.duration_since(UNIX_EPOCH) {
            Ok(since) => i64::try_from(since.as_micros()).unwrap_or(i64::MAX),
            Err(before) => -i64::try_from(before.duration().as_micros()).unwrap_or(i64::MAX),
        };
        Stamp {
            wall_us,
            wall,
            mono: Instant::now(),
        }
    }
}

pub(crate) fn offset_sample(t0: Stamp, recv_us: i64, send_us: i64) -> ClockOffset {
    let elapsed = Instant::now().saturating_duration_since(t0.mono);
    let elapsed_us = i128::try_from(elapsed.as_micros()).unwrap_or(i128::MAX);
    let (t0_us, recv_us, send_us) = (
        i128::from(t0.wall_us),
        i128::from(recv_us),
        i128::from(send_us),
    );
    let t3_us = t0_us + elapsed_us;
    let rtt_us = (elapsed_us - (send_us - recv_us)).max(0);
    let offset_us = ((recv_us - t0_us) + (send_us - t3_us)) / 2;
    ClockOffset {
        offset_us: i64::try_from(offset_us).unwrap_or(if offset_us < 0 {
            i64::MIN
        } else {
            i64::MAX
        }),
        uncertainty: Duration::from_micros(u64::try_from(rtt_us / 2).unwrap_or(u64::MAX)),
        measured_at: t0.wall + elapsed,
    }
}

#[derive(Debug, Default)]
pub(crate) struct ClockEstimator {
    samples: Vec<ClockOffset>,
}

impl ClockEstimator {
    pub(crate) fn add(&mut self, sample: ClockOffset) {
        self.samples.push(sample);
        if self.samples.len() > CLOCK_SAMPLES {
            let excess = self.samples.len() - CLOCK_SAMPLES;
            self.samples.drain(..excess);
        }
    }

    pub(crate) fn best(&self) -> Option<ClockOffset> {
        let mut best = *self.samples.first()?;
        for sample in &self.samples[1..] {
            if sample.uncertainty <= best.uncertainty {
                best = *sample;
            }
        }
        Some(best)
    }
}

#[derive(Debug)]
pub(crate) struct Limiter {
    rate: f64,
    state: Mutex<(f64, Option<Instant>)>,
}

struct Reservation<'a> {
    limiter: &'a Limiter,
    returned: bool,
}

impl Drop for Reservation<'_> {
    fn drop(&mut self) {
        if !self.returned {
            let mut state = self
                .limiter
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state.0 += 1.0;
        }
    }
}

impl Limiter {
    pub(crate) fn new(per_second: i64) -> Limiter {
        let rate = if per_second > 0 {
            per_second as f64
        } else {
            20.0
        };
        Limiter {
            rate,
            state: Mutex::new((rate, None)),
        }
    }

    pub(crate) async fn wait(&self) {
        let delay = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let now = Instant::now();
            if let Some(last) = state.1 {
                state.0 = self
                    .rate
                    .min(state.0 + now.saturating_duration_since(last).as_secs_f64() * self.rate);
            }
            state.1 = Some(now);
            state.0 -= 1.0;
            if state.0 < 0.0 {
                Duration::from_secs_f64(-state.0 / self.rate)
            } else {
                Duration::ZERO
            }
        };
        if delay.is_zero() {
            return;
        }
        let mut reservation = Reservation {
            limiter: self,
            returned: false,
        };
        tokio::time::sleep(delay).await;
        reservation.returned = true;
    }
}

//! Credit-based flow controller for push clipboard streams.

use std::time::{Duration, Instant};

pub const PIPE_MIN_CREDITS: u64 = 256 * 1024;
pub const PIPE_INIT_CREDITS: u32 = 1024 * 1024;
pub const PIPE_MAX_IN_FLIGHT_BYTES: u64 = 8 * 1024 * 1024;
pub const PIPE_STREAM_INIT_BLOCK_SIZE: u32 = base::fs::DEFAULT_BLOCK_SIZE as u32;
pub const PIPE_STREAM_MAX_BLOCK_SIZE: u32 = 256 * 1024;
pub const PIPE_TARGET_QUEUE_US: u64 = 40_000;
pub const PIPE_GROW_QUEUE_US: u64 = 15_000;
pub const PIPE_MIN_RTT_WINDOW: Duration = Duration::from_secs(10);

#[derive(Debug, Clone)]
pub struct AdaptivePipeCtrl {
    target_in_flight_bytes: u64,
    stream_block_size: u32,
    min_rtt_us: u64,
    next_min_rtt_us: u64,
    min_rtt_window_start: Instant,
}

impl Default for AdaptivePipeCtrl {
    fn default() -> Self {
        Self::new()
    }
}

impl AdaptivePipeCtrl {
    pub fn new() -> Self {
        Self {
            target_in_flight_bytes: PIPE_INIT_CREDITS as u64,
            stream_block_size: PIPE_STREAM_INIT_BLOCK_SIZE,
            min_rtt_us: u64::MAX,
            next_min_rtt_us: u64::MAX,
            min_rtt_window_start: Instant::now(),
        }
    }

    pub fn reset(&mut self) {
        *self = Self::new();
    }

    #[inline]
    pub fn target_in_flight_bytes(&self) -> u64 {
        self.target_in_flight_bytes
    }

    #[inline]
    pub fn stream_block_size(&self) -> u32 {
        self.stream_block_size
    }

    fn update_min_rtt(&mut self, rtt_us: u64, now: Instant) -> u64 {
        if now.duration_since(self.min_rtt_window_start) >= PIPE_MIN_RTT_WINDOW {
            self.min_rtt_us = self.next_min_rtt_us.min(rtt_us);
            self.next_min_rtt_us = u64::MAX;
            self.min_rtt_window_start = now;
        } else {
            self.min_rtt_us = self.min_rtt_us.min(rtt_us);
            self.next_min_rtt_us = self.next_min_rtt_us.min(rtt_us);
        }
        rtt_us.saturating_sub(self.min_rtt_us)
    }

    pub fn on_block_arrived(&mut self, rtt_us: u64) {
        self.on_block_arrived_at(rtt_us, Instant::now());
    }

    pub fn on_block_arrived_at(&mut self, rtt_us: u64, now: Instant) {
        let queue_delay_us = self.update_min_rtt(rtt_us, now);
        if queue_delay_us <= PIPE_TARGET_QUEUE_US {
            let step = (self.stream_block_size as u64).max(PIPE_STREAM_INIT_BLOCK_SIZE as u64);
            self.target_in_flight_bytes =
                (self.target_in_flight_bytes + step).min(PIPE_MAX_IN_FLIGHT_BYTES);
            if queue_delay_us <= PIPE_GROW_QUEUE_US
                && self.target_in_flight_bytes >= 2 * 1024 * 1024
                && self.stream_block_size < PIPE_STREAM_MAX_BLOCK_SIZE
            {
                self.stream_block_size =
                    (self.stream_block_size * 2).min(PIPE_STREAM_MAX_BLOCK_SIZE);
            }
        } else {
            let reduced = self.target_in_flight_bytes / 2;
            self.target_in_flight_bytes = reduced.max(PIPE_MIN_CREDITS);
            if self.target_in_flight_bytes <= PIPE_MIN_CREDITS * 2 {
                self.stream_block_size = PIPE_STREAM_INIT_BLOCK_SIZE;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn push_credits_ramp_up_and_back_off() {
        let mut ctrl = AdaptivePipeCtrl::new();
        assert_eq!(ctrl.target_in_flight_bytes(), PIPE_INIT_CREDITS as u64);
        assert_eq!(ctrl.stream_block_size(), PIPE_STREAM_INIT_BLOCK_SIZE);

        for _ in 0..40 {
            ctrl.on_block_arrived(3_000);
        }
        assert_eq!(ctrl.target_in_flight_bytes(), PIPE_MAX_IN_FLIGHT_BYTES);
        assert_eq!(ctrl.stream_block_size(), PIPE_STREAM_MAX_BLOCK_SIZE);

        for _ in 0..10 {
            ctrl.on_block_arrived(100_000);
        }
        assert_eq!(ctrl.target_in_flight_bytes(), PIPE_MIN_CREDITS);
        assert_eq!(ctrl.stream_block_size(), PIPE_STREAM_INIT_BLOCK_SIZE);
    }

    #[test]
    fn min_rtt_adapts_after_route_shift() {
        let mut ctrl = AdaptivePipeCtrl::new();
        let t0 = Instant::now();
        for i in 0..40 {
            ctrl.on_block_arrived_at(5_000, t0 + Duration::from_millis(i * 10));
        }
        assert_eq!(ctrl.target_in_flight_bytes(), PIPE_MAX_IN_FLIGHT_BYTES);

        let t_shift = t0 + Duration::from_secs(1);
        for i in 0..10 {
            ctrl.on_block_arrived_at(80_000, t_shift + Duration::from_millis(i * 10));
        }
        assert_eq!(ctrl.target_in_flight_bytes(), PIPE_MIN_CREDITS);

        let t_rot1 = t0 + PIPE_MIN_RTT_WINDOW + Duration::from_secs(1);
        ctrl.on_block_arrived_at(80_000, t_rot1);
        let t_rot2 = t_rot1 + PIPE_MIN_RTT_WINDOW + Duration::from_secs(1);
        for i in 0..80 {
            ctrl.on_block_arrived_at(80_000, t_rot2 + Duration::from_millis(i * 10));
        }
        assert_eq!(ctrl.target_in_flight_bytes(), PIPE_MAX_IN_FLIGHT_BYTES);
    }
}

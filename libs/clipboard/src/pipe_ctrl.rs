//! Platform-independent adaptive flow controller for clipboard file transfers.
//!
//! Serves both:
//! 1. Push-stream credit control (`on_block_arrived`, `target_in_flight_bytes`, `stream_block_size`):
//!    - Initial budget: 1 MiB, ramps up to 8 MiB on low queuing delay, backs off to 256 KiB.
//!    - Stream block size: 128 KiB (`base::fs::DEFAULT_BLOCK_SIZE`) -> 256 KiB on fast links
//!      to keep per-block zstd compression efficient without inflating chunk latency.
//! 2. Fallback pull-window control (`can_issue`, `on_response`, `window`, `chunk_size`):
//!    - Adaptive chunk size: 256 KiB (slow link / startup) -> 1 MiB (fast link).
//!    - Adaptive window: 1..24 in flight, bounded by <= 8 MiB in flight bytes and 32 ring slots.
//! - Queuing delay target for both: 40 ms (below VideoQoS's 50 ms ideal ceiling).

use std::time::{Duration, Instant};

pub const PIPE_MIN_CHUNK_SIZE: u32 = 256 * 1024;
pub const PIPE_MAX_CHUNK_SIZE: u32 = 1024 * 1024;
pub const PIPE_MIN_WINDOW: usize = 1;
pub const PIPE_INIT_WINDOW: usize = 4;
pub const PIPE_MAX_WINDOW: usize = 24;
pub const PIPE_MAX_SLOTS: usize = 32;
pub const PIPE_MIN_CREDITS: u64 = 256 * 1024;
pub const PIPE_INIT_CREDITS: u32 = 1024 * 1024;
pub const PIPE_MAX_IN_FLIGHT_BYTES: u64 = 8 * 1024 * 1024;
pub const PIPE_STREAM_INIT_BLOCK_SIZE: u32 = base::fs::DEFAULT_BLOCK_SIZE as u32;
pub const PIPE_STREAM_MAX_BLOCK_SIZE: u32 = 256 * 1024;
pub const PIPE_TARGET_QUEUE_US: u64 = 40_000;
pub const PIPE_GROW_QUEUE_US: u64 = 15_000;
/// Sliding window duration for `min_rtt_us` so a permanent route shift
/// (e.g. direct -> relay) does not pin the window at minimum forever.
pub const PIPE_MIN_RTT_WINDOW: Duration = Duration::from_secs(10);

#[derive(Debug, Clone)]
pub struct AdaptivePipeCtrl {
    // Fallback pull-window state
    window: usize,
    chunk_size: u32,
    // Push-stream credit state
    target_in_flight_bytes: u64,
    stream_block_size: u32,
    // Shared sliding-window queuing-delay estimator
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
            window: PIPE_INIT_WINDOW,
            chunk_size: PIPE_MIN_CHUNK_SIZE,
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
    pub fn window(&self) -> usize {
        self.window
    }

    #[inline]
    pub fn chunk_size(&self) -> u32 {
        self.chunk_size
    }

    #[inline]
    pub fn target_in_flight_bytes(&self) -> u64 {
        self.target_in_flight_bytes
    }

    #[inline]
    pub fn stream_block_size(&self) -> u32 {
        self.stream_block_size
    }

    #[inline]
    pub fn can_issue(&self, in_flight: usize, in_flight_bytes: u64, slot_count: usize) -> bool {
        in_flight < self.window
            && in_flight_bytes < PIPE_MAX_IN_FLIGHT_BYTES
            && slot_count < PIPE_MAX_SLOTS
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

    pub fn on_response(&mut self, rtt_us: u64) {
        self.on_response_at(rtt_us, Instant::now());
    }

    pub fn on_response_at(&mut self, rtt_us: u64, now: Instant) {
        let queue_delay_us = self.update_min_rtt(rtt_us, now);
        if queue_delay_us <= PIPE_TARGET_QUEUE_US {
            if self.window < PIPE_MAX_WINDOW {
                self.window += 1;
            }
            if queue_delay_us <= PIPE_GROW_QUEUE_US
                && self.window >= 8
                && self.chunk_size < PIPE_MAX_CHUNK_SIZE
            {
                self.chunk_size = (self.chunk_size * 2).min(PIPE_MAX_CHUNK_SIZE);
            }
        } else {
            if self.window > PIPE_MIN_WINDOW {
                self.window -= 1;
            }
            if self.window <= 2 && self.chunk_size > PIPE_MIN_CHUNK_SIZE {
                self.chunk_size = (self.chunk_size / 2).max(PIPE_MIN_CHUNK_SIZE);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ramps_window_and_chunk_size_on_low_delay() {
        let mut ctrl = AdaptivePipeCtrl::new();
        assert_eq!(ctrl.window(), PIPE_INIT_WINDOW);
        assert_eq!(ctrl.chunk_size(), PIPE_MIN_CHUNK_SIZE);

        for _ in 0..30 {
            ctrl.on_response(5_000);
        }
        assert_eq!(ctrl.window(), PIPE_MAX_WINDOW);
        assert_eq!(ctrl.chunk_size(), PIPE_MAX_CHUNK_SIZE);
    }

    #[test]
    fn backs_off_window_and_chunk_size_on_high_delay() {
        let mut ctrl = AdaptivePipeCtrl::new();
        for _ in 0..30 {
            ctrl.on_response(2_000);
        }
        assert_eq!(ctrl.window(), PIPE_MAX_WINDOW);
        assert_eq!(ctrl.chunk_size(), PIPE_MAX_CHUNK_SIZE);

        for _ in 0..30 {
            ctrl.on_response(100_000);
        }
        assert_eq!(ctrl.window(), PIPE_MIN_WINDOW);
        assert_eq!(ctrl.chunk_size(), PIPE_MIN_CHUNK_SIZE);
    }

    #[test]
    fn enforces_in_flight_and_slot_limits() {
        let ctrl = AdaptivePipeCtrl::new();
        assert!(ctrl.can_issue(0, 0, 0));
        assert!(!ctrl.can_issue(PIPE_INIT_WINDOW, 0, 0));
        assert!(!ctrl.can_issue(0, PIPE_MAX_IN_FLIGHT_BYTES, 0));
        assert!(!ctrl.can_issue(0, 0, PIPE_MAX_SLOTS));
    }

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

        // Route shifts permanently from 5 ms to 80 ms: initial samples back off.
        let t_shift = t0 + Duration::from_secs(1);
        for i in 0..10 {
            ctrl.on_block_arrived_at(80_000, t_shift + Duration::from_millis(i * 10));
        }
        assert_eq!(ctrl.target_in_flight_bytes(), PIPE_MIN_CREDITS);

        // First rotation keeps 5 ms from the previous window while clearing `next_min_rtt_us`.
        let t_rot1 = t0 + PIPE_MIN_RTT_WINDOW + Duration::from_secs(1);
        ctrl.on_block_arrived_at(80_000, t_rot1);
        // Second rotation promotes the clean 80 ms window to `min_rtt_us`, so the
        // credit budget recovers back to PIPE_MAX_IN_FLIGHT_BYTES.
        let t_rot2 = t_rot1 + PIPE_MIN_RTT_WINDOW + Duration::from_secs(1);
        for i in 0..80 {
            ctrl.on_block_arrived_at(80_000, t_rot2 + Duration::from_millis(i * 10));
        }
        assert_eq!(ctrl.target_in_flight_bytes(), PIPE_MAX_IN_FLIGHT_BYTES);
    }
}

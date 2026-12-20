//! Platform-independent adaptive pipelined read-ahead controller for clipboard file transfers.
//!
//! Parameters match the Windows implementation in `src/windows/wf_cliprdr.c`:
//! - Adaptive chunk size: 256 KiB (slow link / startup) -> 1 MiB (fast link).
//! - Adaptive window: 1..24 in flight, bounded by <= 8 MiB in flight bytes and 32 ring slots.
//! - Queuing delay target: 40 ms (below VideoQoS's 50 ms ideal ceiling).

pub const PIPE_MIN_CHUNK_SIZE: u32 = 256 * 1024;
pub const PIPE_MAX_CHUNK_SIZE: u32 = 1024 * 1024;
pub const PIPE_MIN_WINDOW: usize = 1;
pub const PIPE_INIT_WINDOW: usize = 4;
pub const PIPE_MAX_WINDOW: usize = 24;
pub const PIPE_MAX_SLOTS: usize = 32;
pub const PIPE_MAX_IN_FLIGHT_BYTES: u64 = 8 * 1024 * 1024;
pub const PIPE_TARGET_QUEUE_US: u64 = 40_000;
pub const PIPE_GROW_QUEUE_US: u64 = 15_000;

#[derive(Debug, Clone)]
pub struct AdaptivePipeCtrl {
    window: usize,
    chunk_size: u32,
    min_rtt_us: u64,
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
            min_rtt_us: u64::MAX,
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
    pub fn can_issue(&self, in_flight: usize, in_flight_bytes: u64, slot_count: usize) -> bool {
        in_flight < self.window
            && in_flight_bytes < PIPE_MAX_IN_FLIGHT_BYTES
            && slot_count < PIPE_MAX_SLOTS
    }

    pub fn on_response(&mut self, rtt_us: u64) {
        if rtt_us < self.min_rtt_us {
            self.min_rtt_us = rtt_us;
        }
        let queue_delay_us = rtt_us.saturating_sub(self.min_rtt_us);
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
}

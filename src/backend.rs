use std::{
    sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering},
    time::{SystemTime, UNIX_EPOCH},
};

pub const MAX_CONSECUTIVE_FAILURES_FOR_A_BACKEND: u8 = 3;

pub struct Backend {
    pub addr: String,
    pub healthy: AtomicBool,
    pub consecutive_failures: AtomicU8,
    pub health_check_consecutive_successes: AtomicU8,
    pub health_check_consecutive_failures: AtomicU8,
    pub enabled: AtomicBool,
    pub active_requests: AtomicUsize,
    pub rtt_us: AtomicU64,
    pub last_updated_ms: AtomicU64,
    pub tau_ms: u64,
}

impl Clone for Backend {
    fn clone(&self) -> Self {
        Self {
            addr: self.addr.clone(),
            healthy: AtomicBool::new(self.healthy.load(Ordering::Relaxed)),
            consecutive_failures: AtomicU8::new(self.consecutive_failures.load(Ordering::Relaxed)),
            health_check_consecutive_successes: AtomicU8::new(
                self.health_check_consecutive_successes
                    .load(Ordering::Relaxed),
            ),
            health_check_consecutive_failures: AtomicU8::new(
                self.health_check_consecutive_failures
                    .load(Ordering::Relaxed),
            ),
            enabled: AtomicBool::new(self.enabled.load(Ordering::Relaxed)),
            active_requests: AtomicUsize::new(self.active_requests.load(Ordering::Relaxed)),
            rtt_us: AtomicU64::new(self.rtt_us.load(Ordering::Relaxed)),
            last_updated_ms: AtomicU64::new(self.last_updated_ms.load(Ordering::Relaxed)),
            tau_ms: self.tau_ms,
        }
    }
}

impl Backend {
    pub fn new<T: Into<String>>(addr: T, tau_ms: u64) -> Backend {
        Backend {
            addr: addr.into(),
            healthy: AtomicBool::new(true),
            consecutive_failures: AtomicU8::new(0),
            health_check_consecutive_successes: AtomicU8::new(0),
            health_check_consecutive_failures: AtomicU8::new(0),
            enabled: AtomicBool::new(true),
            active_requests: AtomicUsize::new(0),
            rtt_us: AtomicU64::new(1000),
            last_updated_ms: AtomicU64::new(
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as u64,
            ),
            tau_ms,
        }
    }

    pub fn is_enabled_and_healthy(self: &Backend) -> bool {
        self.enabled.load(std::sync::atomic::Ordering::Relaxed)
            && self.healthy.load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn enable(self: &Backend) {
        self.enabled
            .store(true, std::sync::atomic::Ordering::Relaxed)
    }

    pub fn disable(self: &Backend) {
        self.enabled
            .store(false, std::sync::atomic::Ordering::Relaxed)
    }

    pub fn update_rtt(&self, rtt_us: u64) {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        let prev = self.last_updated_ms.swap(now, Ordering::Relaxed);

        let prev_rtt_us = self.rtt_us.load(Ordering::Relaxed);

        let next_rtt_us = if rtt_us > prev_rtt_us {
            rtt_us
        } else {
            let diff_ms = now.saturating_sub(prev);

            let w = (-(diff_ms as f64) / self.tau_ms as f64).exp();
            ((w * prev_rtt_us as f64) + (rtt_us as f64 * (1.0 - w))) as u64
        };

        self.rtt_us.store(next_rtt_us, Ordering::Relaxed);
    }

    pub fn cost(&self) -> u64 {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        let idle_ms = now.saturating_sub(self.last_updated_ms.load(Ordering::Relaxed));
        let decayed_rtt_us = (self.rtt_us.load(Ordering::Relaxed) as f64
            * (-(idle_ms as f64) / self.tau_ms as f64).exp()) as u64;
        let active_requests = self.active_requests.load(Ordering::Relaxed) as u64;

        (active_requests + 1) * decayed_rtt_us
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rtt_jumps_up_at_once_and_comes_down_gradually() {
        let backend = Backend::new("test", 1000);

        backend.update_rtt(5000);
        assert_eq!(backend.rtt_us.load(Ordering::Relaxed), 5000);

        // pretend one tau (1s) has passed
        backend.last_updated_ms.fetch_sub(1000, Ordering::Relaxed);
        backend.update_rtt(1000);

        // rtt should be: 0.37 * 5000 + 0.63 * 1000 = 2480
        let rtt = backend.rtt_us.load(Ordering::Relaxed);
        assert!((2450..2500).contains(&rtt), "got {rtt}");
    }
}

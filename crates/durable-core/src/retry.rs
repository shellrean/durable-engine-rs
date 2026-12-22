use std::time::Duration;

use rand::Rng;

/// Configurable retry and backoff policy for durable steps.
#[derive(Debug, Clone)]
pub struct RetryPolicy {
    /// Total maximum attempts including the initial execution (minimum 1).
    pub max_attempts: u32,
    /// Delay before the first retry (after attempt 1 fails).
    pub initial_delay: Duration,
    /// Upper bound for backoff delay.
    pub max_delay: Duration,
    /// Exponential backoff multiplier (e.g. `2.0`).
    pub multiplier: f64,
    /// When enabled, applies equal jitter `[delay/2, delay]` to avoid thundering herds.
    pub jitter: bool,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self::exponential(3, Duration::from_millis(100))
    }
}

impl RetryPolicy {
    /// Execute once without retrying on failure.
    pub fn none() -> Self {
        Self {
            max_attempts: 1,
            initial_delay: Duration::ZERO,
            max_delay: Duration::ZERO,
            multiplier: 1.0,
            jitter: false,
        }
    }

    /// Fixed-delay retry policy.
    pub fn fixed(max_attempts: u32, delay: Duration) -> Self {
        Self {
            max_attempts: max_attempts.max(1),
            initial_delay: delay,
            max_delay: delay,
            multiplier: 1.0,
            jitter: false,
        }
    }

    /// Exponential backoff retry policy (`multiplier = 2.0`, `max_delay = 30s`, `jitter = true`).
    pub fn exponential(max_attempts: u32, initial_delay: Duration) -> Self {
        Self {
            max_attempts: max_attempts.max(1),
            initial_delay,
            max_delay: Duration::from_secs(30).max(initial_delay),
            multiplier: 2.0,
            jitter: true,
        }
    }

    pub fn with_max_delay(mut self, max_delay: Duration) -> Self {
        self.max_delay = max_delay;
        self
    }

    pub fn with_multiplier(mut self, multiplier: f64) -> Self {
        self.multiplier = if multiplier.is_finite() {
            multiplier.max(1.0)
        } else {
            1.0
        };
        self
    }

    pub fn with_jitter(mut self, jitter: bool) -> Self {
        self.jitter = jitter;
        self
    }

    /// Compute the sleep duration after `failed_attempt` (1-indexed: 1 = first failure).
    pub fn delay_for_attempt(&self, failed_attempt: u32) -> Duration {
        /// Safe upper bound (~31 million years) well below `u64::MAX as f64` so
        /// `Duration::from_secs_f64` can never panic even if `max_delay` is `Duration::MAX`.
        const MAX_SAFE_SECS: f64 = 1e15;

        if self.initial_delay.is_zero() || self.max_delay.is_zero() {
            return Duration::ZERO;
        }
        let mult = if self.multiplier.is_finite() && self.multiplier >= 1.0 {
            self.multiplier
        } else {
            1.0
        };
        let exp = failed_attempt.saturating_sub(1).min(30) as i32;
        let max_secs = self.max_delay.as_secs_f64().min(MAX_SAFE_SECS);
        let base_secs = self.initial_delay.as_secs_f64().min(MAX_SAFE_SECS) * mult.powi(exp);
        let capped_secs = if base_secs.is_finite() {
            base_secs.min(max_secs)
        } else {
            max_secs
        };

        let final_secs = if self.jitter && capped_secs > 0.0 {
            let half = capped_secs * 0.5;
            let mut rng = rand::rng();
            half + rng.random_range(0.0..=half)
        } else {
            capped_secs
        };

        Duration::from_secs_f64(final_secs.clamp(0.0, max_secs))
    }
}

use std::time::Duration;

use crate::ConfigError;

/// Exponential backoff for the sleep between polls.
///
/// The delay starts at `min`. Every empty poll grows it by `multiplier`,
/// up to `max`. A poll that returns a message resets it to `min`, so a
/// busy queue is polled again right away and an idle queue costs one
/// receive per `max` interval (plus the long poll wait itself).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Backoff {
    min: Duration,
    max: Duration,
    multiplier: f64,
    current: Duration,
}

impl Backoff {
    /// Creates a backoff starting at `min`, growing by `multiplier` per
    /// empty poll, and never sleeping longer than `max`.
    ///
    /// # Panics
    ///
    /// Panics if `min` is zero, if `max < min`, or if `multiplier` is not
    /// finite or is less than `1.0`.
    pub fn new(min: Duration, max: Duration, multiplier: f64) -> Self {
        if let Err(error) = Self::validate(min, max, multiplier) {
            panic!("{error}");
        }
        Self {
            min,
            max,
            multiplier,
            current: min,
        }
    }

    pub(crate) fn validate(
        min: Duration,
        max: Duration,
        multiplier: f64,
    ) -> Result<(), ConfigError> {
        if min.is_zero() {
            return Err(ConfigError::ZeroMinInterval);
        }
        if max < min {
            return Err(ConfigError::InvalidMaxInterval);
        }
        if !multiplier.is_finite() || multiplier < 1.0 {
            return Err(ConfigError::InvalidMultiplier);
        }
        Ok(())
    }

    /// The delay to sleep now, before the next poll.
    pub fn current(&self) -> Duration {
        self.current
    }

    /// Records an empty poll: returns the delay to sleep, then grows the
    /// delay for the next empty poll.
    pub fn on_empty(&mut self) -> Duration {
        let delay = self.current;
        if self.multiplier > 1.0 && delay < self.max {
            // Float conversion can round down or fail to advance at nanosecond
            // resolution. Preserve monotonic growth and exact bounds.
            let next = Duration::try_from_secs_f64(delay.as_secs_f64() * self.multiplier)
                .unwrap_or(self.max);
            self.current = next
                .max(delay.saturating_add(Duration::from_nanos(1)))
                .min(self.max);
        }
        delay
    }

    /// Records a poll that returned at least one message: the next empty
    /// poll starts from `min` again.
    pub fn on_message(&mut self) {
        self.current = self.min;
    }

    /// Restarts the sequence from `min`.
    pub fn reset(&mut self) {
        self.current = self.min;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn backoff() -> Backoff {
        Backoff::new(Duration::from_secs(1), Duration::from_secs(60), 2.0)
    }

    #[test]
    fn grows_exponentially() {
        let mut b = backoff();
        let delays: Vec<Duration> = (0..5).map(|_| b.on_empty()).collect();
        assert_eq!(
            delays,
            vec![
                Duration::from_secs(1),
                Duration::from_secs(2),
                Duration::from_secs(4),
                Duration::from_secs(8),
                Duration::from_secs(16),
            ]
        );
    }

    #[test]
    fn caps_at_max() {
        let mut b = backoff();
        for _ in 0..20 {
            b.on_empty();
        }
        assert_eq!(b.on_empty(), Duration::from_secs(60));
        assert_eq!(b.current(), Duration::from_secs(60));
    }

    #[test]
    fn message_resets_to_min() {
        let mut b = backoff();
        b.on_empty();
        b.on_empty();
        b.on_empty();
        b.on_message();
        assert_eq!(b.on_empty(), Duration::from_secs(1));
    }

    #[test]
    fn fractional_multiplier() {
        let mut b = Backoff::new(Duration::from_millis(100), Duration::from_secs(10), 1.5);
        assert_eq!(b.on_empty(), Duration::from_millis(100));
        assert_eq!(b.on_empty(), Duration::from_millis(150));
        assert_eq!(b.on_empty(), Duration::from_millis(225));
    }

    #[test]
    fn huge_multiplier_caps_at_max() {
        let mut b = Backoff::new(Duration::from_secs(1), Duration::from_secs(300), 1e20);
        assert_eq!(b.on_empty(), Duration::from_secs(1));
        assert_eq!(b.on_empty(), Duration::from_secs(300));
    }

    #[test]
    fn huge_max_does_not_overflow() {
        let max = Duration::MAX;
        let start = Duration::from_secs(u64::MAX / 2 + 1);
        let mut b = Backoff::new(start, max, 2.0);
        assert_eq!(b.on_empty(), start);
        assert_eq!(b.on_empty(), max);
    }

    #[test]
    fn multiplier_of_one_preserves_exact_delay() {
        let start = Duration::new(1 << 54, 123);
        let mut b = Backoff::new(start, Duration::MAX, 1.0);
        for _ in 0..4 {
            assert_eq!(b.on_empty(), start);
        }
    }

    #[test]
    fn subnanosecond_growth_makes_progress_without_overshooting() {
        let mut b = Backoff::new(Duration::from_nanos(1), Duration::from_nanos(3), 1.01);
        let delays: Vec<_> = (0..4).map(|_| b.on_empty().as_nanos()).collect();
        assert_eq!(delays, [1, 2, 3, 3]);
    }

    #[test]
    fn exact_large_cap_is_sticky() {
        let cap = Duration::new(1 << 54, 123);
        let mut b = Backoff::new(cap, cap, 1.000_000_000_000_000_2);
        assert_eq!(b.on_empty(), cap);
        assert_eq!(b.current(), cap);
    }

    #[test]
    #[should_panic(expected = "multiplier")]
    fn nan_multiplier_panics() {
        Backoff::new(Duration::from_secs(1), Duration::from_secs(60), f64::NAN);
    }

    #[test]
    #[should_panic(expected = "multiplier")]
    fn infinite_multiplier_panics() {
        Backoff::new(
            Duration::from_secs(1),
            Duration::from_secs(60),
            f64::INFINITY,
        );
    }
}

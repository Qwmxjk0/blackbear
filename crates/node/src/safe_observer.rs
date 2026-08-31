use blackbear_core_domain::CollectionAttemptClass;
use std::{
    collections::hash_map::DefaultHasher,
    hash::{Hash, Hasher},
    time::Duration,
};
use tokio::time::Instant;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CircuitState {
    Closed,
    Open,
    HalfOpen,
}

#[derive(Clone, Debug)]
pub struct ObserverPolicy {
    pub base_interval: Duration,
    pub max_interval: Duration,
    pub slow_collection_threshold: Duration,
    pub failure_threshold: u32,
    pub circuit_open_duration: Duration,
}

impl ObserverPolicy {
    #[must_use]
    pub fn normalized(mut self) -> Self {
        self.base_interval = self.base_interval.max(Duration::from_secs(1));
        self.max_interval = self.max_interval.max(self.base_interval);
        self.slow_collection_threshold =
            self.slow_collection_threshold.max(Duration::from_millis(1));
        self.failure_threshold = self.failure_threshold.max(1);
        self.circuit_open_duration = self
            .circuit_open_duration
            .max(self.base_interval)
            .min(self.max_interval);
        self
    }
}

#[derive(Clone, Debug)]
pub struct TargetObserverState {
    consecutive_failures: u32,
    interval_multiplier: u32,
    next_attempt_at: Instant,
    circuit_open_until: Option<Instant>,
}

#[derive(Clone, Copy, Debug)]
pub struct AttemptResult {
    pub class: CollectionAttemptClass,
    pub duration: Duration,
}

impl TargetObserverState {
    #[must_use]
    pub fn new(now: Instant) -> Self {
        Self {
            consecutive_failures: 0,
            interval_multiplier: 1,
            next_attempt_at: now,
            circuit_open_until: None,
        }
    }

    #[must_use]
    pub fn new_scheduled(now: Instant, target_id: &str, policy: &ObserverPolicy) -> Self {
        let mut state = Self::new(now);
        let spread_millis = policy.base_interval.as_millis().max(1);
        let mut hasher = DefaultHasher::new();
        target_id.hash(&mut hasher);
        let offset = u128::from(hasher.finish()) % spread_millis;
        state.next_attempt_at =
            now + Duration::from_millis(offset.min(u128::from(u64::MAX)) as u64);
        state
    }

    #[must_use]
    pub fn restore(
        now: Instant,
        consecutive_failures: u32,
        effective_interval: Duration,
        next_attempt_delay: Duration,
        circuit_state: CircuitState,
        policy: &ObserverPolicy,
    ) -> Self {
        let base_millis = policy.base_interval.as_millis().max(1);
        let multiplier = effective_interval
            .as_millis()
            .div_ceil(base_millis)
            .clamp(1, u128::from(u32::MAX)) as u32;
        let next_attempt_at = now + next_attempt_delay.min(policy.max_interval);
        Self {
            consecutive_failures,
            interval_multiplier: multiplier,
            next_attempt_at,
            circuit_open_until: matches!(
                circuit_state,
                CircuitState::Open | CircuitState::HalfOpen
            )
            .then_some(next_attempt_at),
        }
    }

    #[must_use]
    pub fn is_due(&self, now: Instant) -> bool {
        now >= self.next_attempt_at
            && self
                .circuit_open_until
                .is_none_or(|open_until| now >= open_until)
    }

    #[must_use]
    pub fn circuit_state(&self, now: Instant, policy: &ObserverPolicy) -> CircuitState {
        match self.circuit_open_until {
            Some(open_until) if now < open_until => CircuitState::Open,
            Some(_) if self.consecutive_failures >= policy.failure_threshold => {
                CircuitState::HalfOpen
            }
            _ => CircuitState::Closed,
        }
    }

    #[must_use]
    pub fn consecutive_failures(&self) -> u32 {
        self.consecutive_failures
    }

    #[must_use]
    pub fn next_attempt_at(&self) -> Instant {
        self.next_attempt_at
    }

    #[must_use]
    pub fn effective_interval(&self, policy: &ObserverPolicy) -> Duration {
        multiply_duration(policy.base_interval, self.interval_multiplier).min(policy.max_interval)
    }

    pub fn record_attempt(
        &mut self,
        now: Instant,
        target_id: &str,
        result: AttemptResult,
        policy: &ObserverPolicy,
    ) {
        match result.class {
            CollectionAttemptClass::CompleteSuccess => {
                self.consecutive_failures = 0;
                self.circuit_open_until = None;
                if result.duration >= policy.slow_collection_threshold {
                    self.interval_multiplier = self.interval_multiplier.saturating_mul(2).max(2);
                } else {
                    self.interval_multiplier = (self.interval_multiplier / 2).max(1);
                }
            }
            CollectionAttemptClass::ExpectedPartial => {
                self.consecutive_failures = 0;
                self.circuit_open_until = None;
                // Partial can be the connector's honest steady state (for
                // example, bounded SQL Server Query Store windows). It is a
                // successful collection, not a reason to back off until fresh
                // evidence expires before the next scheduled poll.
                if result.duration >= policy.slow_collection_threshold {
                    self.interval_multiplier = self.interval_multiplier.saturating_mul(2).max(2);
                } else {
                    self.interval_multiplier = (self.interval_multiplier / 2).max(1);
                }
            }
            CollectionAttemptClass::Restricted | CollectionAttemptClass::Unsupported => {
                self.consecutive_failures = 0;
                self.circuit_open_until = None;
                self.interval_multiplier = policy
                    .max_interval
                    .as_millis()
                    .div_ceil(policy.base_interval.as_millis().max(1))
                    .clamp(1, u128::from(u32::MAX))
                    as u32;
            }
            CollectionAttemptClass::StorageBackpressure => {
                self.interval_multiplier = self.interval_multiplier.saturating_mul(2).max(2);
            }
            CollectionAttemptClass::TransientUnavailable | CollectionAttemptClass::Failure => {
                self.consecutive_failures = self.consecutive_failures.saturating_add(1);
                self.interval_multiplier = self.interval_multiplier.saturating_mul(2).max(2);
                if self.consecutive_failures >= policy.failure_threshold {
                    let open_until = now + policy.circuit_open_duration;
                    self.circuit_open_until = Some(open_until);
                    self.next_attempt_at = open_until;
                    return;
                }
            }
        }

        let interval = self.effective_interval(policy);
        self.next_attempt_at = now + jittered_interval(interval, policy.max_interval, target_id);
    }
}

fn multiply_duration(duration: Duration, multiplier: u32) -> Duration {
    duration.checked_mul(multiplier).unwrap_or(Duration::MAX)
}

fn jittered_interval(interval: Duration, maximum: Duration, target_id: &str) -> Duration {
    let jitter_window_millis = interval.as_millis().div_ceil(10).max(1);
    let mut hasher = DefaultHasher::new();
    target_id.hash(&mut hasher);
    let jitter_millis = u128::from(hasher.finish()) % jitter_window_millis;
    interval
        .saturating_sub(Duration::from_millis(
            jitter_millis.min(u128::from(u64::MAX)) as u64,
        ))
        .min(maximum)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn policy() -> ObserverPolicy {
        ObserverPolicy {
            base_interval: Duration::from_secs(10),
            max_interval: Duration::from_secs(80),
            slow_collection_threshold: Duration::from_secs(4),
            failure_threshold: 3,
            circuit_open_duration: Duration::from_secs(60),
        }
        .normalized()
    }

    #[test]
    fn repeated_failures_open_only_the_affected_target_circuit() {
        let now = Instant::now();
        let policy = policy();
        let mut target = TargetObserverState::new(now);

        for attempt in 0..3 {
            target.record_attempt(
                now + Duration::from_secs(attempt),
                "target-a",
                AttemptResult {
                    class: CollectionAttemptClass::Failure,
                    duration: Duration::from_secs(1),
                },
                &policy,
            );
        }

        assert_eq!(target.consecutive_failures(), 3);
        assert_eq!(target.circuit_state(now, &policy), CircuitState::Open);
        assert!(!target.is_due(now + Duration::from_secs(59)));
        assert_eq!(
            target.circuit_state(now + Duration::from_secs(62), &policy),
            CircuitState::HalfOpen
        );
        assert!(target.is_due(now + Duration::from_secs(62)));
    }

    #[test]
    fn a_successful_half_open_probe_closes_the_circuit() {
        let now = Instant::now();
        let policy = policy();
        let mut target = TargetObserverState::new(now);
        for attempt in 0..3 {
            target.record_attempt(
                now + Duration::from_secs(attempt),
                "target-a",
                AttemptResult {
                    class: CollectionAttemptClass::Failure,
                    duration: Duration::from_secs(1),
                },
                &policy,
            );
        }
        let probe_at = target.next_attempt_at();
        target.record_attempt(
            probe_at,
            "target-a",
            AttemptResult {
                class: CollectionAttemptClass::CompleteSuccess,
                duration: Duration::from_secs(1),
            },
            &policy,
        );

        assert_eq!(
            target.circuit_state(probe_at, &policy),
            CircuitState::Closed
        );
        assert_eq!(target.consecutive_failures(), 0);
    }

    #[test]
    fn slow_successes_reduce_polling_frequency_and_fast_recovery_steps_it_down() {
        let now = Instant::now();
        let policy = policy();
        let mut target = TargetObserverState::new(now);
        target.record_attempt(
            now,
            "target-a",
            AttemptResult {
                class: CollectionAttemptClass::CompleteSuccess,
                duration: Duration::from_secs(5),
            },
            &policy,
        );
        assert_eq!(target.effective_interval(&policy), Duration::from_secs(20));

        target.record_attempt(
            target.next_attempt_at(),
            "target-a",
            AttemptResult {
                class: CollectionAttemptClass::CompleteSuccess,
                duration: Duration::from_secs(1),
            },
            &policy,
        );
        assert_eq!(target.effective_interval(&policy), Duration::from_secs(10));
    }

    #[test]
    fn partial_restricted_and_backpressure_have_distinct_cadence() {
        let now = Instant::now();
        let policy = policy();
        let mut partial = TargetObserverState::new(now);
        partial.record_attempt(
            now,
            "partial",
            AttemptResult {
                class: CollectionAttemptClass::ExpectedPartial,
                duration: Duration::from_secs(1),
            },
            &policy,
        );
        assert_eq!(partial.consecutive_failures(), 0);
        assert_eq!(partial.effective_interval(&policy), Duration::from_secs(10));

        for _ in 0..5 {
            partial.record_attempt(
                partial.next_attempt_at(),
                "partial",
                AttemptResult {
                    class: CollectionAttemptClass::ExpectedPartial,
                    duration: Duration::from_secs(1),
                },
                &policy,
            );
        }
        assert_eq!(partial.effective_interval(&policy), Duration::from_secs(10));

        let mut restricted = TargetObserverState::new(now);
        restricted.record_attempt(
            now,
            "restricted",
            AttemptResult {
                class: CollectionAttemptClass::Restricted,
                duration: Duration::from_secs(1),
            },
            &policy,
        );
        assert_eq!(restricted.effective_interval(&policy), policy.max_interval);

        let mut backpressure = TargetObserverState::new(now);
        backpressure.record_attempt(
            now,
            "backpressure",
            AttemptResult {
                class: CollectionAttemptClass::StorageBackpressure,
                duration: Duration::from_millis(1),
            },
            &policy,
        );
        assert_eq!(backpressure.consecutive_failures(), 0);
        assert_eq!(
            backpressure.effective_interval(&policy),
            Duration::from_secs(20)
        );
    }

    #[test]
    fn startup_and_max_interval_remain_deterministically_spread() {
        let now = Instant::now();
        let policy = policy();
        let first = TargetObserverState::new_scheduled(now, "target-a", &policy);
        let same = TargetObserverState::new_scheduled(now, "target-a", &policy);
        assert_eq!(first.next_attempt_at(), same.next_attempt_at());
        assert!(first.next_attempt_at() < now + policy.base_interval);

        let at_max = jittered_interval(policy.max_interval, policy.max_interval, "target-a");
        assert!(at_max <= policy.max_interval);
        assert!(at_max >= policy.max_interval.mul_f32(0.9));
    }

    #[test]
    fn restored_open_circuit_keeps_its_backoff_after_restart() {
        let now = Instant::now();
        let policy = policy();
        let restored = TargetObserverState::restore(
            now,
            3,
            Duration::from_secs(40),
            Duration::from_secs(30),
            CircuitState::Open,
            &policy,
        );
        assert_eq!(restored.circuit_state(now, &policy), CircuitState::Open);
        assert!(!restored.is_due(now + Duration::from_secs(29)));
        assert_eq!(
            restored.circuit_state(now + Duration::from_secs(30), &policy),
            CircuitState::HalfOpen
        );
    }
}

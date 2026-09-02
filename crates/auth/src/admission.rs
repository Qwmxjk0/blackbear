use std::{
    collections::HashMap,
    time::{Duration, Instant},
};

const MAX_ACCOUNTS: usize = 1_024;
const ACCOUNT_BURST: f64 = 5.0;
const GLOBAL_BURST: f64 = 20.0;
const IDLE_TTL: Duration = Duration::from_secs(300);

struct Bucket {
    tokens: f64,
    updated: Instant,
}
impl Bucket {
    fn take(&mut self, now: Instant, burst: f64, rate: f64) -> bool {
        self.tokens = (self.tokens
            + now.saturating_duration_since(self.updated).as_secs_f64() * rate)
            .min(burst);
        self.updated = now;
        if self.tokens < 1.0 {
            return false;
        }
        self.tokens -= 1.0;
        true
    }
}

pub(crate) struct LoginLimiter {
    global: Bucket,
    accounts: HashMap<String, Bucket>,
}
impl LoginLimiter {
    pub(crate) fn new(now: Instant) -> Self {
        Self {
            global: Bucket {
                tokens: GLOBAL_BURST,
                updated: now,
            },
            accounts: HashMap::new(),
        }
    }

    pub(crate) fn admit(&mut self, account: &str, now: Instant) -> bool {
        if account.len() > 64 || !self.global.take(now, GLOBAL_BURST, 2.0) {
            return false;
        }
        self.accounts
            .retain(|_, bucket| now.saturating_duration_since(bucket.updated) < IDLE_TTL);
        if !self.accounts.contains_key(account) && self.accounts.len() >= MAX_ACCOUNTS {
            return false;
        }
        self.accounts
            .entry(account.to_owned())
            .or_insert(Bucket {
                tokens: ACCOUNT_BURST,
                updated: now,
            })
            .take(now, ACCOUNT_BURST, 1.0 / 12.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn account_and_global_bursts_refill_without_unbounded_account_memory() {
        let now = Instant::now();
        let mut limiter = LoginLimiter::new(now);
        for _ in 0..5 {
            assert!(limiter.admit("admin", now));
        }
        assert!(!limiter.admit("admin", now));
        assert!(!limiter.admit("admin", now + Duration::from_secs(11)));
        assert!(limiter.admit("admin", now + Duration::from_secs(12)));
        let mut limiter = LoginLimiter::new(now);
        for i in 0..20 {
            assert!(limiter.admit(&format!("unknown-{i}"), now));
        }
        assert!(!limiter.admit("another", now));
        assert!(limiter.admit("another", now + Duration::from_millis(500)));
        for i in 0..MAX_ACCOUNTS {
            limiter.accounts.insert(
                format!("seed-{i}"),
                Bucket {
                    tokens: 0.0,
                    updated: now,
                },
            );
        }
        let count = limiter.accounts.len();
        assert!(!limiter.admit("new-account", now + Duration::from_secs(1)));
        assert_eq!(limiter.accounts.len(), count);
        assert!(limiter.admit("new-account", now + IDLE_TTL + Duration::from_secs(1)));
        assert_eq!(limiter.accounts.len(), 1);
    }
}

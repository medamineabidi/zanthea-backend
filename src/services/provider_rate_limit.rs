use std::time::{Duration, Instant};

/// Source of a rate-limit event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RateLimitSource {
    /// Local token bucket exhaustion.
    Local,
    /// Provider returned HTTP 429 or equivalent.
    Provider,
}

/// Per-provider rate-limit state tracked by ProviderManager.
#[derive(Debug, Clone)]
pub struct ProviderRateLimitState {
    pub provider: String,
    pub limited_until: Option<Instant>,
    pub retry_after: Option<Duration>,
    pub source: Option<RateLimitSource>,
    pub reason: Option<String>,
    pub consecutive_429s: u32,
}

impl ProviderRateLimitState {
    pub fn new(provider: String) -> Self {
        Self {
            provider,
            limited_until: None,
            retry_after: None,
            source: None,
            reason: None,
            consecutive_429s: 0,
        }
    }

    /// Whether the provider is currently rate-limited.
    pub fn is_limited(&self) -> bool {
        self.limited_until
            .map(|until| Instant::now() < until)
            .unwrap_or(false)
    }

    /// Remaining cooldown duration, if any.
    pub fn remaining_cooldown(&self) -> Option<Duration> {
        self.limited_until.and_then(|until| {
            let now = Instant::now();
            if now < until {
                Some(until.duration_since(now))
            } else {
                None
            }
        })
    }

    /// Record a new rate-limit event with bounded exponential backoff.
    pub fn record_limit(
        &mut self,
        source: RateLimitSource,
        retry_after: Option<Duration>,
        reason: Option<String>,
    ) {
        self.source = Some(source);
        self.reason = reason;
        self.consecutive_429s = self.consecutive_429s.saturating_add(1);

        let backoff = match source {
            RateLimitSource::Local => {
                self.consecutive_429s = 0;
                retry_after
            }
            RateLimitSource::Provider => {
                if let Some(ra) = retry_after {
                    Some(ra)
                } else {
                    let base = 5u64;
                    let exp = self.consecutive_429s.saturating_sub(1);
                    let wait = base * 2u64.saturating_pow(exp.min(6));
                    Some(Duration::from_secs(wait.min(300)))
                }
            }
        };

        self.retry_after = backoff;
        self.limited_until = backoff.map(|d| Instant::now() + d);
    }

    /// Clear the rate-limit state after a successful request.
    pub fn clear(&mut self) {
        self.limited_until = None;
        self.retry_after = None;
        self.source = None;
        self.reason = None;
        self.consecutive_429s = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn new_state_is_not_limited() {
        let state = ProviderRateLimitState::new("TestProvider".to_string());
        assert!(!state.is_limited());
        assert_eq!(state.remaining_cooldown(), None);
        assert_eq!(state.consecutive_429s, 0);
    }

    #[test]
    fn record_limit_marks_provider_limited() {
        let mut state = ProviderRateLimitState::new("TestProvider".to_string());
        state.record_limit(
            RateLimitSource::Provider,
            Some(Duration::from_secs(30)),
            Some("429".to_string()),
        );
        assert!(state.is_limited());
        assert_eq!(state.source, Some(RateLimitSource::Provider));
        assert_eq!(state.consecutive_429s, 1);
    }

    #[test]
    fn record_limit_local_resets_consecutive_429s() {
        let mut state = ProviderRateLimitState::new("TestProvider".to_string());
        state.record_limit(
            RateLimitSource::Provider,
            Some(Duration::from_secs(30)),
            None,
        );
        state.record_limit(
            RateLimitSource::Local,
            None,
            Some("bucket exhausted".to_string()),
        );
        assert_eq!(state.consecutive_429s, 0);
        assert_eq!(state.source, Some(RateLimitSource::Local));
    }

    #[test]
    fn clear_removes_rate_limit() {
        let mut state = ProviderRateLimitState::new("TestProvider".to_string());
        state.record_limit(
            RateLimitSource::Provider,
            Some(Duration::from_secs(30)),
            None,
        );
        state.clear();
        assert!(!state.is_limited());
        assert_eq!(state.consecutive_429s, 0);
    }

    #[test]
    fn repeated_provider_429s_use_exponential_backoff() {
        let mut state = ProviderRateLimitState::new("TestProvider".to_string());

        // 1st 429 with no Retry-After: 5s
        state.record_limit(RateLimitSource::Provider, None, None);
        assert_eq!(state.retry_after, Some(Duration::from_secs(5)));

        // Clear and simulate 2nd 429: 10s
        state.clear();
        state.consecutive_429s = 1; // simulate prior 429 count
        state.record_limit(RateLimitSource::Provider, None, None);
        assert_eq!(state.retry_after, Some(Duration::from_secs(10)));

        // Clear and simulate 3rd 429: 20s
        state.clear();
        state.consecutive_429s = 2;
        state.record_limit(RateLimitSource::Provider, None, None);
        assert_eq!(state.retry_after, Some(Duration::from_secs(20)));
    }

    #[test]
    fn retry_after_is_preferred_over_backoff() {
        let mut state = ProviderRateLimitState::new("TestProvider".to_string());
        state.record_limit(
            RateLimitSource::Provider,
            Some(Duration::from_secs(45)),
            None,
        );
        assert_eq!(state.retry_after, Some(Duration::from_secs(45)));
    }

    #[test]
    fn backoff_caps_at_maximum() {
        let mut state = ProviderRateLimitState::new("TestProvider".to_string());
        state.clear();
        state.consecutive_429s = 10; // way beyond cap
        state.record_limit(RateLimitSource::Provider, None, None);
        assert!(state.retry_after.unwrap() <= Duration::from_secs(300));
    }
}

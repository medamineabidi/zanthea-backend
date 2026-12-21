use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use tokio::time::sleep;

/// Per-provider token bucket for rate limiting.
///
/// Each provider gets its own bucket. The bucket refills at a constant rate
/// up to a maximum capacity. Requests acquire tokens before proceeding.
///
/// This ensures we never exceed provider quotas while maximizing throughput.
#[derive(Clone)]
pub struct TokenBucket {
    capacity: u32,
    tokens: Arc<Mutex<f64>>,
    last_refill: Arc<Mutex<Instant>>,
    refill_rate: f64,
}

impl TokenBucket {
    /// Create a new token bucket.
    ///
    /// # Arguments
    /// * `capacity` - Maximum number of tokens (burst size)
    /// * `refill_rate` - Tokens added per second
    pub fn new(capacity: u32, refill_rate: f64) -> Self {
        Self {
            capacity,
            tokens: Arc::new(Mutex::new(capacity as f64)),
            last_refill: Arc::new(Mutex::new(Instant::now())),
            refill_rate,
        }
    }

    /// Try to acquire `n` tokens. Returns `true` if successful, `false` if
    /// insufficient tokens are available.
    pub async fn acquire(&self, n: u32) -> bool {
        self._refill().await;
        let mut tokens = self.tokens.lock().await;
        if *tokens >= n as f64 {
            *tokens -= n as f64;
            true
        } else {
            false
        }
    }

    /// Wait up to `timeout` for `n` tokens to become available.
    ///
    /// Returns `true` if the tokens were acquired, `false` if the timeout
    /// expired before enough tokens were available.
    pub async fn acquire_wait(&self, n: u32, timeout: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            self._refill().await;
            {
                let mut tokens = self.tokens.lock().await;
                if *tokens >= n as f64 {
                    *tokens -= n as f64;
                    return true;
                }
            }
            if tokio::time::Instant::now() >= deadline {
                return false;
            }
            let remaining = deadline - tokio::time::Instant::now();
            let sleep_time = Duration::from_millis(50).min(remaining);
            sleep(sleep_time).await;
        }
    }

    /// Get the current number of available tokens (approximate).
    pub async fn remaining(&self) -> u32 {
        self._refill().await;
        let tokens = self.tokens.lock().await;
        (*tokens).max(0.0) as u32
    }

    /// Get the time until at least one token is available.
    pub async fn wait_time_secs(&self) -> f64 {
        let tokens = self.tokens.lock().await;
        if *tokens >= 1.0 {
            return 0.0;
        }
        (1.0 - *tokens) / self.refill_rate
    }

    /// Refill tokens based on elapsed time.
    async fn _refill(&self) {
        let now = Instant::now();
        let mut last = self.last_refill.lock().await;
        let elapsed = now.duration_since(*last).as_secs_f64();
        if elapsed > 0.0 {
            let mut tokens = self.tokens.lock().await;
            *tokens = (*tokens + elapsed * self.refill_rate).min(self.capacity as f64);
            *last = now;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn bucket_acquire_and_refill() {
        let bucket = TokenBucket::new(10, 10.0);

        // Should be able to acquire up to capacity
        assert!(bucket.acquire(10).await);
        assert!(!bucket.acquire(1).await);

        // Wait for refill
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(bucket.acquire(1).await);
    }

    #[tokio::test]
    async fn bucket_remaining() {
        let bucket = TokenBucket::new(5, 1.0);
        assert_eq!(bucket.remaining().await, 5);
        bucket.acquire(3).await;
        assert_eq!(bucket.remaining().await, 2);
    }

    #[tokio::test]
    async fn bucket_acquire_wait_succeeds_after_refill() {
        let bucket = TokenBucket::new(1, 10.0);
        assert!(bucket.acquire(1).await);
        assert!(!bucket.acquire(1).await);

        let result = bucket.acquire_wait(1, Duration::from_millis(200)).await;
        assert!(result);
    }

    #[tokio::test]
    async fn bucket_acquire_wait_times_out() {
        let bucket = TokenBucket::new(1, 0.1);
        assert!(bucket.acquire(1).await);

        let result = bucket.acquire_wait(1, Duration::from_millis(100)).await;
        assert!(!result);
    }
}

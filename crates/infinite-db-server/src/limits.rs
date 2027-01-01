//! How much one login may ask for.

use std::collections::HashMap;
use std::hash::Hash;
use std::sync::Mutex;

/// So much a second, and so much at once after a pause.
#[derive(Debug, Clone, Copy)]
pub struct Rate {
    pub per_second: f64,
    pub burst: f64,
}

/// A bucket for each key. A request is let in while its bucket is not empty,
/// and may overdraw it, so that one large request is never impossible.
pub(crate) struct Buckets<K>(Rate, Mutex<HashMap<K, (f64, u64)>>);

impl<K: Hash + Eq + Clone> Buckets<K> {
    pub fn new(rate: Rate) -> Self {
        Self(rate, Mutex::default())
    }

    /// Take `amount`, or say how many milliseconds to wait.
    pub fn take(&self, key: &K, amount: f64, now_ms: u64) -> Result<(), u64> {
        let Self(rate, buckets) = self;
        let mut buckets = buckets.lock().unwrap_or_else(|e| e.into_inner());
        let (level, at) = buckets.entry(key.clone()).or_insert((rate.burst, now_ms));
        let passed = now_ms.saturating_sub(*at) as f64 / 1000.0;
        *level = (*level + passed * rate.per_second).min(rate.burst);
        *at = now_ms;
        if *level <= 0.0 {
            let wait = (1.0 - *level) / rate.per_second * 1000.0;
            return Err((wait.ceil() as u64).max(1));
        }
        *level -= amount;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_key_runs_dry_and_fills_again() {
        let buckets = Buckets::new(Rate {
            per_second: 10.0,
            burst: 3.0,
        });
        for _ in 0..3 {
            buckets.take(&"a", 1.0, 0).unwrap();
        }
        assert_eq!(buckets.take(&"a", 1.0, 0), Err(100));
        buckets.take(&"b", 1.0, 0).unwrap();
        buckets.take(&"a", 50.0, 100).unwrap();
        assert_eq!(buckets.take(&"a", 1.0, 200), Err(4900));
        buckets.take(&"a", 1.0, 6000).unwrap();
    }
}

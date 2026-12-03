//! Bounded conditional-response storage. The idle lifetime intentionally
//! exceeds the longest PR re-read interval (Canopy's cache used 30 minutes;
//! see `github-broker/conditional-cache.ts:7-16`).

use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use http::header::LINK;
use http::{HeaderMap, HeaderValue};
use serde_json::Value;
use tokio::time::Instant;

const MIN_IDLE_TTL: Duration = Duration::from_hours(1);

#[derive(Debug, Clone)]
pub(crate) struct CachedResponse {
    pub(crate) etag: HeaderValue,
    pub(crate) body: Value,
    /// Link is the response metadata callers need to continue REST pagination.
    pub(crate) headers: HeaderMap,
}

struct Entry {
    response: CachedResponse,
    last_used: Instant,
    lru_sequence: u128,
}

/// An O(log n) LRU with an explicit memory bound and at least a one-hour idle
/// lifetime. The two indexes avoid scanning the full cache on each request.
pub(crate) struct EtagCache {
    capacity: usize,
    idle_ttl: Duration,
    entries: HashMap<String, Entry>,
    lru: BTreeMap<u128, String>,
    next_sequence: u128,
}

impl EtagCache {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            capacity,
            idle_ttl: MIN_IDLE_TTL,
            entries: HashMap::with_capacity(capacity),
            lru: BTreeMap::new(),
            next_sequence: 0,
        }
    }

    pub(crate) fn get(&mut self, key: &str, now: Instant) -> Option<CachedResponse> {
        self.prune_expired(now);
        let old_sequence = self.entries.get(key)?.lru_sequence;
        self.lru.remove(&old_sequence);
        let new_sequence = self.take_sequence();
        let entry = self.entries.get_mut(key)?;
        entry.last_used = now;
        entry.lru_sequence = new_sequence;
        self.lru.insert(entry.lru_sequence, key.to_owned());
        Some(entry.response.clone())
    }

    pub(crate) fn insert(
        &mut self,
        key: String,
        etag: HeaderValue,
        body: Value,
        response_headers: &HeaderMap,
        now: Instant,
    ) {
        self.prune_expired(now);
        self.remove(&key);
        if self.capacity == 0 {
            return;
        }

        let mut headers = HeaderMap::new();
        for link in &response_headers.get_all(LINK) {
            headers.append(LINK, link.clone());
        }
        let lru_sequence = self.take_sequence();
        self.lru.insert(lru_sequence, key.clone());
        self.entries.insert(
            key,
            Entry {
                response: CachedResponse {
                    etag,
                    body,
                    headers,
                },
                last_used: now,
                lru_sequence,
            },
        );
        while self.entries.len() > self.capacity {
            let Some((&oldest, _)) = self.lru.first_key_value() else {
                break;
            };
            if let Some((_, key)) = self.lru.remove_entry(&oldest) {
                self.entries.remove(&key);
            }
        }
    }

    pub(crate) fn remove(&mut self, key: &str) {
        if let Some(entry) = self.entries.remove(key) {
            self.lru.remove(&entry.lru_sequence);
        }
    }

    pub(crate) fn clear(&mut self) {
        self.entries.clear();
        self.lru.clear();
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }

    fn prune_expired(&mut self, now: Instant) {
        while let Some((oldest_sequence, key)) = self.lru.first_key_value() {
            let oldest_sequence = *oldest_sequence;
            let key = key.clone();
            let expired = self.entries.get(&key).is_some_and(|entry| {
                now.saturating_duration_since(entry.last_used) > self.idle_ttl
            });
            if !expired {
                break;
            }
            self.lru.remove(&oldest_sequence);
            self.entries.remove(&key);
        }
    }

    fn take_sequence(&mut self) -> u128 {
        self.next_sequence = self.next_sequence.saturating_add(1);
        self.next_sequence
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn insert(cache: &mut EtagCache, key: &str, now: Instant) {
        cache.insert(
            key.to_owned(),
            HeaderValue::from_static("\"v1\""),
            serde_json::json!({"key": key}),
            &HeaderMap::new(),
            now,
        );
    }

    #[tokio::test(start_paused = true)]
    async fn capacity_is_bounded_and_lru_evicts_the_oldest_entry() {
        let now = Instant::now();
        let mut cache = EtagCache::new(2);
        insert(&mut cache, "a", now);
        insert(&mut cache, "b", now);
        assert!(cache.get("a", now).is_some());
        insert(&mut cache, "c", now);

        assert_eq!(cache.len(), 2);
        assert!(cache.get("b", now).is_none());
        assert!(cache.get("a", now).is_some());
        assert!(cache.get("c", now).is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn idle_entry_lives_for_at_least_one_hour() {
        let now = Instant::now();
        let mut cache = EtagCache::new(1);
        insert(&mut cache, "a", now);
        tokio::time::advance(Duration::from_secs(3599)).await;
        assert!(cache.get("a", Instant::now()).is_some());
        tokio::time::advance(Duration::from_secs(3601)).await;
        assert!(cache.get("a", Instant::now()).is_none());
    }
}

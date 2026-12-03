//! A small bounded cache with least-recently-used eviction. Pure Rust.
//!
//! Transcript rows cache their parsed markdown and tool previews here, keyed by
//! what the content is, so a row that scrolls out and back in (or is
//! remeasured) is not parsed again, and the whole cache stays bounded however
//! many rows have ever been visible.

use std::collections::HashMap;
use std::hash::Hash;

/// A cache holding at most about `capacity` entries.
///
/// Recency is a monotonically increasing tick stamped on every hit. When the
/// cache grows past `capacity` the older half of the entries is dropped in one
/// pass, so eviction is amortised O(1) per insert and never runs per frame.
#[derive(Debug)]
pub struct Lru<K, V> {
    map: HashMap<K, (V, u64)>,
    tick: u64,
    capacity: usize,
}

impl<K: Eq + Hash + Clone, V> Lru<K, V> {
    /// An empty cache.
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        Self {
            map: HashMap::with_capacity(capacity.min(1024)),
            tick: 0,
            capacity: capacity.max(2),
        }
    }

    /// Entries held.
    #[must_use]
    pub fn len(&self) -> usize {
        self.map.len()
    }

    /// Whether nothing is cached.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    /// Looks `key` up, marking it recently used.
    pub fn get(&mut self, key: &K) -> Option<&V> {
        self.tick += 1;
        let tick = self.tick;
        self.map.get_mut(key).map(|(value, used)| {
            *used = tick;
            &*value
        })
    }

    /// Inserts (or replaces) `key`, evicting the least recently used entries
    /// when over capacity.
    pub fn insert(&mut self, key: K, value: V) {
        self.tick += 1;
        self.map.insert(key, (value, self.tick));
        if self.map.len() > self.capacity {
            self.evict();
        }
    }

    /// The cached value for `key`, computing and caching it on a miss.
    pub fn get_or_insert_with(&mut self, key: &K, make: impl FnOnce() -> V) -> &V {
        if !self.map.contains_key(key) {
            let value = make();
            self.insert(key.clone(), value);
        }
        self.get(key)
            .unwrap_or_else(|| unreachable!("just inserted"))
    }

    /// The cached value for `key`, mutably, computing and caching it on a miss.
    pub fn get_or_insert_with_mut(&mut self, key: &K, make: impl FnOnce() -> V) -> &mut V {
        if !self.map.contains_key(key) {
            let value = make();
            self.insert(key.clone(), value);
        }
        self.tick += 1;
        let tick = self.tick;
        let (value, used) = self
            .map
            .get_mut(key)
            .unwrap_or_else(|| unreachable!("just inserted"));
        *used = tick;
        value
    }

    /// Forgets everything.
    pub fn clear(&mut self) {
        self.map.clear();
    }

    fn evict(&mut self) {
        let mut ticks: Vec<u64> = self.map.values().map(|(_, used)| *used).collect();
        ticks.sort_unstable();
        let cutoff = ticks[ticks.len() / 2];
        self.map.retain(|_, (_, used)| *used > cutoff);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stays_bounded_and_keeps_the_recent_half() {
        let mut cache = Lru::new(100);
        for i in 0..1_000u32 {
            cache.insert(i, i);
            assert!(cache.len() <= 101);
        }
        // The newest entries survive.
        assert_eq!(cache.get(&999), Some(&999));
        assert_eq!(cache.get(&0), None);
    }

    #[test]
    fn a_hit_protects_an_entry_from_eviction() {
        let mut cache = Lru::new(10);
        cache.insert(0u32, 0u32);
        for i in 1..100 {
            cache.insert(i, i);
            // Touch the old favourite after every insert.
            assert_eq!(cache.get(&0), Some(&0), "evicted at {i}");
        }
    }

    #[test]
    fn get_or_insert_mut_edits_in_place_and_marks_use() {
        let mut cache = Lru::new(10);
        cache.insert(0u32, vec![1]);
        for i in 1..100u32 {
            cache.get_or_insert_with_mut(&0, Vec::new).push(i);
            cache.insert(i, Vec::new());
        }
        // Kept alive by the mutable lookups, and edited in place.
        assert_eq!(cache.get(&0).map(Vec::len), Some(100));
    }

    #[test]
    fn get_or_insert_computes_once() {
        let mut cache = Lru::new(10);
        let mut calls = 0;
        for _ in 0..5 {
            let v = *cache.get_or_insert_with(&"k", || {
                calls += 1;
                7
            });
            assert_eq!(v, 7);
        }
        assert_eq!(calls, 1);
    }
}

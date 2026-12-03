//! A small O(1) least-recently-used map: a hash index over a slab whose
//! entries form an intrusive doubly linked recency list.
//!
//! Lookup, touch, insert, eviction and removal are all constant time and
//! allocation-free once the slab has grown to the capacity (freed slots are
//! reused). There is no scan anywhere, which matters because the account
//! tracker sits behind a lock on every upstream response.

use std::collections::HashMap;
use std::hash::Hash;

/// "No node" in the intrusive links.
const NIL: usize = usize::MAX;

struct Node<K, V> {
    entry: Option<(K, V)>,
    /// Towards the most recently used end.
    newer: usize,
    /// Towards the least recently used end.
    older: usize,
}

/// A bounded map that evicts the least recently used entry when full.
pub(super) struct Lru<K, V> {
    index: HashMap<K, usize>,
    nodes: Vec<Node<K, V>>,
    free: Vec<usize>,
    /// Most recently used.
    head: usize,
    /// Least recently used (next to be evicted).
    tail: usize,
    capacity: usize,
    evictions: u64,
    /// Link updates performed (test-only: proves the work per operation is
    /// constant, independent of the number of entries).
    #[cfg(test)]
    link_ops: u64,
}

impl<K, V> std::fmt::Debug for Lru<K, V> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Lru")
            .field("len", &self.index.len())
            .field("capacity", &self.capacity)
            .finish_non_exhaustive()
    }
}

impl<K: Hash + Eq + Clone, V> Lru<K, V> {
    /// An empty map holding at most `capacity` entries (at least one).
    pub(super) fn new(capacity: usize) -> Self {
        Self {
            index: HashMap::new(),
            nodes: Vec::new(),
            free: Vec::new(),
            head: NIL,
            tail: NIL,
            capacity: capacity.max(1),
            evictions: 0,
            #[cfg(test)]
            link_ops: 0,
        }
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.index.len()
    }

    /// Entries evicted for lack of room since creation.
    #[cfg(test)]
    pub(super) fn evictions(&self) -> u64 {
        self.evictions
    }

    /// The value for `key`, without changing its recency.
    pub(super) fn peek(&self, key: &K) -> Option<&V> {
        let slot = *self.index.get(key)?;
        self.nodes[slot].entry.as_ref().map(|(_, v)| v)
    }

    /// The value for `key`, mutably, without changing its recency.
    pub(super) fn peek_mut(&mut self, key: &K) -> Option<&mut V> {
        let slot = *self.index.get(key)?;
        self.nodes[slot].entry.as_mut().map(|(_, v)| v)
    }

    /// Every entry, in no particular order.
    pub(super) fn iter(&self) -> impl Iterator<Item = (&K, &V)> {
        self.nodes
            .iter()
            .filter_map(|n| n.entry.as_ref().map(|(k, v)| (k, v)))
    }

    /// Marks `key` most recently used and returns its value, inserting
    /// `make()` (and evicting the least recently used entry when full) if it
    /// is absent.
    pub(super) fn touch_or_insert_with(&mut self, key: K, make: impl FnOnce() -> V) -> &mut V {
        let slot = if let Some(&slot) = self.index.get(&key) {
            self.unlink(slot);
            slot
        } else {
            if self.index.len() >= self.capacity {
                self.evict_oldest();
            }
            let node = Node {
                entry: Some((key.clone(), make())),
                newer: NIL,
                older: NIL,
            };
            let slot = if let Some(slot) = self.free.pop() {
                self.nodes[slot] = node;
                slot
            } else {
                self.nodes.push(node);
                self.nodes.len() - 1
            };
            self.index.insert(key, slot);
            slot
        };
        self.push_front(slot);
        match self.nodes[slot].entry.as_mut() {
            Some((_, value)) => value,
            // `slot` was just filled or looked up in the index.
            None => unreachable!("indexed slot is occupied"),
        }
    }

    /// Makes `key` the next entry to be evicted (it stays readable).
    pub(super) fn demote(&mut self, key: &K) {
        if let Some(&slot) = self.index.get(key)
            && self.tail != slot
        {
            self.unlink(slot);
            self.push_back(slot);
        }
    }

    /// Removes `key`, returning its value.
    #[cfg(test)]
    pub(super) fn remove(&mut self, key: &K) -> Option<V> {
        let slot = self.index.remove(key)?;
        self.unlink(slot);
        self.free.push(slot);
        self.nodes[slot].entry.take().map(|(_, v)| v)
    }

    fn evict_oldest(&mut self) {
        let slot = self.tail;
        if slot == NIL {
            return;
        }
        self.unlink(slot);
        if let Some((key, _)) = self.nodes[slot].entry.take() {
            self.index.remove(&key);
        }
        self.free.push(slot);
        self.evictions += 1;
    }

    /// Detaches `slot` from the recency list.
    fn unlink(&mut self, slot: usize) {
        let (newer, older) = (self.nodes[slot].newer, self.nodes[slot].older);
        if newer == NIL {
            if self.head == slot {
                self.head = older;
            }
        } else {
            self.nodes[newer].older = older;
        }
        if older == NIL {
            if self.tail == slot {
                self.tail = newer;
            }
        } else {
            self.nodes[older].newer = newer;
        }
        self.nodes[slot].newer = NIL;
        self.nodes[slot].older = NIL;
        self.bump(3);
    }

    fn push_front(&mut self, slot: usize) {
        self.nodes[slot].older = self.head;
        self.nodes[slot].newer = NIL;
        if self.head == NIL {
            self.tail = slot;
        } else {
            let head = self.head;
            self.nodes[head].newer = slot;
        }
        self.head = slot;
        self.bump(3);
    }

    fn push_back(&mut self, slot: usize) {
        self.nodes[slot].newer = self.tail;
        self.nodes[slot].older = NIL;
        if self.tail == NIL {
            self.head = slot;
        } else {
            let tail = self.tail;
            self.nodes[tail].older = slot;
        }
        self.tail = slot;
        self.bump(3);
    }

    #[cfg(test)]
    fn bump(&mut self, n: u64) {
        self.link_ops += n;
    }

    #[cfg(not(test))]
    #[expect(clippy::unused_self, reason = "counted only in tests")]
    fn bump(&mut self, _n: u64) {}
}

#[cfg(test)]
mod tests {
    use super::*;

    fn keys_oldest_first(lru: &Lru<u32, u32>) -> Vec<u32> {
        let mut out = Vec::new();
        let mut at = lru.tail;
        while at != NIL {
            let node = &lru.nodes[at];
            out.push(node.entry.as_ref().unwrap().0);
            at = node.newer;
        }
        out
    }

    #[test]
    fn evicts_the_least_recently_used_entry() {
        let mut lru = Lru::new(3);
        for k in 1..=3 {
            *lru.touch_or_insert_with(k, || 0) += k;
        }
        // Touching 1 makes 2 the oldest.
        lru.touch_or_insert_with(1, || 99);
        assert_eq!(keys_oldest_first(&lru), [2, 3, 1]);
        lru.touch_or_insert_with(4, || 4);
        assert_eq!(lru.len(), 3);
        assert!(lru.peek(&2).is_none());
        assert_eq!(lru.peek(&1), Some(&1), "an existing entry keeps its value");
        assert_eq!(lru.evictions(), 1);
        // `peek` does not refresh.
        let _ = lru.peek(&3);
        assert_eq!(keys_oldest_first(&lru), [3, 1, 4]);
    }

    #[test]
    fn demote_and_remove_keep_the_list_consistent() {
        let mut lru = Lru::new(4);
        for k in 1..=4 {
            lru.touch_or_insert_with(k, || k);
        }
        lru.demote(&4);
        assert_eq!(keys_oldest_first(&lru), [4, 1, 2, 3]);
        lru.demote(&4);
        assert_eq!(lru.remove(&2), Some(2));
        assert_eq!(lru.remove(&2), None);
        assert_eq!(keys_oldest_first(&lru), [4, 1, 3]);
        // The freed slot is reused; the slab does not grow past capacity.
        for k in 10..20 {
            lru.touch_or_insert_with(k, || k);
        }
        assert_eq!(lru.len(), 4);
        assert!(lru.nodes.len() <= 5, "slab {}", lru.nodes.len());
        assert_eq!(lru.iter().count(), 4);
    }

    #[test]
    fn work_per_operation_does_not_grow_with_the_number_of_entries() {
        for entries in [10_u32, 1_000, 20_000] {
            let mut lru = Lru::new(entries as usize);
            for k in 0..entries {
                lru.touch_or_insert_with(k, || k);
            }
            let before = lru.link_ops;
            // Touches, evicting inserts and removals at full size.
            for k in 0..1_000 {
                lru.touch_or_insert_with(k % entries, || 0);
                lru.touch_or_insert_with(entries + k, || 0);
            }
            let per_op = (lru.link_ops - before) / 2_000;
            assert!(per_op <= 12, "{per_op} link updates per op at {entries}");
        }
    }
}

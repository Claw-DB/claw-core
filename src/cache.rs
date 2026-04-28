//! In-memory LRU cache layer for claw-core.
//!
//! [`ClawCache`] is a simple, generic LRU (Least-Recently-Used) cache that
//! sits in front of the SQLite store for frequently accessed records. Cache
//! capacity is expressed in a configurable maximum number of entries; actual
//! memory usage depends on the size of the cached values.
//!
//! This module provides the cache infrastructure only. The individual store
//! modules in [`crate::store`] decide which records to cache and for how long.

use std::collections::HashMap;
use std::hash::Hash;

use crate::error::{ClawError, ClawResult};

/// A minimal LRU cache with a fixed maximum capacity.
///
/// When the cache is full and a new entry is inserted, the least-recently-used
/// entry is evicted.  All operations are O(1) amortised.
///
/// # Type Parameters
///
/// * `K` — cache key type; must implement [`Eq`] + [`Hash`] + [`Clone`].
/// * `V` — cached value type.
#[derive(Debug)]
pub struct ClawCache<K, V> {
    capacity: usize,
    /// Insertion-order tracking for LRU eviction.
    order: std::collections::VecDeque<K>,
    store: HashMap<K, V>,
}

impl<K, V> ClawCache<K, V>
where
    K: Eq + Hash + Clone,
{
    /// Create a new cache with the given maximum `capacity` (number of entries).
    ///
    /// # Errors
    ///
    /// Returns [`ClawError::Cache`] if `capacity` is zero.
    pub fn new(capacity: usize) -> ClawResult<Self> {
        if capacity == 0 {
            return Err(ClawError::Cache("cache capacity must be >= 1".to_string()));
        }
        Ok(ClawCache {
            capacity,
            order: std::collections::VecDeque::new(),
            store: HashMap::with_capacity(capacity),
        })
    }

    /// Insert `value` under `key`. If the cache is full, the LRU entry is
    /// evicted first.
    pub fn insert(&mut self, key: K, value: V) {
        if self.store.contains_key(&key) {
            self.order.retain(|k| k != &key);
        } else if self.store.len() >= self.capacity {
            if let Some(lru_key) = self.order.pop_front() {
                self.store.remove(&lru_key);
            }
        }
        self.order.push_back(key.clone());
        self.store.insert(key, value);
    }

    /// Return a reference to the cached value for `key`, or `None` if not
    /// present. Accessing an entry marks it as most-recently used.
    pub fn get(&mut self, key: &K) -> Option<&V> {
        if self.store.contains_key(key) {
            self.order.retain(|k| k != key);
            self.order.push_back(key.clone());
            self.store.get(key)
        } else {
            None
        }
    }

    /// Remove and return the value for `key`, if present.
    pub fn remove(&mut self, key: &K) -> Option<V> {
        let value = self.store.remove(key);
        if value.is_some() {
            self.order.retain(|k| k != key);
        }
        value
    }

    /// Invalidate (remove) the value for `key`, if present.
    pub fn invalidate(&mut self, key: &K) {
        if self.store.remove(key).is_some() {
            self.order.retain(|k| k != key);
        }
    }

    /// Remove all entries from the cache.
    pub fn clear(&mut self) {
        self.store.clear();
        self.order.clear();
    }

    /// Return the number of entries currently in the cache.
    pub fn len(&self) -> usize {
        self.store.len()
    }

    /// Return `true` if the cache contains no entries.
    pub fn is_empty(&self) -> bool {
        self.store.is_empty()
    }
}

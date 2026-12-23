//! Seal-keyed cache (R22).
//!
//! A value stored at one cut, or one state of a branch, is never returned
//! for another
//! (INV-R-SEALED-REPEAT).

use std::collections::{BTreeMap, VecDeque};

use crate::mono::Basis;

/// LRU cache of sealed answers.
#[derive(Debug, Clone)]
pub struct SealCache<T> {
    cap: usize,
    entries: BTreeMap<Key, T>,
    order: VecDeque<Key>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Key {
    view: String,
    profile_rev: u64,
    cut: String,
}

impl<T> SealCache<T> {
    /// At most `cap` entries. Zero means the cache stores nothing.
    pub fn new(cap: usize) -> Self {
        Self {
            cap,
            entries: BTreeMap::new(),
            order: VecDeque::new(),
        }
    }

    /// The value stored for this view, profile revision, and cut.
    pub fn get(&mut self, view: &str, profile_rev: u64, cut: impl Into<Basis>) -> Option<&T> {
        let key = key(view, profile_rev, cut);
        if self.entries.contains_key(&key) {
            self.touch(&key);
            return self.entries.get(&key);
        }
        None
    }

    /// Store `value`. A different cut does not overwrite this one.
    pub fn insert(&mut self, view: &str, profile_rev: u64, cut: impl Into<Basis>, value: T) {
        if self.cap == 0 {
            return;
        }
        let key = key(view, profile_rev, cut);
        if self.entries.contains_key(&key) {
            self.entries.insert(key.clone(), value);
            self.touch(&key);
            return;
        }
        while self.entries.len() >= self.cap {
            if let Some(old) = self.order.pop_front() {
                self.entries.remove(&old);
            } else {
                break;
            }
        }
        self.order.push_back(key.clone());
        self.entries.insert(key, value);
    }

    /// How many entries are stored.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Whether the cache is empty.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    fn touch(&mut self, key: &Key) {
        if let Some(at) = self.order.iter().position(|stored| stored == key) {
            let key = self.order.remove(at).expect("present");
            self.order.push_back(key);
        }
    }
}

fn key(view: &str, profile_rev: u64, cut: impl Into<Basis>) -> Key {
    Key {
        view: view.to_string(),
        profile_rev,
        // The core keeps the ceiling private, so the debug form is the
        // stable key available without a core change (G-R-CORE).
        cut: format!("{:?}", cut.into()),
    }
}

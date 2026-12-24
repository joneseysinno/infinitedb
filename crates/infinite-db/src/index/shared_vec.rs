//! A row list for values inside `imbl` maps.
//!
//! `imbl` copies a whole B-tree leaf (up to 64 entries) the first time a
//! shared snapshot is written to. With `Vec` values that copy allocates once
//! per entry; with `imbl::Vector` values each list costs a full chunk even
//! with one row (about 12× the memory of a `Vec` on 700k single-row lists).
//!
//! `SharedVec` clones as a refcount bump. A short list is a plain `Vec`
//! behind one `Arc`: a write copies it only while a published snapshot still
//! shares it, and it is short. Past [`SharedVec::SPILL`] rows the list moves
//! to an `imbl::Vector`, so a write to a long list (a hub node's incidence
//! rows, a hot id's history) appends in O(log n) and shares the rest with
//! earlier snapshots instead of copying every row on every commit.

use std::sync::Arc;

use imbl::Vector as ImblVector;

#[derive(Clone, Debug)]
pub struct SharedVec<T: Clone>(Arc<Rows<T>>);

#[derive(Clone, Debug)]
enum Rows<T: Clone> {
    Short(Vec<T>),
    /// Boxed: an `imbl::Vector` is several words wide, and every short list
    /// would pay for it.
    Long(Box<ImblVector<T>>),
}

impl<T: Clone> Default for SharedVec<T> {
    fn default() -> Self {
        Self(Arc::new(Rows::Short(Vec::new())))
    }
}

impl<T: Clone + PartialEq> PartialEq for SharedVec<T> {
    fn eq(&self, other: &Self) -> bool {
        self.len() == other.len() && self.iter().eq(other.iter())
    }
}

impl<T: Clone + Eq> Eq for SharedVec<T> {}

impl<T: Clone> SharedVec<T> {
    /// Rows at which a list moves to a persistent vector.
    pub const SPILL: usize = 64;

    pub fn len(&self) -> usize {
        match &*self.0 {
            Rows::Short(rows) => rows.len(),
            Rows::Long(rows) => rows.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn first(&self) -> Option<&T> {
        match &*self.0 {
            Rows::Short(rows) => rows.first(),
            Rows::Long(rows) => rows.front(),
        }
    }

    pub fn last(&self) -> Option<&T> {
        match &*self.0 {
            Rows::Short(rows) => rows.last(),
            Rows::Long(rows) => rows.last(),
        }
    }

    pub fn get(&self, index: usize) -> Option<&T> {
        match &*self.0 {
            Rows::Short(rows) => rows.get(index),
            Rows::Long(rows) => rows.get(index),
        }
    }

    pub fn iter(&self) -> Iter<'_, T> {
        match &*self.0 {
            Rows::Short(rows) => Iter::Short(rows.iter()),
            Rows::Long(rows) => Iter::Long(rows.iter()),
        }
    }

    pub fn contains(&self, value: &T) -> bool
    where
        T: PartialEq,
    {
        self.iter().any(|row| row == value)
    }

    /// Appends a row. A short list shared with a published snapshot is
    /// copied (it is short); a long one clones in O(1) and shares its chunks.
    pub fn push_back(&mut self, value: T) {
        let rows = Arc::make_mut(&mut self.0);
        match rows {
            Rows::Short(short) if short.len() < Self::SPILL => {
                // Exact growth: a default push reserves four rows, and most
                // lists keep one.
                short.reserve_exact(1);
                short.push(value);
            }
            Rows::Short(short) => {
                let mut long: ImblVector<T> = short.drain(..).collect();
                long.push_back(value);
                *rows = Rows::Long(Box::new(long));
            }
            Rows::Long(long) => long.push_back(value),
        }
    }

    /// Adds a row where its key says, unless a row with that key is there.
    /// The rows must be in key order already. Adding the newest is an append.
    pub fn insert_once<K: Ord>(&mut self, value: T, key: impl Fn(&T) -> K) {
        let new = key(&value);
        if self.last().is_none_or(|last| key(last) < new) {
            self.push_back(value);
            return;
        }
        let found = match &*self.0 {
            Rows::Short(rows) => rows.binary_search_by(|row| key(row).cmp(&new)),
            Rows::Long(rows) => rows.binary_search_by(|row| key(row).cmp(&new)),
        };
        let Err(at) = found else {
            return;
        };
        match Arc::make_mut(&mut self.0) {
            Rows::Short(rows) => rows.insert(at, value),
            Rows::Long(rows) => rows.insert(at, value),
        }
    }

    pub fn push(&mut self, value: T) {
        self.push_back(value);
    }

    /// Keeps the rows `keep` accepts. Unchanged lists are not copied.
    pub fn retain(&mut self, mut keep: impl FnMut(&T) -> bool) {
        if self.iter().all(&mut keep) {
            return;
        }
        let kept: Vec<T> = self.iter().filter(|row| keep(row)).cloned().collect();
        *self = kept.into_iter().collect();
    }

    /// The rows as a plain vec, for a caller that sorts or edits them.
    pub fn to_vec(&self) -> Vec<T> {
        self.iter().cloned().collect()
    }
}

impl<T: Clone> FromIterator<T> for SharedVec<T> {
    fn from_iter<I: IntoIterator<Item = T>>(iter: I) -> Self {
        let rows: Vec<T> = iter.into_iter().collect();
        if rows.len() <= Self::SPILL {
            Self(Arc::new(Rows::Short(rows)))
        } else {
            Self(Arc::new(Rows::Long(Box::new(rows.into_iter().collect()))))
        }
    }
}

impl<'a, T: Clone> IntoIterator for &'a SharedVec<T> {
    type Item = &'a T;
    type IntoIter = Iter<'a, T>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

impl<T: Clone> IntoIterator for SharedVec<T> {
    type Item = T;
    type IntoIter = std::vec::IntoIter<T>;

    fn into_iter(self) -> Self::IntoIter {
        match Arc::unwrap_or_clone(self.0) {
            Rows::Short(rows) => rows.into_iter(),
            Rows::Long(rows) => (*rows).into_iter().collect::<Vec<_>>().into_iter(),
        }
    }
}

/// Iterator over a [`SharedVec`], oldest first; `.rev()` walks newest first.
pub enum Iter<'a, T: Clone> {
    Short(std::slice::Iter<'a, T>),
    Long(imbl::vector::Iter<'a, T, imbl::shared_ptr::DefaultSharedPtr>),
}

impl<'a, T: Clone> Iterator for Iter<'a, T> {
    type Item = &'a T;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Short(rows) => rows.next(),
            Self::Long(rows) => rows.next(),
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        match self {
            Self::Short(rows) => rows.size_hint(),
            Self::Long(rows) => rows.size_hint(),
        }
    }
}

impl<T: Clone> DoubleEndedIterator for Iter<'_, T> {
    fn next_back(&mut self) -> Option<Self::Item> {
        match self {
            Self::Short(rows) => rows.next_back(),
            Self::Long(rows) => rows.next_back(),
        }
    }
}

impl<T: Clone> ExactSizeIterator for Iter<'_, T> {}

#[cfg(test)]
mod tests {
    use super::SharedVec;

    #[test]
    fn a_clone_shares_until_a_write() {
        let mut left = SharedVec::from_iter([1, 2]);
        let right = left.clone();
        left.push_back(3);
        assert_eq!(left.to_vec(), vec![1, 2, 3]);
        assert_eq!(right.to_vec(), vec![1, 2]);
    }

    #[test]
    fn a_long_list_spills_and_keeps_order_and_snapshots() {
        let mut list = SharedVec::default();
        let mut snapshots = Vec::new();
        for n in 0..200 {
            list.push_back(n);
            if n % 50 == 0 {
                snapshots.push(list.clone());
            }
        }
        assert_eq!(list.to_vec(), (0..200).collect::<Vec<_>>());
        assert_eq!(list.iter().next_back(), Some(&199));
        assert_eq!(list.last(), Some(&199));
        assert_eq!(list.first(), Some(&0));
        for (i, snapshot) in snapshots.iter().enumerate() {
            assert_eq!(snapshot.len(), i * 50 + 1);
        }
        list.retain(|n| n % 2 == 0);
        assert_eq!(list.len(), 100);
        assert!(list.contains(&198));
        assert!(!list.contains(&199));
    }

    #[test]
    fn insert_once_keeps_order_short_and_long() {
        let mut list = SharedVec::default();
        // 0, 7, 14, ... mod 200: mostly out of order, past the spill.
        for step in 0..200u32 {
            list.insert_once((step * 7 % 200, step), |row| row.0);
        }
        list.insert_once((50, 999), |row| row.0);
        let keys: Vec<u32> = list.iter().map(|row| row.0).collect();
        assert_eq!(keys, (0..200).collect::<Vec<_>>());
        assert!(list.iter().all(|row| row.1 != 999), "a repeat adds nothing");
    }
}

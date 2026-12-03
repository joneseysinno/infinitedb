//! A row list for values inside `imbl` maps.
//!
//! `imbl` copies a whole B-tree leaf (up to 64 entries) the first time a
//! shared snapshot is written to. With `Vec` values that copy allocates once
//! per entry; with `imbl::Vector` values each list costs a full chunk even
//! with one row (about 12× the memory of a `Vec` on 700k single-row lists).
//! `SharedVec` clones as a refcount bump. A write copies only the one list it
//! touches, and only while a published snapshot still shares it.

use std::ops::{Deref, DerefMut};
use std::sync::Arc;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SharedVec<T>(Arc<Vec<T>>);

impl<T> Default for SharedVec<T> {
    fn default() -> Self {
        Self(Arc::new(Vec::new()))
    }
}

impl<T> Deref for SharedVec<T> {
    type Target = Vec<T>;

    fn deref(&self) -> &Vec<T> {
        &self.0
    }
}

impl<T: Clone> DerefMut for SharedVec<T> {
    fn deref_mut(&mut self) -> &mut Vec<T> {
        Arc::make_mut(&mut self.0)
    }
}

impl<T: Clone> SharedVec<T> {
    pub fn push_back(&mut self, value: T) {
        Arc::make_mut(&mut self.0).push(value);
    }
}

impl<T> FromIterator<T> for SharedVec<T> {
    fn from_iter<I: IntoIterator<Item = T>>(iter: I) -> Self {
        Self(Arc::new(iter.into_iter().collect()))
    }
}

impl<'a, T> IntoIterator for &'a SharedVec<T> {
    type Item = &'a T;
    type IntoIter = std::slice::Iter<'a, T>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.iter()
    }
}

impl<T: Clone> IntoIterator for SharedVec<T> {
    type Item = T;
    type IntoIter = std::vec::IntoIter<T>;

    fn into_iter(self) -> Self::IntoIter {
        Arc::unwrap_or_clone(self.0).into_iter()
    }
}

#[cfg(test)]
mod tests {
    use super::SharedVec;

    #[test]
    fn a_clone_shares_until_a_write() {
        let mut left = SharedVec::from_iter([1, 2]);
        let right = left.clone();
        left.push_back(3);
        assert_eq!(&left[..], &[1, 2, 3]);
        assert_eq!(&right[..], &[1, 2]);
    }
}

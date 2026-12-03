//! Trie of cells over vector keys.
//!
//! A full cell splits by extending one lane one bit. The lane is the one with
//! the widest occupied spread (both next-bits present, and the larger minority).
//! A leaf's cell key is the longest common prefix of its records, so the cell
//! is the tightest cell that contains them.

use crate::key::{Lane, VectorKey};
use crate::scalar::{common_prefix, prefix_overlap};

#[derive(Clone, Debug)]
pub struct Trie {
    budget: usize,
    root: Cell,
}

#[derive(Clone, Debug)]
struct Cell {
    key: VectorKey,
    items: Vec<VectorKey>,
    children: Vec<Cell>,
}

impl Trie {
    pub fn new(budget: usize) -> Self {
        Self {
            budget: budget.max(1),
            root: Cell {
                key: VectorKey { lanes: Vec::new() },
                items: Vec::new(),
                children: Vec::new(),
            },
        }
    }

    pub fn insert(&mut self, key: VectorKey) {
        if self.root.key.lanes.is_empty() {
            self.root.key = empty_like(&key);
        }
        insert_cell(&mut self.root, key, self.budget);
    }

    pub fn leaves(&self) -> Vec<(VectorKey, Vec<VectorKey>)> {
        let mut out = Vec::new();
        walk(&self.root, &mut out);
        out
    }

    /// Keys whose cell overlaps `query` (either key is a prefix of the other).
    pub fn candidates(&self, query: &VectorKey) -> Vec<VectorKey> {
        let mut out = Vec::new();
        collect(&self.root, query, &mut out);
        out
    }
}

fn empty_like(key: &VectorKey) -> VectorKey {
    VectorKey {
        lanes: key.lanes.iter().map(|_| Lane::empty(false)).collect(),
    }
}

fn insert_cell(cell: &mut Cell, key: VectorKey, budget: usize) {
    if cell.children.is_empty() {
        cell.items.push(key);
        tighten(cell);
        if cell.items.len() > budget {
            split(cell, budget);
        }
        return;
    }
    if let Some(child) =
        cell.children.iter_mut().find(|child| {
            child.key.lanes.iter().zip(key.lanes.iter()).all(|(c, k)| {
                c.len_bits <= k.len_bits && (0..c.len_bits).all(|i| c.bit(i) == k.bit(i))
            })
        })
    {
        insert_cell(child, key, budget);
    } else {
        cell.items.push(key);
        tighten(cell);
    }
}

fn tighten(cell: &mut Cell) {
    if cell.items.is_empty() {
        return;
    }
    let mut acc = cell.items[0].clone();
    acc.lanes.iter_mut().for_each(|lane| lane.closed = false);
    for item in cell.items.iter().skip(1) {
        if let Some(prefix) = common_prefix(&acc, item) {
            acc = VectorKey {
                lanes: prefix.lanes,
            };
        }
    }
    cell.key = acc;
}

fn split(cell: &mut Cell, budget: usize) {
    let Some(lane) = widest_lane(cell) else {
        return;
    };
    let len = cell.key.lanes[lane].len_bits;
    let mut zeros = Vec::new();
    let mut ones = Vec::new();
    let mut rest = Vec::new();
    for item in cell.items.drain(..) {
        if item.lanes[lane].len_bits <= len {
            rest.push(item);
            continue;
        }
        if item.lanes[lane].bit(len) {
            ones.push(item);
        } else {
            zeros.push(item);
        }
    }
    if zeros.is_empty() || ones.is_empty() {
        cell.items = rest;
        cell.items.extend(zeros);
        cell.items.extend(ones);
        tighten(cell);
        return;
    }
    cell.items = rest;
    for group in [zeros, ones] {
        let mut child = Cell {
            key: empty_like(&group[0]),
            items: group,
            children: Vec::new(),
        };
        tighten(&mut child);
        if child.items.len() > budget {
            split(&mut child, budget);
        }
        cell.children.push(child);
    }
}

fn widest_lane(cell: &Cell) -> Option<usize> {
    let items = &cell.items;
    let lanes = cell.key.lane_count();
    if lanes == 0 {
        return None;
    }
    let mut best: Option<(usize, usize)> = None;
    for lane in 0..lanes {
        let len = cell.key.lanes[lane].len_bits;
        let mut zeros = 0;
        let mut ones = 0;
        for item in items {
            if item.lanes[lane].len_bits <= len {
                continue;
            }
            if item.lanes[lane].bit(len) {
                ones += 1;
            } else {
                zeros += 1;
            }
        }
        let spread = zeros.min(ones);
        if spread > 0 && best.map(|(_, s)| spread > s).unwrap_or(true) {
            best = Some((lane, spread));
        }
    }
    best.map(|(lane, _)| lane)
}

fn walk(cell: &Cell, out: &mut Vec<(VectorKey, Vec<VectorKey>)>) {
    if !cell.items.is_empty() {
        out.push((cell.key.clone(), cell.items.clone()));
    }
    for child in &cell.children {
        walk(child, out);
    }
}

fn collect(cell: &Cell, query: &VectorKey, out: &mut Vec<VectorKey>) {
    if !cell.key.lanes.is_empty() && !prefix_overlap(&cell.key, query) && !cell.items.is_empty() {
        return;
    }
    for item in &cell.items {
        if prefix_overlap(item, query) {
            out.push(item.clone());
        }
    }
    for child in &cell.children {
        if child.key.lanes.is_empty() || prefix_overlap(&child.key, query) {
            collect(child, query, out);
        }
    }
}

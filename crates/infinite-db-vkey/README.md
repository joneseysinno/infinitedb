# infinite-db-vkey

Axis-agnostic vector keys: one bit-string lane per axis, a trie, and
serialization orders (`TrieDfs`, `Morton`, `Hilbert`, `Pessimal`).

This crate does not know about claims. InfiniteDB uses it for place keys.
`Order::Hilbert` and `Order::Pessimal` change the order of blocks, not which
claims a query returns.

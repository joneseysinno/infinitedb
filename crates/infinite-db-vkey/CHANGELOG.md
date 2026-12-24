# Changelog

## 0.6.1

- A `Trie` cell never keeps more than its budget of keys that differ. Keys
  that fit none of the cells already split used to stay in the parent, and
  every query and removal read through them. Answers are the same.
- `Trie::candidates_in`: the keys whose cell meets a box.

## 0.6.0

- `CodecError` and `MeasuredError` are `#[non_exhaustive]`.

Fixes from audit M2 to M5. Breaking for callers on 0.5.0, so the version
is now 0.6.0; `infinite-db` and `infinite-db-reader` require it.

- `Lane::from_bools` past `Lane::MAX_BITS` (65,535) bits panics instead of
  wrapping the length through `as u16`, and `Lane::push_bit` on a full lane
  panics instead of overwriting the last bit. `Lane::try_from_bools` and
  `Lane::try_push_bit` return `LaneTooLong` instead (audit L5).
- `structural::concat` builds the joined lane once instead of pushing bit by
  bit (audit L5).

- Box queries match keys whose lanes are longer than 64 bits (M2). The
  scalar, SoA, x86, and NEON paths all handle them; `LaneBatch` gains a
  `spill` field for the bytes past 64 bits.
- `Trie::insert` returns `Result<(), LaneCountMismatch>` instead of
  panicking when a key's lane count differs from the trie's (M3).
  `Trie::lane_count` reports it, and `remove` of a mismatched key returns
  `false`.
- Lane equality and hashing use only the bits inside `len_bits` (M4).
  `encode` writes the canonical form, `decode` canonicalizes and rejects a
  spill shorter than the length needs (`BadSpill`). `Lane::canonical`,
  `Lane::is_canonical`, and `Lane::masked_bits` are new.
- `encode_measured` and `encode_measured_mapped` return
  `Result<Lane, MeasuredError>` (M5). NaN is `MeasuredError::NotANumber`
  instead of a key that sorts arbitrarily; infinities clamp to the axis
  ends.

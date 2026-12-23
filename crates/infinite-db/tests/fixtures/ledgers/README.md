Small ledgers written by each published version, for `tests/upgrades.rs`.

Each had four runs of the program. A run opened the database and one session
and made three commits. Commit `n` (0 to 11) wrote node 1 with payload `n`
and node `100 + n` with payload `n`. The last run was not reopened, so its
session log is still there.

Add one for every release. Never regenerate an old one: that it was written
by the old build is the point.

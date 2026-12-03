# Sync ledger (0.5.1)

Rows classified `sync` in `docs/spec_ledger.md`. Replication is out of 0.5.0 (D-050-3). These cases are the 0.5.1 work: a two-node merge, and a conflict that is still there after restart.

| file | test | status | task | note |
|---|---|---|---|---|
| server_phase_d | two_node_sync_merge | sync | 0.5.1 | D-050-3 |
| server_phase_d | conflict_survives_restart | sync | 0.5.1 | D-050-3: ConflictQueue |

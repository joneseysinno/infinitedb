# Results, 2026-12-24

infinite-db main at `d210e0e` (0.7.0 and reader 0.3.0, unpublished), one cloud
machine with 4 CPUs, 15 GB of memory and a virtual disk. Mostly single runs:
trust the growth and the yes/no answers more than exact times.

**Update, same day.** The four problems under "Wrong or lost data", the 44 ms
wait and the commit freezes are fixed (D-050-74 to D-050-79). The text below
is as measured before. The same commands afterwards, single runs:

| Test | Before | After |
| --- | --- | --- |
| Full disk, room again, carry on (12 MB) | 11,712 of 82,355 claims lost | 0 of 78,162 |
| Bit flips in shard logs, unreported harm | 29 of 48 | 0 of 48, all refused |
| Company 0 asks for company 1's claim | gets it | gets nothing |
| Edit after a day-fast clock | hidden | seen |
| One lookup over TCP | 44 ms | 0.09 ms |
| Longest pause, 70,000 one-session commits | 411 ms | 34 ms |

**Sixth update: before going online, 2026-12-30** (0.8.0, D-050-98 to D-050-100).
`stress plug`, 300 rounds of each kind, the same seeds before and after:

| | Rounds that lost something, before | After |
| --- | --- | --- |
| Power cut while writing | 0 | 0 |
| Crash, restart, then a power cut | 136 | 0 |
| One fsync fails, later a power cut (pages of 128 bytes) | 6 | 0 |

`stress batch`, a million claims while four people save 5 ms apart. Nothing was
lost. Single runs:

| Claims a commit | Slowest save of the others | Loading | Memory after |
| --- | --- | --- | --- |
| None loaded | 7 to 15 ms | | 17 MiB |
| 1,000 | 33 ms | 5.7 s | 696 MiB |
| 10,000 | 80 ms | 3.7 s | 708 MiB |
| 1,000,000 | 2,616 ms | 3.7 s | 1,127 MiB |
| 1,000, small server | 176 ms | 7.9 s | 302 MiB |

`stress swap`: a shard log or a block of another database, copied by hand over one
of this database, is read as its own: the files say which shard they are of and not
which database. Other files change nothing. An encrypted database refuses the log
and sets the block aside, because each database has its own key.

Also run again: 200 kills, 60 model seeds, `damage 3` and both full disk tests. No
commit was lost and no damage went unreported.

**Second update: the noisy company** (D-050-80, D-050-81). 1,000 companies,
one of them writing flat out; the slowest 1 in 100 requests of the others, in
ms. `stress block` first staggers the companies now, see below.

| | Before | After |
| --- | --- | --- |
| Shared database, lookups | 1,280 | 2.4 to 2.7 |
| Shared database, saves | 1,353 | 26 to 50 |
| A database each, lookups | 2.3 | 2.2 |
| A database each, saves | 18 | 9 |

Before is one run, after two on the shared database and one on the other. With
200 companies the shared database stalled as long (1,206), so its size and
memory were not the cause: blocks were written inside the commits.

With a database each, finding 7 below was wrong to blame the noisy company. The
same slow saves came with no noise at all: 100 fresh databases saving at the
same rate all reached their first checkpoint in the same instant. The bench now
starts them at different points.

**Fifth update: saved catalogues** (D-050-88). `CATALOGUE=1 stress starve N
1024`, kept, then `stress reopen` in a fresh process. One run each, files in the
system's cache.

| Links | In the logs | Open | Memory after it |
| --- | --- | --- | --- |
| 1 million | 63 MB | 0.6 s | 491 MiB |
| 4 million | 0.5 MB | under 0.05 s | 19 MiB |
| 4 million, catalogues off | 0.5 MB | 4.3 s | 3,229 MiB |
| 16 million | 42 MB | 0.8 s | 417 MiB |

What an open costs follows what is still in the logs, not the number of links.
With the system's cache emptied first the opens took 0.6, 0.1 and 0.8 s.

| 4 million links, after the open | Off | On |
| --- | --- | --- |
| A link by id, p50 / p99 | 0.005 / 0.011 ms | 0.108 / 0.176 ms |
| The links of a node, p50 / p99 | 0.003 / 0.005 ms | 0.321 / 0.492 ms |
| Loading them (1 GiB budget) | 18 s | 20 s |

The catalogues of 3.7 million links took 376 MB beside 176 MB of blocks. The
model checker (`stress truth`) compared 28 million answers over 860 seeds with
the option turned on and off at random and found no difference. An earlier run
found one: a new link was hidden from its nodes when the filter of edited links
was wrong about it. `stress kill 300` lost no commit.

**Fourth update: opening** (D-050-87). `stress starve 4000000 0`, kept, then
`stress reopen` in a fresh process with the files in the system's cache.

| 4 million links, reopen | Before | After |
| --- | --- | --- |
| 4 CPUs, middle of 3 runs | 22.3 s | 3.9 s |
| One CPU, one run | 35.1 s | 11.2 s |
| 4 CPUs, 512 MiB budget, one run | 29.7 s | 9.4 s |

Peak memory is the same within 3% (3.1 GB; 2.9 to 3.0 GB with the budget).

**Third update: connections, memory and large data** (D-050-82 to D-050-85,
reader D-R19). The whole stress test was run again. Single runs unless noted.

| Test | Before | After |
| --- | --- | --- |
| 200 silent connections, then a new one | kept out | answered at once |
| 1 million links, peak memory | 3.2 GB | 1.3 GB |
| 4 million links, memory | 9.6 GB | 4.0 GB |
| 4 million links, reopen | 36 s | 21 s |
| 1 million links, 256 MiB budget | 1.7 GB | 1.0 GB |
| `traverse`, one edge with 20,000 ends | 28 s | 7 ms |
| Loading a chart of 160,000 places | 13 s | 3.9 s |
| `center_periphery`, ring of 4,000 | 11.6 s | 0.23 s |
| `staleness_closure`, bad id order, chain of 6,250 | 60 s | 0.1 s |
| `strong_components` and the like, 2,000 ends | 0.4 to 1.2 s | 1 ms |
| `EndScopeSource`, links on links, 4,000 levels | 270 ms | 6 ms |
| `compose`, 2,000 bindings | 36 ms | 11 ms |
| Worst workload the reader search found | 83 times calm | 6 times |
| Steady one-claim commits, slowest 1 in 100 under 100 ms up to | 500/s | 3,000/s |

New errors this run found, now fixed:

- **Closing a database left its shard I/O threads running.** A run that opened
  and closed some thousands ran out of threads and aborted.
- **One commit read the whole log of an earlier large load** before deleting
  it: 0.5 to 0.7 s.
- **A block could begin just before a checkpoint**, which then waited for it with
  every commit behind it: 0.3 to 0.9 s. Now the slowest of a million sensor
  readings takes 15 to 50 ms.

Correctness: 43.8 million answers match the model, 6.6 million of them on the
final code. 200 kills lose no acked commit. A full disk loses nothing. The new
reader algorithms gave the old answers on 14,000 random graphs and trees.

Left as they are: `center_periphery` on a ring walks from every node, and
`clique_expand` writes n² edges because that is what it is asked for. Memory is
still the ceiling, at about 1 KB a link. An open small ledger costs 2.8 MB.

## Wrong or lost data

1. **A full disk can lose saved commits for good.** `Shard::seal` takes the
   claims out of the tail (`shard.rs:172`) before it writes the block (`:176`)
   and does not put them back when the write fails. If the program carries on
   once there is room, a later seal truncates the log that still held them.
   11,765 of 82,355 acked claims were missing, 11,712 after a restart.
   Restarting before the next seal keeps everything.
   Replay: `full_disk.py recover 12m`.
2. **Shard logs have no checksum.** `load_shard_tolerant` accepts any record
   that still decodes (`write_queue.rs:85`). Of 48 single-bit flips, 26 were
   read back as true with changed content and 3 hid a claim, none reported;
   11 were refused and 8 did no harm. Sealed blocks do report damage. Two of 6
   flips in `branches/registry.bin` lost the branch silently.
   Replay: `stress damage 3`.
3. **On a shared database the server lets any company read by id.**
   `Request::Fetch` (`server/api.rs:172`) never looks at the grants. Writes are
   refused correctly. The other read requests make no grant check in the code
   either; only `Fetch` was tried. Replay: `stress block 100 shared`.
4. **A clock that was once ahead hides later edits.** After one commit with the
   clock a day fast, new sessions stamp behind it: `commit` returns ok, lists
   the id in `superseded`, and reads keep the older edit until real time
   catches up. Replay: `stress clock` with `SHIFT=86400`, then `SHIFT=0`.

## Speed

5. **Every server request waits 44 ms.** A reply is written as a length and then
   a body (`server/tcp.rs:55`) with Nagle's algorithm on, so the body waits for
   the client's delayed ACK. With quick ACKs the same lookup takes 0.09 ms.
6. **Commits freeze when each has its own session.** A checkpoint reads and
   deletes every finished session log while it holds the commit gate
   (`write.rs:1271`). 70,000 commits took 55 s, with a freeze of 0.3 to 0.4 s
   about every 3 s; one shared session took 16 s with none over 20 ms. Larger
   ledgers froze for up to 1.0 s. Replay: `stress freeze 70000`.
7. **A noisy company slows the others.** 1,000 databases on one runtime, one of
   them writing flat out: the slowest 1 in 100 lookups went from 2.2 to 57 ms and
   saves from 3.3 to 160 ms. In one shared database the slowest 1 in 100 were
   above 1 s even without the noise. 200 silent connections stop new ones for
   that server; other companies' servers are not affected.
8. **Quadratic or close to it:**

| Where | Measured |
| --- | --- |
| `traverse` over one big hyperedge (infinite-db) | 20,000 ends: 28 s |
| Loading one chart (infinite-db) | 160,000 places: 13 s, x^1.8 |
| `boundary_summary` on a deep tree | 2,000 levels: 0.43 s a call |
| `center_periphery` | ring of 4,000: 11.6 s |
| `staleness_closure`, bad id order | 100,000 users and a chain of 6,250: 60 s |
| `strong_components`, `bfs`, `dijkstra`, `constellations` on one hyperedge | 2,000 ends: 0.4 to 1.2 s |
| `project` (zoom) on a deep tree | 2,000 levels: 0.33 s |
| `laminar_zoom` | 1,000 blobs: 0.34 s |
| `EndScopeSource::load`, links on links | 4,000 levels: 0.27 s |
| `compose` | 2,000 bindings: 36 ms, x^1.7 |

## Size

- Memory is the ceiling: 4 million links took 9.6 GB (8.8 GB after a reopen,
  which took 36 s), about 2.3 KB a link against about 90 B on disk.
- `memory_budget` of 256 MiB took 1 million links from 3.2 to 1.7 GB. It limits
  some caches, not the total.
- An open 1,000-claim ledger costs 3.5 MB, so 1,000 companies need 3.5 GB.
- With the disk full the database does not open, not even to read.
- Chart specs are not stored: a program must admit its charts at every open, or
  its places are refused.

## What held up

- 4.9 million answers checked against the model across random edits, deletes,
  cuts, branches, merges, splits, compactions and restarts: no difference.
- 200 kills at random moments: no acked commit lost, no half commit.
- Lookup of one id: 0.002 ms at 100,000 claims, 0.007 ms at 4 million.
- 2 million sensor readings in 8 windows: the write rate did not fall.
- One changed cell with 100,000 dependents: the standing rule turned them all
  in 93 ms.
- The worst-case search on infinite-db found nothing beyond 3 times the calm
  cost (213 workloads, two seeds). On the reader it reached 75 to 83 times, with a
  big hyperedge under `strong_components` and a deep tree under
  `boundary_summary`.

## Not covered

Power cuts were not tried here; `tests/crash_checkpoint.rs` simulates them. A
disk that fills during a shard split alone, a large server and a real disk are
also untested. The recipes are replay commands, not yet regression tests: those
belong with each fix.

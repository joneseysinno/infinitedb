# infinite-db-ifcbench

`ifcbench` is a command-line benchmark for infinite-db. It reads an IFC
(STEP, ISO 10303-21) building model, turns every instance into a claim, writes
chosen subsets ("cuts") into fresh databases, and times the writes and the
reads. It is not published.

```sh
cargo build --release -p infinite-db-ifcbench
B=target/release/ifcbench
$B inspect model.ifc                     # types, storeys, cut sizes
$B bench   model.ifc --json results.json # every default cut
$B bench   model.ifc --cuts pct:25 --sessions 1,2,4 --no-reads
$B bench   model.ifc --cuts all --sessions 4 --reverse-index rooted  # reverse rows for rooted kinds only
$B bench   model.ifc --cuts all --sessions 4 --index-partitions 8 --no-reads  # index threads
$B convert model.ifc ./db --cut storey:largest   # keep a database
$B export  ./db rebuilt.ifc                       # STEP text back out of it
$B open    ./db model.ifc --block-cache 64m       # reopen: time, RSS, live heap, cold/warm fetch
```

Results for a 64 MB hospital model are in [RESULTS.md](RESULTS.md).

## How IFC becomes claims

| IFC | infinite-db |
|---|---|
| one instance `#12= IFCWALL(...)` | one claim |
| IfcRoot GlobalId (22 chars, 128 bits) | the claim id, decoded bit for bit into `NodeId` |
| an instance with no GlobalId (point, face, placement) | id = hash(file content, `#n`), or with `--ids sequential` = file-hash prefix in the high 64 bits and `#n` in the low 64 |
| type name (`IFCWALLSTANDARDCASE`) | `Kind` |
| rooted object / resource | scope 1 / scope 2 |
| each `#n` reference | a Head endpoint, with the attribute as its role (`relating_structure`, `related_elements`, ... for the common relationships, `aN` otherwise) |
| the instance itself | the Tail endpoint `self`, so the claim is a directed hyperedge and `incident(x, Head)` answers "who references x" |
| `#n` | tag 1 |
| storey the element sits on (containment and aggregation) | tag 2 |
| the argument text | the payload, byte for byte |

Because the payload and the type are kept exactly, the STEP text of a cut
can be rebuilt from a scan of the database. Every bench run does this and
compares hashes (`rebuild STEP text from scan + compare ... identical=true`).
IFC objectified relationships (`IfcRelContainedInSpatialStructure` and the
rest) are already n-ary edges, so they map onto claims with many endpoints
without any reshaping.

A GlobalId that appears twice in a file (it happens in exported models) would
otherwise read as two revisions of one claim. The later instance gets a
hashed id instead, and `load` prints how many there were.

## Cuts

| cut | what it selects |
|---|---|
| `all` | every instance |
| `pct:<p>` | the first p% of instances in file order |
| `rooted` | IfcRoot objects only (have a GlobalId) |
| `resources` | everything without a GlobalId |
| `props` | property sets, properties, quantities and `IfcRelDefinesByProperties` |
| `kind:<TYPE>` | one type, e.g. `kind:IFCCARTESIANPOINT` |
| `storey:<s>` | one floor: its elements, the relationships that name them, and everything those reach by reference. `s` is `largest`, an ordinal, or a name |

## What a bench run measures

Writes, per cut and per `--sessions` value, into a new database:

- convert time (instances to `Claim` values)
- ingest wall time, claims/s and source MB/s, with each writer thread
  committing `--batch` claims at a time
- per-batch assert time and commit latency (p50, p99, max), and the commit
  median in the first and last tenth of the run, which shows whether commits
  slow down as the ledger fills
- bytes on disk and resident memory per claim, peak RSS
- close (checkpoint) time, reopen time, and a check that every id and a
  sample payload come back after reopen

Reads, on the same database after the ingest:

- `fetch_latest` by id, verifying the payload
- `incident(x, Head)`: who references x, verifying the source is found
- `find_by_tag` on the STEP number (point lookup through the tag index)
- `live_ids` for the three most common types and the rarest
- one floor: `find_by_tag` on the storey tag, then a breadth-first walk over
  the references with `fetch_latest`
- a full `query` scan of both scopes, and the STEP rebuild check
- `seal`, then `presence` and `fetch_latest` through the sealed cut
- `fetch_latest` from `--read-threads` threads at once

Peak RSS is reset per cut through `/proc/self/clear_refs`, so the memory
numbers are only meaningful on Linux.

## Getting a big IFC file

Public sample models live in the
[opensourceBIM/TestFiles](https://github.com/opensourceBIM/TestFiles) and
[buildingSMART/Sample-Test-Files](https://github.com/buildingSMART/Sample-Test-Files)
repositories. The results here use `TestData/data/HITOS_070308.ifc` from the
first (64 MB, 1.1 million instances, IFC2X3, an ArchiCAD export of a
hospital):

```sh
git clone --filter=blob:none --no-checkout https://github.com/opensourceBIM/TestFiles
git -C TestFiles show HEAD:TestData/data/HITOS_070308.ifc > HITOS_070308.ifc
```

# infinite-db-stress

Pushes infinite-db and its reader until something gives. Not published. Every
run is made from a seed, so a finding can be replayed.

Build with `cargo build --release -p infinite-db-stress`, then:

| Command | What it does |
| --- | --- |
| `stress ladder all` (or `hub,chart`) | Each shape at n, 2n, 4n; prints the slope (1 linear, 2 quadratic) and flags the bad ones |
| `stress truth 1 30 300` | Random operations checked against a simple model: first seed, seeds, steps |
| `stress world celebrity 1000000` | A made-up world: `celebrity`, `heartbeat`, `encyclopedia`, `city`, `domino` |
| `stress knee 16` | One-claim commits at a fixed, rising rate |
| `stress stall 200000`, `stress freeze 70000` | Which commits are slow, and under which options |
| `stress kill 200` | Kill the writer at random moments and check every commit |
| `stress plug plug.so 300` | Power cuts, a crash before a power cut, and an fsync that fails, at chosen moments. Build the shim first: `cc -shared -fPIC -o plug.so scripts/plug.c -ldl`. `SEED=n` with 1 round replays one |
| `stress batch 1000000 10000` | Claims in all, claims a commit, while four people work; `SMALL=1` for the options of a small server |
| `stress swap` | Put each file of one database into another |
| `stress damage 3` | Flip a bit in, or cut short, each kind of file |
| `scripts/full_disk.py full 12m target/release/stress` | Fill a small disk (root) |
| `scripts/full_disk.py recover 7m target/release/stress` | Fill it, make room, carry on, restart (root) |
| `stress clock DIR N` with `scripts/clock.c` | One commit under a shifted clock |
| `stress starve 1000000 256` | Links loaded, under a memory budget in MiB; `KEEP=1` keeps the files |
| `stress reopen DIR 0 1000000` | Open what `starve` kept, then look links up |
| `stress block 1000 each` (or `shared`) | Companies on one server, one of them noisy |
| `stress search core 3 1` (or `reader`) | Breed the worst workload: minutes, seed |

`CATALOGUE=1` runs `starve` and `reopen` with saved catalogues (D-050-88).

`cargo test -p infinite-db-stress` runs a few seeds of the truth checker.
The first results are in [RESULTS.md](RESULTS.md).

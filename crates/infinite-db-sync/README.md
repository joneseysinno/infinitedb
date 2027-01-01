# infinite-db-sync

Keeps an [infinite-db](../infinite-db) database in step with its copy on an
[infinite-db-server](../infinite-db-server). Each computer has its own database
and works without the network. When there is one, it sends what it saved and gets
what the others saved.

```rust
// Once per computer: trade the administrator's code for a login, and keep it.
let login = Remote::enrol("https://sync.example.com", "the-code")?;

let mut connector = Connector::new(Remote::connect("https://sync.example.com", &login)?);
let db = Arc::new(InfiniteDb::open("/data/project-1042")?);
connector.keep("project-1042", db, "/data/project-1042.sync")?;
for (name, outcome) in connector.sync_all() {
    // Tell the person, or try again later.
}
```

## What the program decides

- **Which databases a computer keeps.** Only those named with `keep` are synced.
- **When.** Call `sync` after a save, on a timer, or when `Link::wait` says that
  something is new. It blocks, so give it a thread. The program may go on reading
  and saving meanwhile.
- **Who wins.** When two people changed the same record, both edits are kept and
  the newer one is the latest. infinite-db does not settle it. The program finds
  such records, and writes a new save that settles them.
- **Files.** `put_file` and `get_file` carry the bytes. Which files to fetch, and
  where to keep them, is up to the program.

## One local database, several on the server

A program may keep everything in one database here and have parts of it in
databases of their own on the server, for example one for each project, so that a
project can be shared without the rest. Open each link with `Link::open_part` and
give it a `Choice`, which the program writes:

- **`send`** is given each save and answers which claims of it belong in that
  part. It may add earlier claims, for a record that joins the part later.
- **`receive`** is given each save that comes and answers which claims to store.
  Refuse there whatever the part should not touch: others can write to it.

All links of one database share one `SharedJournal`, and each has a folder of its
own. Only what this computer wrote is sent, so what came for one part never goes
on to another. A save that is in several parts is one save in each.

## What it takes care of

- **A save travels whole**, is stored whole, and is one save in the history of
  every copy.
- **A lost answer does no harm.** The same push goes again under the same name.
- **Nothing is forgotten when the server is put back from a backup.** The server's
  database then has a new edition, and every computer sends again what it has.

## What the program should show

| | |
| --- | --- |
| `SyncReport::waiting` | Saves that are only on this computer. |
| `SyncReport::refused` | A save the server did not take, and why. It and the later ones wait, and every sync tries again. |
| `SyncReport::clock_ahead_ms` | This computer's clock against the server's. A save dated more than five minutes ahead waits until its time comes. |
| `SyncError::Copied` | This database is a copy of one that has synced since, such as a copied laptop or an old backup. It may not send. Make a new database, sync it, and save there what `Link::unsent` lists. |

Never copy a database folder to a second computer to work on both. Give the second
one an empty folder: the first sync fills it.

## From the command line

```sh
infinite-db-sync enrol https://sync.example.com CODE laptop.login
infinite-db-sync sync https://sync.example.com laptop.login project-1042 ./project-1042 --follow
```

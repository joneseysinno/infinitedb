# infinite-db-server

Keeps the shared copies of many [infinite-db](../infinite-db) databases. Programs
embed infinite-db, work without the network, and sync here with
[infinite-db-sync](../infinite-db-sync). The server knows databases, logins and
saves. What is in them, and who wins when two people changed the same thing, is
for the program.

```sh
infinite-db-server init /data admin.login
infinite-db-server serve /data --listen 127.0.0.1:8420 --backups /backups

infinite-db-server admin https://sync.example.com admin.login create project-1042
infinite-db-server admin https://sync.example.com admin.login code "Ann's laptop" project-1042
```

The last line prints a code. Ann's computer trades it for a login of its own, once
and within a day. Programs can do the same over HTTP: the requests are listed in
[`protocol.rs`](../infinite-db-sync/src/protocol.rs).

**It speaks plain HTTP.** Put something that speaks HTTPS in front of it, such as
Caddy, on the same machine, and let nothing else reach it. [`deploy`](../../deploy)
does that, with backups and updates, on one small server.

## Programs without a database of their own

A script, a spreadsheet or a program in another language reads and saves records as
JSON, over the same address. [WEB.md](WEB.md) shows how.

```sh
infinite-db-server admin https://sync.example.com admin.login token "Beam list" project-1042:read
```

## Letting a company look after its own

A name that ends in `-*` is a group: every database whose name starts so, those
made later too.

```sh
infinite-db-server admin https://sync.example.com admin.login code "Acme's office" 'acme-*'
```

A login that may write a group can, without an administrator, make databases in
it (`PUT /v1/db/acme-project-7`), let somebody into one of them
(`POST /v1/db/acme-project-7/codes`), list who was let in, and shut them out. It
cannot see that other databases exist.

## What it checks

1. **One login per computer or program.** The server keeps a digest of the secret.
2. **Revoked means out with the next request.** No restart.
3. **A login opens the databases it was given**, to read or to write. One it was not
   given looks like one that does not exist. Over HTTP, a login can also be limited
   to some spaces or kinds.
4. **Honest names.** A computer sends saves of its own database, and nobody else can
   send in its name.
5. **Honest clocks.** A save dated more than five minutes ahead of the server waits.
   `max_ahead_ms` of a database changes that.
6. **One writer at a time in each database.** A push is stored whole before the
   next begins, also when the server itself writes, with `Server::edit`.
7. **Limits** for the size of a request and for how much a login asks. One save has
   to fit in 64 MiB, and so does one file.
8. **Old copies.** A copied laptop, or one put back from a backup, is noticed when
   it sends, and may only receive.

A login for a part of a database does not hear when a record moves out of its
part: it goes on showing what it had.

## Backups

`admin ... backup NAME` copies a database while people work, and prints the folder.
Files that were put beside the database are in `/data/databases/NAME/files`. They
never change, so copying that folder is enough. Keep `/data/control.json` too: it
has the logins.

To put one back, stop the server and run:

```sh
infinite-db-server restore /data project-1042 /backups/project-1042-1798822800000
```

The old database stays beside the new one. Start the server and let the computers
sync. What was saved since the backup comes back from them, each other's saves as
well. When all have synced, run `admin ... recovered NAME`. Until then the server
does not check in whose name a save is, so do not leave it that way.

## Tests

`three_computers` lets three computers edit at random, crash, lose answers and have
wrong clocks, on a server that crashes too. `INFINITE_DB_SYNC_SEEDS=1-100` runs
more of them. `attacks` sends what a forger would, `recovery` stops the server in
the middle of things, and `network` runs the real program. `web` is for programs
without a database: what they see, what they may not, and two that save at once.

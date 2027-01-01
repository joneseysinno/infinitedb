# A sync server of your own

Everything to run [infinite-db-server](../crates/infinite-db-server) on one small
machine: HTTPS, restarts, security updates, nightly backups. GitHub builds the
server into an image, and the machine downloads it. Nothing is compiled there.

## What you need

1. A machine with **Ubuntu 24.04** and 2 GB of memory. On AWS Lightsail: Linux, OS
   Only, a dual-stack network.
2. A **fixed address**. On Lightsail, a static IP.
3. Ports **80 and 443** open. Port 80 is there to get the certificate.
4. An **empty disk** attached, for the data. It outlives the machine, and Lightsail
   encrypts it. setup.sh formats it, and only takes a disk with nothing on it.
   Without one, put `IDB_NO_DISK=1` after `sudo`.
5. **Automatic snapshots** switched on. They are the copies that are not on the
   machine, and on Lightsail they include the attached disk.

## Put it on

In a terminal on the machine (Lightsail: **Connect using SSH**):

```sh
curl -fsSL https://raw.githubusercontent.com/joneseysinno/infinitedb/main/deploy/setup.sh | sudo bash
```

It takes a few minutes and ends with the address, such as
`https://203-0-113-7.sslip.io`. That name works without buying one: sslip.io answers
with the address that is in the name. With a name of your own, point it to the
machine and run `infinite-db address sync.example.com`.

## Let a computer in

```sh
infinite-db create project-1042
infinite-db code "Ann's laptop" project-1042
```

The code works once, within a day. What Ann types is printed with it. Her computer
gets a login of its own, and `infinite-db revoke` shuts out that computer alone.

A script, Excel or a program in another language needs no copy of its own. Give it a
token: `infinite-db token "Beam list" project-1042:read`. What it can ask is in
[WEB.md](../crates/infinite-db-server/WEB.md).

`infinite-db help` lists the rest.

## When things go wrong

| | |
|---|---|
| A database is damaged, or somebody spoiled it | `infinite-db restore NAME` |
| The machine is gone | Make a new one from a snapshot, move the static IP to it, run `infinite-db after-snapshot` |
| The machine is gone, its disk is not | Attach the disk to a new machine, move the static IP to it, run setup.sh |
| An update does not work | It goes back to the version before by itself |

After the first two, let every computer sync. What they saved since the backup comes
back from them. Then run `infinite-db recovered NAME`: until then the server does not
check in whose name a save is.

Backups are made at 10:00 UTC, each is read through, and the newest seven are kept,
on the same disk. They help when a database is spoiled; the snapshots help when the
machine is. `infinite-db status` says when the last one was made.

## What is where

| | |
|---|---|
| `/srv/infinite-db/data` | the databases, and digests of the logins |
| `/srv/infinite-db/backups` | the nightly backups |
| `/srv/infinite-db/admin/admin.login` | opens everything; never leaves the machine |
| `/opt/infinite-db` | the settings |

[`test.sh`](test.sh) tries all of it with real containers, except what setup.sh does
to the machine itself: packages, the disk and the timer.

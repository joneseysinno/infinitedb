# Reading and saving over the web

For programs that have no infinite-db database of their own: a script, Excel, a
phone app. They ask the server and get JSON. A program that embeds infinite-db and
has to work without a connection should sync instead, with
[infinite-db-sync](../infinite-db-sync).

[`web.json`](web.json) describes every request (OpenAPI 3.1, also at
`/v1/openapi.json` on the server). [`examples/infinite_db.py`](examples/infinite_db.py)
is a small client in Python with nothing to install.

## Let a program in

```sh
infinite-db token "Beam list" project-1042:read --kinds beam     # on the server
```

That prints a token. The program sends it as `Authorization: Bearer ...`. Each
program gets its own, so that one can be shut out (`infinite-db revoke`) without the
others.

- `NAME:read` lets it read.
- `NAME:web` lets it save too. Computers that sync do not have this.
- `--spaces 1,2` and `--kinds a,b` show it only those. Anything else is answered as
  if it were not there.

**Give `:web` with care.** The server does not know the rules of the program whose
data it is, so it cannot check them. Keep a program to a kind of its own with
`--kinds`, and let it put its records *beside* those of others, with links to them.
If one program says that a beam is a W12 and another says W10, both stay, and a
person decides.

## Read

```sh
curl -H "Authorization: Bearer $TOKEN" \
  "https://sync.example.com/v1/db/project-1042/records?space=7&kind=beam"
```

| Path | Answers |
| --- | --- |
| `records?space=` with `kind=`, `tag=` and `value=` | a list, without the descriptions of kinds |
| `records/{id}` | one record |
| `records/{id}/history` | all its revisions |
| `records/{id}/links` | what links to it |
| `records/{id}/around?depth=2` | it and everything attached, in one request |
| `kinds?space=` | what the kinds mean |

Every answer has a `moment`. Ask again with `at=` and that moment, and the answer is
the same, a year later too. So a report made of ten requests is of one state of the
project, although people worked meanwhile. `at=` also takes a time in Unix
milliseconds: the project as it was on Friday at five.

## Names instead of bytes

To infinite-db a record is bytes. The program that writes them says once how they
read, and the server then answers everybody with names and values:

```json
{"kind": "beam", "value": {"mark": "B1", "size": "W10x22"}, "tags": {"floor": "2"}}
```

Without that, the record has `bytes` in base64. A program over the web describes its
own kinds with `PUT kinds`:

```json
[{"space": 7, "kind": "beam", "encoding": "json", "tags": {"1": "floor"}, "description": "One beam."}]
```

A program that embeds infinite-db can send the same, or save the description in its
own database, where it syncs like any record: see [`meaning.rs`](../infinite-db-sync/src/meaning.rs). That
also names the numbered fields of CBOR. Those are read only: `value` can be saved for
`json` and `utf-8`. CBOR over 1 MiB is shown as `bytes`.

Describe a kind as it will stay. The newest description is used for old records
too, so give a new field a new number.

## Save

```json
POST /v1/db/project-1042/changes
{
  "retry_key": "0b0e6a4e-5f0c-4a53-9d0e-6a1f6f3f7a10",
  "note": "from the Revit model",
  "changes": [
    {"id": "…", "space": 7, "kind": "beam", "based_on": "…", "value": {"size": "W10x30"}},
    {"space": 20, "kind": "revit.size", "value": {"size": "W12x26"},
     "links": [{"role": "says", "record": "…", "revision": "…"}]}
  ]
}
```

- **All or nothing.** One bad change, and none is saved.
- **Nobody is written over.** `based_on` is the `revision` that you read. If the
  record has another by now, the answer is 409 `conflict`. Read it again and decide.
  Without `based_on` the record has to be new.
- **Retry without fear.** When no answer comes, send the very same request again. The
  `retry_key` sees to it that it is saved once. Use a new key for each save.
- **A change is the whole record.** What you leave out is gone from it, and still in
  its history.

Computers that sync get these saves with their next sync. The note says which login
made each.

## Excel

The Python client writes CSV: `python3 infinite_db.py project-1042 7 beam > beams.csv`.

Excel can also ask by itself: Data, Get Data, Blank Query, Advanced Editor. This has
not been tried in Excel yet. It gets the first 1000 records, and **the token is in the
workbook**, so use one that only reads, and only what the sheet shows.

```
let
  Answer = Json.Document(Web.Contents("https://sync.example.com", [
    RelativePath = "v1/db/project-1042/records",
    Query = [space = "7", kind = "beam", limit = "1000"],
    Headers = [Authorization = "Bearer TOKEN"]])),
  Records = Table.FromRecords(Answer[records], {"id", "value"}, MissingField.UseNull),
  Beams = Table.ExpandRecordColumn(Records, "value", {"mark", "size"})
in
  Beams
```

Choose Anonymous when Excel asks how to sign in.

## Not there yet

Being told of changes as they happen, the views that the reader works out, and use
from a web page directly.

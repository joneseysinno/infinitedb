"""Read and save records of an infinite-db-server. Python 3, nothing to install.

As a program it writes the records of one kind as CSV, which Excel opens:

    export INFINITE_DB_URL=https://sync.example.com
    export INFINITE_DB_TOKEN=...        # from: infinite-db token WHO NAME:read
    python3 infinite_db.py NAME SPACE KIND > beams.csv
"""

import csv
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid


class Refused(Exception):
    """The server said no. `code` says why, for a program."""

    def __init__(self, status, body):
        super().__init__(f"{status}: {body.get('message')}")
        self.code = body.get("code")
        self.change = body.get("change")
        self.current = body.get("current")


class Conflict(Refused):
    """Somebody changed the record since. Nothing was saved: read it again."""


class Database:
    def __init__(self, name, url=None, token=None):
        url = (url or os.environ["INFINITE_DB_URL"]).rstrip("/")
        parts = urllib.parse.urlsplit(url)
        if parts.scheme != "https" and parts.hostname not in ("localhost", "127.0.0.1"):
            raise ValueError("https:// only: the token would cross the network in the clear")
        self.base = f"{url}/v1/db/{name}/"
        self.token = token or os.environ["INFINITE_DB_TOKEN"]

    def ask(self, method, path, body=None, **query):
        query = {name: value for name, value in query.items() if value is not None}
        url = self.base + path + ("?" + urllib.parse.urlencode(query) if query else "")
        data = None if body is None else json.dumps(body).encode()
        headers = {"Authorization": "Bearer " + self.token}
        if data is not None:
            headers["Content-Type"] = "application/json"
        wait = 0.5
        for left in reversed(range(6)):
            request = urllib.request.Request(url, data, headers, method=method)
            try:
                with urllib.request.urlopen(request, timeout=60) as answer:
                    return json.load(answer)
            except urllib.error.HTTPError as error:
                try:
                    told = json.load(error)
                except ValueError:
                    told = {"message": error.reason}
                if error.code not in (429, 502, 503) or not left:
                    kind = Conflict if told.get("code") == "conflict" else Refused
                    raise kind(error.code, told) from None
                wait = max(wait, told.get("retry_after_ms", 0) / 1000)
            except (urllib.error.URLError, OSError):
                # No answer. Asking again is safe: a save has its retry key.
                if not left:
                    raise
            time.sleep(wait)
            wait *= 2

    def record(self, id, at=None):
        return self.ask("GET", f"records/{id}", at=at)["record"]

    def around(self, id, depth=2, at=None):
        """The record and what is attached to it, nearest first."""
        return self.ask("GET", f"records/{id}/around", depth=depth, at=at)["records"]

    def records(self, space, kind=None, tag=None, value=None, at=None):
        """All of them, as they were at one moment."""
        after = None
        while True:
            page = self.ask("GET", "records", space=space, kind=kind, tag=tag, value=value,
                            at=at, after=after, limit=1000)
            yield from page["records"]
            at, after = page["moment"], page.get("next")
            if after is None:
                return

    def save(self, changes, note=None):
        """All of the changes, or none. Returns the id and revision of each."""
        body = {"retry_key": str(uuid.uuid4()), "changes": changes}
        if note:
            body["note"] = note
        return self.ask("POST", "changes", body)["saved"]

    def describe(self, space, kind, encoding, **more):
        """Write down how to read a kind: `json`, `utf-8` or `cbor`."""
        path = "kinds/" + urllib.parse.quote(kind, safe="")
        self.ask("PUT", path, {"space": space, "encoding": encoding, **more})


def cell(value):
    """A list or a part stays JSON. Excel would run a text that starts with
    `=`, and it may be from anybody: behind a `'` it stays a text."""
    if isinstance(value, (dict, list)):
        value = json.dumps(value)
    if isinstance(value, str) and value[:1] in ("=", "+", "-", "@", "\t", "\r"):
        try:
            float(value)
        except ValueError:
            return "'" + value
    return value


def main():
    if len(sys.argv) != 4:
        sys.exit(__doc__)
    name, space, kind = sys.argv[1:]
    rows = []
    for record in Database(name).records(space, kind):
        value = record.get("value")
        row = {"id": record["id"]}
        row.update(value if isinstance(value, dict) else {"value": value})
        row.update(record.get("tags", {}))
        rows.append(row)
    columns = list(dict.fromkeys(name for row in rows for name in row)) or ["id"]
    # With the mark that tells Excel it is UTF-8.
    sys.stdout.reconfigure(encoding="utf-8-sig", newline="")
    out = csv.DictWriter(sys.stdout, columns)
    out.writeheader()
    for row in rows:
        out.writerow({name: cell(value) for name, value in row.items()})


if __name__ == "__main__":
    main()

#!/usr/bin/env bash
# Look after an infinite-db sync server on its machine. setup.sh installs it
# as `infinite-db`.
set -euo pipefail

HOME_DIR=${IDB_HOME:-/opt/infinite-db}
KEEP=${IDB_KEEP_BACKUPS:-7}

usage() {
  cat <<'E'
infinite-db status               is it running, its address, backups, disk space
infinite-db databases            the databases it has
infinite-db create NAME          make a database
infinite-db code WHO NAME...     let a computer in: prints a code that works once,
                                 within a day. NAME:read lets it only read
infinite-db token WHO NAME:read  let a program without a copy in, such as a script
                                 or Excel: prints what it signs in with. NAME:web
                                 lets it save too. --spaces 1,2 and --kinds a,b
                                 show it only those
infinite-db logins               who can get in, and to what
infinite-db revoke LOGIN-ID      shut a computer out, at once
infinite-db backup               back up every database (every night by itself)
infinite-db restore NAME         put its newest backup back (asks first)
infinite-db after-snapshot       run once after this machine was put back from a
                                 snapshot of its provider
infinite-db recovered NAME       after either, once every computer has synced
infinite-db update               back up, then move to the newest version
infinite-db address NAME         use a web name of your own, such as sync.example.com
infinite-db logs                 what the server has been saying
E
}

case "${1:-help}" in help | -h | --help) usage; exit ;; esac
[ "$(id -u)" = 0 ] || exec sudo IDB_HOME="$HOME_DIR" IDB_KEEP_BACKUPS="$KEEP" "$0" "$@"
cd "$HOME_DIR"
setting() { sed -n "s/^$1=//p" .env; }
STORE=$(setting IDB_STORE)

dc() { docker compose "$@"; }
admin() { dc exec -T server infinite-db-server admin http://127.0.0.1:8420 /store/admin/admin.login "$@"; }
fail() { echo "$*" >&2; return 1; }

# One of these at a time: the nightly backup and an update must not meet.
alone() {
  exec 9> "$HOME_DIR/lock"
  flock -w 600 9 || fail "Another infinite-db command is still at work."
}

wait_ready() {
  for _ in $(seq "${IDB_WAIT:-60}"); do
    if admin databases >/dev/null 2>&1; then return; fi
    sleep 1
  done
  fail "The server does not answer. See: infinite-db logs"
}

# The backups of one database, oldest first: the names end in the time.
backups_of() {
  find "$STORE/backups" -mindepth 1 -maxdepth 1 -type d -printf '%f\n' |
    grep -E "^${1//./\\.}-[0-9]{13}$" | sort || true
}

backup_one() {
  local name=$1 old
  # What a backup that was cut off left behind. The manifest is written last.
  backups_of "$name" | while read -r old; do
    [ -e "$STORE/backups/$old/backup.manifest" ] || rm -rf -- "${STORE:?}/backups/$old"
  done
  # Older backups go only after a good one.
  admin backup "$name" || return 1
  backups_of "$name" | head -n "-$KEEP" | while read -r old; do
    rm -rf -- "${STORE:?}/backups/$old"
  done
}

backup_all() {
  local names name bad=0
  names=$(admin databases) || return 1
  for name in $names; do
    backup_one "$name" || { bad=1; echo "The backup of $name FAILED." >&2; }
  done
  # Who may get in. The secrets themselves are not in it.
  cp -p "$STORE/data/control.json" "$STORE/backups/control.json.new" &&
    mv "$STORE/backups/control.json.new" "$STORE/backups/control.json" || bad=1
  return "$bad"
}

put_back() {
  dc run --rm --no-deps -T server restore /store/data "$1" "/store/backups/$2" </dev/null >/dev/null
}

restore() {
  local name=${1:?give the name of a database} newest answer bad=0
  newest=$(backups_of "$name" | tail -n 1)
  [ -n "$newest" ] || fail "There is no backup of $name."
  echo "This puts $name back to $(when "$newest"). What is there now is kept beside it."
  echo "Work since then comes back from the computers that have it, when they sync."
  read -r -p "Type yes to go on: " answer
  [ "$answer" = yes ] || fail "Nothing was changed."
  dc stop server
  put_back "$name" "$newest" || bad=1
  dc up -d
  wait_ready
  [ "$bad" = 1 ] || sync_next
  return "$bad"
}

sync_next() {
  echo "Let every computer sync now. Then run, for each database: infinite-db recovered NAME"
  echo "What was there before is in $STORE/data/databases/NAME/db.before-*, until you delete it."
}

# The machine is older than the computers remember. They refuse to sync with
# such a server until each database says that it starts again.
after_snapshot() {
  local names name bad=0
  backup_all
  names=$(admin databases)
  dc stop server
  for name in $names; do
    put_back "$name" "$(backups_of "$name" | tail -n 1)" || bad=1
  done
  dc up -d
  wait_ready
  [ "$bad" = 1 ] || sync_next
  return "$bad"
}

update() {
  local image old
  image=$(dc config --images server)
  old=$(docker inspect -f '{{.Image}}' "$(dc ps -aq server)")
  backup_all || fail "The backup failed, so nothing was updated."
  # A name keeps it: Docker may drop an image that has lost its name.
  docker tag "$old" infinite-db-server:previous
  # A test has the next version under a name of its own.
  if [ -n "${IDB_TEST:-}" ]; then docker tag "$IDB_TEST" "$image"; else dc pull -q; fi
  if [ "$(docker image inspect -f '{{.Id}}' "$image")" = "$old" ]; then
    dc up -d
    echo "It is the newest version already."
    return
  fi
  dc up -d
  # A backup opens every database, so it proves that the new version can.
  if ! { wait_ready && backup_all; }; then
    docker tag infinite-db-server:previous "$image"
    dc up -d
    wait_ready || true
    fail "The new version does not work here. The old one is back."
  fi
  docker run --rm --entrypoint cat "$image" /deploy/infinite-db.sh > /usr/local/bin/infinite-db.new
  chmod 755 /usr/local/bin/infinite-db.new
  mv /usr/local/bin/infinite-db.new /usr/local/bin/infinite-db
  docker image prune -f >/dev/null
  echo "Updated."
}

address() {
  local name=${1:?give the name, such as sync.example.com}
  [[ $name =~ ^[a-z0-9]([a-z0-9.-]*[a-z0-9])?$ ]] || fail "That is not a web name: $name"
  sed -i "s|^IDB_HOST=.*|IDB_HOST=$name|" .env
  dc up -d
  echo "It answers at https://$name once that name points to this machine."
  echo "Computers that use the old address have to be told the new one."
}

url() {
  local host
  host=$(setting IDB_HOST)
  case $host in http://*) echo "$host" ;; *) echo "https://$host" ;; esac
}

when() { date -u -d "@$((10#${1: -13} / 1000))" '+%Y-%m-%d %H:%M UTC'; }

status() {
  local names name newest
  if names=$(admin databases 2>/dev/null); then
    echo "Running at    $(url)"
  else
    echo "NOT RUNNING.  See: infinite-db logs"
  fi
  for name in ${names:-}; do
    newest=$(backups_of "$name" | tail -n 1)
    if [ -n "$newest" ]; then newest=$(when "$newest"); fi
    echo "Database      $name, last backup: ${newest:-none yet}"
  done
  ! systemctl is-failed -q infinite-db-backup.service 2>/dev/null ||
    echo "THE LAST NIGHTLY BACKUP FAILED. See: journalctl -u infinite-db-backup"
  df -h --output=used,avail,pcent "$STORE" | tail -n 1 |
    awk '{ print "Disk          " $1 " used, " $2 " free (" $3 " full)" }'
}

code() {
  local made
  made=$(admin code "$@")
  echo "Code: $made"
  echo "On that computer, within a day:"
  echo "  infinite-db-sync enrol $(url) $made LOGIN-FILE"
}

token() {
  local made
  made=$(admin token "$@")
  echo "Address: $(url)"
  echo "Token:   $made"
  echo "Keep it like a password. It is not shown again, and works until you revoke it."
}

case "$1" in
  status) status ;;
  databases | create | logins | revoke | recovered) admin "$@" ;;
  code) shift; code "$@" ;;
  token) shift; token "$@" ;;
  backup) alone; backup_all ;;
  restore) alone; restore "${2:-}" ;;
  after-snapshot) alone; after_snapshot ;;
  update) alone; update ;;
  address) address "${2:-}" ;;
  logs) dc logs --tail 200 server web ;;
  wait) wait_ready ;;
  *) usage >&2; exit 2 ;;
esac

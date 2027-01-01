#!/usr/bin/env bash
# Try the whole kit on this machine, with a real server and real clients. It
# needs Docker, root, and the programs:
#
#   cargo build --release -p infinite-db-server -p infinite-db-sync --bins --example notes
#   sudo bash deploy/test.sh
#
# It does not touch the machine itself: disks, packages and timers stay as
# they are. Those parts of setup.sh run only on a real server.
set -euo pipefail
cd "$(dirname "$0")/.."

work=$(mktemp -d)
export IDB_TEST=infinite-db-server:next IDB_IMAGE=infinite-db-server:test IDB_HOME=$work/home IDB_STORE=$work/store
export IDB_KEEP_BACKUPS=2 IDB_WAIT=20
# Something else may have 80 and 443: on some of GitHub's machines, 443 is taken.
export IDB_HTTP_PORT=18080 IDB_HTTPS_PORT=18443
url=http://localhost:18080
sync=$PWD/target/release/infinite-db-sync

clean() {
  local code=$?
  [ "$code" = 0 ] || (cd "$IDB_HOME" && docker compose logs --tail 50) || true
  (cd "$IDB_HOME" && docker compose down -v) >/dev/null 2>&1 || true
  rm -rf "$work" /usr/local/bin/infinite-db
  [ "$code" = 0 ] && echo "The kit works." || echo "FAILED" >&2
}
trap clean EXIT
step() { printf '\n-- %s\n' "$*"; }
bad() { echo "$*" >&2; exit 1; }
# A new computer: a login of its own, and its folder.
join() {
  local code
  code=$(infinite-db code "$1" shared | sed -n 's/^Code: //p')
  "$sync" enrol "$url" "$code" "$work/$1.login"
}
note() { target/release/examples/notes "$work/$1" "$2" >/dev/null; }
has() { grep -qx "$2" <<< "$(target/release/examples/notes "$work/$1")" || bad "$1 does not have: $2"; }
sync() { "$sync" sync "$url" "$work/$1.login" shared "$work/$1"; }

build() {
  # Not in deploy/, where root would leave a file that nobody else can replace.
  rm -rf "$work/image"
  cp -R deploy "$work/image"
  cp target/release/infinite-db-server "$work/image/"
  docker build -q -t "$IDB_TEST" "$@" "$work/image"
}

step "Install"
build
IDB_HOST=http://localhost bash deploy/setup.sh
[ "$(stat -c %a "$IDB_STORE/admin/admin.login")" = 600 ] || bad "others can read the login"

step "A stranger gets nothing, and the server cannot be reached around Caddy"
# Caddy may need a moment longer than the server.
[ "$(curl -s --retry 20 --retry-delay 1 --retry-all-errors -o /dev/null -w '%{http_code}' "$url/v1/admin/databases")" = 401 ] || bad "no 401"
! curl -s -m 3 http://localhost:8420/ || bad "port 8420 is open"

step "Two computers share saves and a file through it"
infinite-db create shared
join ann
join bob
note ann "from ann"
sync ann
sync bob
has bob "from ann"
head -c 20000000 /dev/urandom > "$work/plan.pdf"
id=$("$sync" put "$url" "$work/ann.login" shared "$work/ann" "$work/plan.pdf")
"$sync" get "$url" "$work/bob.login" shared "$work/bob" "$id" "$work/copy.pdf"
cmp "$work/plan.pdf" "$work/copy.pdf"

step "Backups, and only the newest two are kept"
for _ in 1 2 3; do infinite-db backup; done
[ "$(find "$IDB_STORE/backups" -maxdepth 1 -name 'shared-*' | wc -l)" = 2 ] || bad "not two backups"
mkdir "$IDB_STORE/backups/shared-1000000000000"
infinite-db backup
[ ! -e "$IDB_STORE/backups/shared-1000000000000" ] || bad "half a backup was kept"

step "Put a backup back: work since then comes from the computers"
note ann "after the backup"
sync ann
infinite-db restore shared <<< yes
sync ann
infinite-db recovered shared
sync bob
has bob "after the backup"

step "After a snapshot"
infinite-db after-snapshot
sync ann
infinite-db recovered shared

step "Update: nothing new, a new version, and one that is broken"
infinite-db update | grep "newest version already"
build --label try=2
infinite-db update | grep Updated
good=$(docker image inspect -f '{{.Id}}' "$IDB_IMAGE")
docker build -q -t "$IDB_TEST" - <<< "FROM $IDB_IMAGE
ENTRYPOINT [\"false\"]" >/dev/null
! infinite-db update || bad "a broken version was taken"
[ "$(docker inspect -f '{{.Image}}' "$(docker ps -q --filter label=com.docker.compose.service=server)")" = "$good" ] ||
  bad "the good version is not back"
sync bob

step "Install again keeps everything"
docker tag "$good" "$IDB_TEST"
bash deploy/setup.sh
infinite-db databases | grep -x shared
sync ann

step "Without its disk it does not start empty"
(cd "$IDB_HOME" && docker compose stop server)
mv "$IDB_STORE" "$work/away"
! (cd "$IDB_HOME" && docker compose up -d --force-recreate server) 2>/dev/null || bad "it started on nothing"
mv "$work/away" "$IDB_STORE"
(cd "$IDB_HOME" && docker compose up -d --force-recreate server) 2>/dev/null
infinite-db wait

step "HTTPS"
infinite-db address localhost
for _ in $(seq 30); do
  https=$(curl -sk -o /dev/null -w '%{http_code}' https://localhost:18443/v1/admin/databases || true)
  [ "$https" != 401 ] || break
  sleep 1
done
[ "$https" = 401 ] || bad "no answer over HTTPS: $https"

step "Shut a computer out"
infinite-db address http://localhost 2>/dev/null && bad "took an address that is not a name"
sed -i 's|^IDB_HOST=.*|IDB_HOST=http://localhost|' "$IDB_HOME/.env"
(cd "$IDB_HOME" && docker compose up -d) 2>/dev/null
infinite-db wait
infinite-db revoke "$(infinite-db logins | awk '$2 == "bob" { print $1 }')"
! sync bob || bad "bob still gets in"
note ann "still here"
sync ann
infinite-db status

step "A script reads the records, until it is shut out"
token=$(infinite-db token script shared:read | sed -n 's/^Token: *//p')
ask() { curl -s -H "Authorization: Bearer $token" "$@" "$url/v1/db/shared/records?space=1"; }
ask | grep -q '"records":\[' || bad "no records: $(ask)"
! infinite-db token script shared 2>/dev/null || bad "a token that does not say what it is for"
infinite-db revoke "$(infinite-db logins | awk '$2 == "script" { print $1 }')"
[ "$(ask -o /dev/null -w '%{http_code}')" = 401 ] || bad "the script still gets in"

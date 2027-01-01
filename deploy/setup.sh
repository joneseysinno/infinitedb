#!/usr/bin/env bash
# Put an infinite-db sync server on a new Ubuntu 24.04 machine:
#
#   curl -fsSL https://raw.githubusercontent.com/joneseysinno/infinitedb/main/deploy/setup.sh | sudo bash
#
# Safe to run again: it keeps the data and the settings, and refreshes the rest.
set -euo pipefail

# In a function, so that a download that breaks off runs nothing.
main() {
  local image=${IDB_IMAGE:-ghcr.io/joneseysinno/infinite-db-server:latest}
  local home=${IDB_HOME:-/opt/infinite-db}
  local store=${IDB_STORE:-/srv/infinite-db}

  [ "$(id -u)" = 0 ] || { echo "Run it with sudo." >&2; exit 1; }

  # IDB_TEST leaves the machine itself alone. It is the name of a local image.
  if [ -n "${IDB_TEST:-}" ]; then
    docker tag "$IDB_TEST" "$image"
  else
    system
    disk "$store"
    say "Fetching the server"
    docker pull -q "$image"
  fi

  install -d "$home" "$store"
  install -d -o 10001 -g 10001 -m 700 "$store/data" "$store/backups" "$store/admin"
  cd "$home"
  local file
  for file in compose.yml Caddyfile infinite-db.sh; do
    docker run --rm --entrypoint cat "$image" "/deploy/$file" > "$file.new"
    mv "$file.new" "$file"
  done
  install -m 755 infinite-db.sh /usr/local/bin/infinite-db

  if [ ! -f .env ]; then
    local address=${IDB_HOST:-}
    if [ -z "$address" ]; then
      address=$(curl -fsS4 --retry 3 https://checkip.amazonaws.com)
      # A name for any address, free, until there is one of your own.
      address=${address//./-}.sslip.io
    fi
    printf 'IDB_HOST=%s\nIDB_STORE=%s\nIDB_IMAGE=%s\n' "$address" "$store" "$image" > .env
  fi

  if [ ! -f "$store/data/control.json" ]; then
    if [ -e "$store/admin/admin.login" ]; then
      echo "There is a login in $store/admin but no data in $store/data. Nothing was changed." >&2
      exit 1
    fi
    say "Making the data folder"
    docker compose run --rm --no-deps -T server init /store/data /store/admin/admin.login >/dev/null
  fi

  say "Starting"
  [ -n "${IDB_TEST:-}" ] || docker compose pull -q
  docker compose up -d
  infinite-db wait
  [ -n "${IDB_TEST:-}" ] || nightly

  say "Done"
  infinite-db status
  if [ -e /var/run/reboot-required ]; then
    echo
    echo "RESTART IT NOW, so that the security updates count: sudo reboot"
    echo "Everything starts again by itself."
  fi
  echo
  echo "The administrator's login is $store/admin/admin.login. It opens everything, so"
  echo "never send it to anyone. What you can do from here: infinite-db help"
}

say() { printf '\n== %s\n' "$*"; }

system() {
  say "Installing Docker and security updates"
  export DEBIAN_FRONTEND=noninteractive
  # A new machine is often busy with its own first updates.
  local apt=(apt-get -q -o DPkg::Lock::Timeout=600)
  "${apt[@]}" update
  # The machine may be made from an old image with known holes in it.
  "${apt[@]}" -y -o Dpkg::Options::=--force-confold full-upgrade
  "${apt[@]}" install -y docker.io docker-compose-v2 curl unattended-upgrades
  systemctl enable --now docker
  cat > /etc/apt/apt.conf.d/52infinite-db <<'E'
APT::Periodic::Update-Package-Lists "1";
APT::Periodic::Unattended-Upgrade "1";
Unattended-Upgrade::Automatic-Reboot "true";
Unattended-Upgrade::Automatic-Reboot-Time "11:00";
E
  if [ -z "$(swapon --show)" ]; then
    say "Adding 2 GB of swap"
    fallocate -l 2G /swapfile
    chmod 600 /swapfile
    mkswap /swapfile
    swapon /swapfile
    echo '/swapfile none swap sw 0 0' >> /etc/fstab
  fi
}

# Disks with nothing on them: no partitions, no file system, not in use.
empty_disks() {
  local name type
  while read -r name type; do
    [ "$type" = disk ] || continue
    [[ $name == /dev/nvme* || $name == /dev/xvd* || $name == /dev/sd* ]] || continue
    [ "$(lsblk -nro NAME "$name" | wc -l)" = 1 ] || continue
    [ -z "$(lsblk -dnro MOUNTPOINT "$name")" ] || continue
    [ -z "$(wipefs --noheadings "$name")" ] || continue
    echo "$name"
  done < <(lsblk -dnpro NAME,TYPE)
}

# The separate disk for the data, known by its label from then on.
disk() {
  local store=$1 found
  mountpoint -q "$store" && return
  # A machine that already keeps its data on the built-in disk stays there.
  [ ! -f "$store/data/control.json" ] || return 0
  if ! blkid -L infinite-db >/dev/null; then
    found=$(empty_disks)
    case $(grep -c . <<<"$found") in
      0)
        if [ -z "${IDB_NO_DISK:-}" ]; then
          echo "There is no empty disk. Attach one in Lightsail and run this again, or keep" >&2
          echo "the data on the built-in disk: add IDB_NO_DISK=1 after sudo." >&2
          exit 1
        fi
        return ;;
      1) ;;
      *)
        echo "There is more than one empty disk, so it is not clear which to use:" >&2
        echo "$found" >&2
        exit 1 ;;
    esac
    say "Preparing the empty disk $found for the data"
    mkfs.ext4 -q -L infinite-db "$found"
    udevadm settle
  fi
  mkdir -p "$store"
  grep -q '^LABEL=infinite-db ' /etc/fstab ||
    echo "LABEL=infinite-db $store ext4 defaults,nofail,x-systemd.before=docker.service 0 2" >> /etc/fstab
  systemctl daemon-reload
  mount "$store"
}

nightly() {
  say "Backing up every night at 10:00 UTC"
  cat > /etc/systemd/system/infinite-db-backup.service <<'E'
[Unit]
Description=Back up the infinite-db databases
After=docker.service
[Service]
Type=oneshot
ExecStart=/usr/local/bin/infinite-db backup
E
  cat > /etc/systemd/system/infinite-db-backup.timer <<'E'
[Unit]
Description=Back up the infinite-db databases every night
[Timer]
OnCalendar=*-*-* 10:00:00 UTC
Persistent=true
[Install]
WantedBy=timers.target
E
  systemctl daemon-reload
  systemctl enable --now infinite-db-backup.timer
}

main "$@"

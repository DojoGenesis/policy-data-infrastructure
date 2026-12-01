#!/usr/bin/env bash
# pdi-deploy.sh: staged deploy of the PDI binary to a Linux host running pdi.service.
#
# OPERATOR ONLY. The ship, swap and rollback stages run ssh, sudo pg_dump and systemctl on the
# host. Run them only by hand, as the operator, after reading what they do. Never run them from
# CI, and never from an agent without the operator's go-ahead. `build`, `localtest` and
# `verify` touch nothing on the host (verify sends GET requests only).
#
# Each stage is its own subcommand so every step is looked at before the next one runs:
#
#   build      cross-compile the linux/amd64 binary (and a native one) from an export of HEAD.
#              Refuses a dirty tree. Prints the version it baked in and the SHA-256.
#   localtest  restore a dump into a scratch database in a local container and start the native
#              build against it; prints the migration ledger and a few counts.
#   ship       copy the Linux binary to the host as /tmp/pdi-new and compare checksums
#   swap       on the host: fresh database dump, keep the old binary, stop, install, start
#   verify     /health commit against this checkout's HEAD, then read-only API checks
#   rollback   put the previous binary back and restart (the database is left as it is)
#
# Environment (nothing has a private default):
#   PDI_DEPLOY_HOST        ssh alias of the host (required by ship, swap and rollback)
#   PDI_VERIFY_BASE        base URL for verify (default https://policydatainfrastructure.com)
#   PDI_DEPLOY_OUT         where build writes (default <repo>/dist/deploy; dist/ is git-ignored)
#   PDI_BIN_OWNER          owner:group for /usr/local/bin/pdi on the host (default root:root)
#   PDI_REMOTE_PORT        port the service listens on, on the host (default 8340)
#   PDI_LOCAL_CONTAINER    localtest: name of a running postgis container
#   PDI_LOCAL_DATABASE_URL localtest: connection URL of the scratch database (loopback only)
#   PDI_LOCAL_PORT         localtest: port for the local server (default 8341)
#
# usage:
#   deploy/pdi-deploy.sh build
#   deploy/pdi-deploy.sh localtest <path-to-pg_dump-custom-format-file>
#   PDI_DEPLOY_HOST=<ssh alias> deploy/pdi-deploy.sh ship | swap | rollback
#   deploy/pdi-deploy.sh verify
#
# It never prints a secret: it does not read /etc/pdi/env and never echoes a connection string.
set -euo pipefail

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
ROOT=$(cd "$HERE/.." && pwd)
OUT=${PDI_DEPLOY_OUT:-$ROOT/dist/deploy}
PKG=github.com/DojoGenesis/policy-data-infrastructure/internal/version
REMOTE_PORT=${PDI_REMOTE_PORT:-8340}
BIN_OWNER=${PDI_BIN_OWNER:-root:root}

stage=${1:-help}

need_host() {
  if [ -z "${PDI_DEPLOY_HOST:-}" ]; then
    echo "REFUSED: set PDI_DEPLOY_HOST to your ssh alias (the host this stage connects to)." >&2
    exit 2
  fi
}

# ldflags VERSION COMMIT: the link flags that bake the version into the binary.
ldflags() {
  echo "-s -w -X '$PKG.Version=$1' -X '$PKG.Commit=$2' -X '$PKG.Date=$(date -u +%Y-%m-%dT%H:%M:%SZ)'"
}

case $stage in
build)
  if [ -n "$(git -C "$ROOT" status --porcelain)" ]; then
    echo "REFUSED: the working tree is dirty; commit or stash first (a build must come from HEAD)" >&2
    exit 1
  fi
  version=$(git -C "$ROOT" describe --tags --always)
  commit=$(git -C "$ROOT" rev-parse --short HEAD)
  echo "building $version ($commit) with $(cd "$ROOT" && go env GOVERSION), from a git archive of HEAD"
  echo "branches that hold this commit (a build from a branch that lacks the commit you mean to ship rolls production back):"
  git -C "$ROOT" branch -a --contains "$commit" | sed 's/^/  /'
  src=$(mktemp -d)
  trap 'rm -rf "$src"' EXIT
  git -C "$ROOT" archive HEAD | tar -x -C "$src"
  mkdir -p "$OUT"
  flags=$(ldflags "$version" "$commit")
  (cd "$src" && CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags "$flags" -o "$OUT/pdi-linux-amd64" ./cmd/pdi)
  (cd "$src" && go build -trimpath -ldflags "$flags" -o "$OUT/pdi-native" ./cmd/pdi)
  ls -la "$OUT/pdi-linux-amd64" "$OUT/pdi-native"
  (cd "$OUT" && shasum -a 256 pdi-linux-amd64 | tee pdi-linux-amd64.sha256)
  echo "$commit" > "$OUT/COMMIT"
  ;;

localtest)
  dump=${2:-}
  : "${PDI_LOCAL_CONTAINER:?set PDI_LOCAL_CONTAINER to the name of a running postgis container}"
  : "${PDI_LOCAL_DATABASE_URL:?set PDI_LOCAL_DATABASE_URL to the scratch database URL (never printed)}"
  if [ -z "$dump" ] || [ ! -f "$dump" ]; then
    echo "usage: deploy/pdi-deploy.sh localtest <path-to-dump-file>" >&2
    exit 2
  fi
  [ -x "$OUT/pdi-native" ] || { echo "REFUSED: no native build in $OUT; run the build stage first" >&2; exit 1; }
  db=$(python3 -c 'import sys,urllib.parse as u; print(u.urlsplit(sys.argv[1]).path.lstrip("/"))' "$PDI_LOCAL_DATABASE_URL")
  case $db in
    ''|pdi) echo "REFUSED: the scratch database must have a name, and never be the one named pdi" >&2; exit 1 ;;
  esac
  port=${PDI_LOCAL_PORT:-8341}
  pidfile=$OUT/localtest.pid
  # Stop only the server this script started earlier (its pid file), never whatever holds the port.
  if [ -f "$pidfile" ]; then
    old=$(cat "$pidfile")
    if [ -n "$old" ] && ps -p "$old" -o command= 2>/dev/null | grep -q -- "$OUT/pdi-native"; then
      kill "$old" && sleep 1
    fi
    rm -f "$pidfile"
  fi
  if lsof -nP -iTCP:"$port" -sTCP:LISTEN >/dev/null 2>&1; then
    echo "REFUSED: something else already listens on port $port; set PDI_LOCAL_PORT to a free port" >&2
    exit 1
  fi
  docker exec "$PDI_LOCAL_CONTAINER" sh -c "dropdb -U \"\${POSTGRES_USER:-postgres}\" --if-exists $db && createdb -U \"\${POSTGRES_USER:-postgres}\" $db"
  docker exec -i "$PDI_LOCAL_CONTAINER" sh -c "pg_restore -U \"\${POSTGRES_USER:-postgres}\" --no-owner --no-acl -d $db" < "$dump"
  log=$OUT/localtest.log
  python3 "$HERE/run-local-pdi.py" "$OUT/pdi-native" "$port" "$log" --pid-file "$pidfile" > /dev/null
  for _ in $(seq 1 20); do
    sleep 1.5
    curl -s -m 2 -o /dev/null "http://127.0.0.1:$port/health" && break
  done
  echo "health: $(curl -s -m 5 "http://127.0.0.1:$port/health")"
  docker exec "$PDI_LOCAL_CONTAINER" sh -c "psql -U \"\${POSTGRES_USER:-postgres}\" -At $db \
    -c \"select 'ledger', how, count(*) from schema_migrations group by 2 order by 2\" \
    -c \"select 'cards', count(*) from evidence_cards\" \
    -c \"select 'analyses', type, count(*) from analyses group by 2 order by 2\" \
    -c \"select 'tracts live', count(*) from geographies where level='tract' and retired_at is null\""
  echo "server left running on http://127.0.0.1:$port (pid file $pidfile, log $log); stop it with: kill \$(cat $pidfile)"
  ;;

ship)
  need_host
  [ -f "$OUT/pdi-linux-amd64.sha256" ] || { echo "REFUSED: no build in $OUT; run the build stage first" >&2; exit 1; }
  sha=$(cut -d' ' -f1 "$OUT/pdi-linux-amd64.sha256")
  scp -q -o BatchMode=yes "$OUT/pdi-linux-amd64" "$PDI_DEPLOY_HOST:/tmp/pdi-new"
  remote=$(ssh -o BatchMode=yes "$PDI_DEPLOY_HOST" "sha256sum /tmp/pdi-new | cut -d' ' -f1")
  echo "local  $sha"
  echo "remote $remote"
  if [ "$sha" = "$remote" ]; then
    echo "CHECKSUMS MATCH"
  else
    echo "CHECKSUM MISMATCH"
    exit 1
  fi
  ssh -o BatchMode=yes "$PDI_DEPLOY_HOST" "chmod 755 /tmp/pdi-new && /tmp/pdi-new version 2>/dev/null | head -3 || true"
  ;;

swap)
  need_host
  [ -f "$OUT/pdi-linux-amd64.sha256" ] || { echo "REFUSED: no build in $OUT; run the build stage first" >&2; exit 1; }
  sha=$(cut -d' ' -f1 "$OUT/pdi-linux-amd64.sha256")
  ssh -o BatchMode=yes "$PDI_DEPLOY_HOST" "set -euo pipefail
    test \"\$(sha256sum /tmp/pdi-new | cut -d' ' -f1)\" = \"$sha\" || { echo 'REFUSED: /tmp/pdi-new does not match the built binary'; exit 1; }
    if cmp -s /usr/local/bin/pdi /tmp/pdi-new; then echo 'REFUSED: this binary is already installed (a second swap would back up the new binary as the rollback point); use rollback'; exit 1; fi
    TS=\$(date -u +%Y%m%dT%H%M%SZ)
    install -d -m 700 /var/backups/pdi
    sudo -n -u postgres pg_dump -Fc pdi > /var/backups/pdi/pdi-predeploy-\$TS.dump
    chmod 600 /var/backups/pdi/pdi-predeploy-\$TS.dump
    pg_restore -l /var/backups/pdi/pdi-predeploy-\$TS.dump > /dev/null
    echo \"dump: /var/backups/pdi/pdi-predeploy-\$TS.dump (\$(stat -c %s /var/backups/pdi/pdi-predeploy-\$TS.dump) bytes, readable by pg_restore)\"
    cp -p /usr/local/bin/pdi /usr/local/bin/pdi.bak-\$TS
    echo \"\$TS\" > /var/backups/pdi/LAST-DEPLOY-TS
    echo \"kept old binary: /usr/local/bin/pdi.bak-\$TS\"
    systemctl stop pdi
    install -o ${BIN_OWNER%%:*} -g ${BIN_OWNER##*:} -m 755 /tmp/pdi-new /usr/local/bin/pdi
    systemctl start pdi
    ok=no
    for i in \$(seq 1 30); do sleep 1.5; if curl -s -m 2 -o /dev/null -f http://127.0.0.1:$REMOTE_PORT/health; then ok=yes; break; fi; done
    echo \"service: \$(systemctl is-active pdi)\"
    echo \"health: \$(curl -s -m 5 http://127.0.0.1:$REMOTE_PORT/health)\"
    echo '--- startup log (connection strings filtered)'
    journalctl -u pdi --since '-3 min' --no-pager -o cat | grep -v -i 'postgres://\\|password' | grep -v '^\\[GIN\\]' | tail -40 || true
    [ \$ok = yes ] || { echo 'SWAP FAILED: the service did not become healthy within 45 seconds; run the rollback stage'; exit 1; }
  "
  ;;

verify)
  base=${PDI_VERIFY_BASE:-https://policydatainfrastructure.com}
  base=${base%/}
  want=$(git -C "$ROOT" rev-parse --short HEAD)
  health=$(curl -s -m 15 "$base/health" || true)
  printf '%-40s %s\n' "/health" "$(printf '%s' "$health" | head -c 220)"
  got=$(printf '%s' "$health" | python3 -c 'import json,sys
try:
    print(json.load(sys.stdin).get("commit", ""))
except Exception:
    print("")')
  if [ -z "$got" ] || { [ "${got#"$want"}" = "$got" ] && [ "${want#"$got"}" = "$want" ]; }; then
    echo "VERIFY FAILED: commit mismatch: /health reports '${got:-none}', this checkout is at '$want'" >&2
    exit 1
  fi
  echo "commit matches: $want"
  # Read-only API checks. --no-post: nothing is ever POSTed to a base given here.
  python3 "$ROOT/scripts/pdi-api-check.py" "$base" --no-post
  # The grounded-chat schema is a GET. A 503 means the lane is not available here: skip, do not fail.
  code=$(curl -s -m 15 -o /dev/null -w '%{http_code}' "$base/v1/policy/chat/schema" || true)
  case $code in
    200) echo "chat schema: 200" ;;
    503) echo "chat schema: 503, skipped" ;;
    *) echo "VERIFY FAILED: chat schema answered $code" >&2; exit 1 ;;
  esac
  ;;

rollback)
  need_host
  ssh -o BatchMode=yes "$PDI_DEPLOY_HOST" "set -euo pipefail
    TS=\$(cat /var/backups/pdi/LAST-DEPLOY-TS)
    test -f /usr/local/bin/pdi.bak-\$TS
    systemctl stop pdi
    install -o ${BIN_OWNER%%:*} -g ${BIN_OWNER##*:} -m 755 /usr/local/bin/pdi.bak-\$TS /usr/local/bin/pdi
    systemctl reset-failed pdi || true
    systemctl start pdi
    ok=no
    for i in \$(seq 1 30); do sleep 1.5; if curl -s -m 2 -o /dev/null -f http://127.0.0.1:$REMOTE_PORT/health; then ok=yes; break; fi; done
    echo \"service: \$(systemctl is-active pdi)\"
    echo \"health: \$(curl -s -m 5 http://127.0.0.1:$REMOTE_PORT/health)\"
    [ \$ok = yes ] || { echo 'ROLLBACK: the service did not become healthy within 45 seconds'; exit 1; }
    echo \"rolled back to pdi.bak-\$TS; the database was not changed (dump: /var/backups/pdi/pdi-predeploy-\$TS.dump)\"
  "
  ;;

*)
  grep '^#' "${BASH_SOURCE[0]}" | head -40
  ;;
esac

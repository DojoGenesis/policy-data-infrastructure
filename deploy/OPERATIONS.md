# Operations guide

How the production service is run, checked, backed up and rolled back. Written 2026-11-30.

This repository is public. **This file holds no secrets, no server address and no key names.** Where a step needs one, it says where the real value lives (the operator's password manager, `/etc/pdi/env` on the host). Do not paste any of them into this file, an issue, a handoff or a commit.

Production is one Go binary under systemd on a single host, with a native PostgreSQL + PostGIS database on the same host, behind Caddy and Cloudflare. Docker Compose (`docker-compose.yml`, `deploy/setup.sh`, `deploy/backup.sh`) is for local development only.

| Thing | Where |
|---|---|
| Binary | `/usr/local/bin/pdi`, owned by the deploy account and executable by the service user (the frontend is embedded in it, so a deploy is a rebuild) |
| Service | `pdi.service` (`deploy/pdi.service`): runs as `User=pdi` with `ExecStart=/usr/local/bin/pdi serve --port 8340`. The bind address comes from `PDI_HOST` (the unit sets `Environment=PDI_HOST=127.0.0.1` as a default, which is right behind Caddy on the same host, and a `PDI_HOST` line in the environment file overrides it), not from a flag, so an older binary that does not know `--host` can still be started under the same unit after a rollback |
| Environment | `/etc/pdi/env`, mode 600 (root only), read by systemd as root (`EnvironmentFile=/etc/pdi/env`). Holds the database URL and API keys. Not in git. |
| Edge | Caddy 2.6 or later, `/etc/caddy/Caddyfile` (`deploy/Caddyfile.example` is the template), proxying to `localhost:8340`; the `www` host redirects to the apex there |
| Database | PostgreSQL 16 on the host itself (local socket or localhost), not a container |
| Backups | `/var/backups/pdi/` (`deploy/backup-native.sh`, `pdi-backup.service`, `pdi-backup.timer`) |

Settings the new build reads from `/etc/pdi/env` (names only; the values stay on the host): `PDI_ENV=production` makes the server refuse to start on the built-in local-development database string, and `PDI_HOST=127.0.0.1` binds it to loopback so it cannot be reached around Caddy (the unit sets that default; the binary's own default is `0.0.0.0`, so do not set `PDI_HOST` to anything else in the file). `PDI_RUN_TOKEN` is the bearer token for `POST /analyses`: when it is set the route answers 401 without it, and when it is empty the route is open and only the run budget limits it, so set it on any server that should not accept runs from the public. Check `PDI_ENV` is present before the first start of a new build. Set a real database password in the file first.

## 1. Confirm what is running

`GET /health` is liveness. `GET /readyz` also checks the database.

```bash
curl -s https://policydatainfrastructure.com/health
curl -s https://policydatainfrastructure.com/readyz
```

`/health` answers `{"status":"ok","version":"...","commit":"..."}`. Compare `commit` with the commit you meant to ship. **A deploy is confirmed only when `commit` matches.** Build from the branch that holds the commit you mean to ship (`git branch -a --contains <commit>` lists them), because a build from a branch that lacks it rolls production back.

On the host, `pdi version` prints the version, commit and build date of the installed binary, and `systemctl status pdi` shows how long it has been up.

After any deploy, run the smoke test from a checkout: `./smoke-test.sh <base-url>`. Against a base that is not loopback the script sends only GET requests (it skips its one POST); `python3.11 scripts/pdi-api-check.py <base-url> --no-post` is the fuller read-only check.

## 2. Deploy

`deploy/pdi-deploy.sh` is the supported lane. It is a set of stages, each its own subcommand, so every step is looked at before the next one runs. The `ship`, `swap` and `rollback` stages run `ssh`, `sudo pg_dump` and `systemctl` on the host: only the operator runs them, by hand, never CI and never an agent without the operator's go-ahead.

| Stage | What it does |
|---|---|
| `build` | Refuses a dirty tree. Computes the version from the repository (`git describe --tags --always`, `git rev-parse --short HEAD`), exports `HEAD` with `git archive` into a temporary directory and builds the Linux binary and a native one from that export, so files git ignores never reach the build. Prints the SHA-256. |
| `localtest` | Restores a dump into a scratch database in a local PostGIS container and starts the native build against it (`deploy/run-local-pdi.py`), then prints the migration ledger and a few counts. Needs `PDI_LOCAL_CONTAINER` and `PDI_LOCAL_DATABASE_URL`; the dump path is an argument. It stops only the server it started earlier (it keeps a pid file), never whatever holds the port. |
| `ship` | Copies the Linux binary to the host as `/tmp/pdi-new` and compares checksums. Needs `PDI_DEPLOY_HOST` (your ssh alias); there is no default host. |
| `swap` | On the host: refuses if the new binary is already the installed one (use `rollback`), takes a database dump and checks it can be read, keeps the current binary, stops the service, installs the new binary, starts it, and shows the startup log with connection strings filtered out. It exits non-zero if `/health` does not answer 200 within 45 seconds. |
| `verify` | Reads `PDI_VERIFY_BASE` (default `https://policydatainfrastructure.com`), compares the `commit` that `/health` reports with `git rev-parse --short HEAD` and exits 1 on a mismatch, then runs `scripts/pdi-api-check.py --no-post` and a read-only chat-schema request (skipped on a 503). Read-only: GET requests only. |
| `rollback` | Puts the previous binary back, runs `systemctl reset-failed pdi`, restarts, and waits up to 45 seconds (30 tries, 1.5 seconds apart) for `/health`. The database is left as it is. |

Build from a clean checkout of the branch you mean to ship. After the lane, run the smoke test from a checkout (section 1).

### Manual steps (the fallback)

Use these when the lane cannot be used. They do the same things by hand.

1. Build the Linux binary on a build machine with the version baked in:
   `GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -ldflags "-s -w -X github.com/DojoGenesis/policy-data-infrastructure/internal/version.Version=$(git describe --tags --always) -X github.com/DojoGenesis/policy-data-infrastructure/internal/version.Commit=$(git rev-parse --short HEAD) -X github.com/DojoGenesis/policy-data-infrastructure/internal/version.Date=$(date -u +%Y-%m-%dT%H:%M:%SZ)" -o pdi-linux ./cmd/pdi`
   The date is what `pdi version` prints as the build time and what the server sends as `Last-Modified` on static files; without it both are blank.
2. **Build from a clean clone, not your working directory.** Files that git ignores never reach a clean build (see section 8). A binary built from a dirty working tree can contain files the repository does not have.
3. Copy it to the host as `/tmp/pdi-new`.
4. Keep the current binary for rollback: `cp -p /usr/local/bin/pdi /usr/local/bin/pdi.bak-$(date +%Y%m%d-%H%M%S)`.
5. Optional explicit migration step. The command must load `/etc/pdi/env` **inside the process that runs it**. Never expand the file onto a command line (for example `env $(cat /etc/pdi/env | xargs) ...`): the shell puts every value, the database password and every API key, into the arguments, `sudo` writes the whole command to the auth log, and `ps` shows it to every local user while it runs. Run as root, with the binary executable by the service user (`chmod 755 /tmp/pdi-new`):
   ```bash
   systemd-run --wait --pipe --uid=pdi --gid=pdi -p EnvironmentFile=/etc/pdi/env /tmp/pdi-new migrate up
   ```
   systemd parses the file exactly as `pdi.service` does and passes the values to the process directly. If `systemd-run` is not an option, root can read the file in a shell and drop to the service user (shell sourcing is stricter than systemd about quoting, so a value with spaces or `$` must be quoted in the file):
   ```bash
   sudo sh -c 'set -a; . /etc/pdi/env; set +a; exec setpriv --reuid=pdi --regid=pdi --clear-groups /tmp/pdi-new migrate up'
   ```
   Only the program path and fixed words appear in the command, so the log holds no secrets. This step is allowed but not required. The server also applies pending migrations when it starts, recording them in a ledger table, so starting it on its own is safe. Do not write a deploy that depends on the server *not* migrating.
6. `systemctl stop pdi` (it drains in-flight requests for up to 45 seconds), `install -m 755 /tmp/pdi-new /usr/local/bin/pdi`, `systemctl start pdi`.
7. Confirm with section 1. Watch `journalctl -u pdi -f` for the first minute.

### Changing the unit file

Rehearse a changed `pdi.service` beside the running service before installing it: start a second copy of the binary on a spare port with `PDI_WARM_CACHE=off`, because a second instance is also a worker on the analysis queue and would otherwise take jobs from the real one. Only then install the unit, `systemctl daemon-reload`, and restart.

## 3. Roll back

The binary and the database roll back separately.

**Binary.** `deploy/pdi-deploy.sh rollback` does this and waits for health. By hand, put the saved copy back and restart:

```bash
systemctl stop pdi
install -m 755 /usr/local/bin/pdi.bak-<timestamp> /usr/local/bin/pdi
systemctl reset-failed pdi
systemctl start pdi
```

Then confirm with section 1. Note that a newer binary may already have applied a migration; the older binary will run against that schema. `pdi migrate down` is not implemented, so a migration cannot be rolled back by command: if one must be undone, restore the database (section 5).

**Database.** Restore a dump into a scratch database first and look at it; only then replace the live one (section 5).

If `systemctl start pdi` fails five times in five minutes, systemd stops retrying (`StartLimitBurst`). Fix the cause, then `systemctl reset-failed pdi && systemctl start pdi`.

## 4. Monitoring and alerts

Nothing in this repository watches the site, so set these up on the host or in a hosted monitor, and write down where the alert goes.

- **Uptime check.** An external monitor that requests `https://policydatainfrastructure.com/health` every minute and `/readyz` every five, and alerts after two failures in a row. `/health` alone cannot see a lost database; `/readyz` can.
- **Alert route.** One address or channel the operator reads daily. Record it in the password manager entry for the monitor, not here.
- **Service failure.** `systemctl --failed` should be empty. A one-line cron or timer that mails or posts when `pdi.service` or `pdi-backup.service` is failed is enough.
- **Backup freshness.** Alert if the newest file in `/var/backups/pdi/` is older than 36 hours.
- **Disk.** Alert at 80% full on the volume holding the database and `/var/backups`.
- **Certificates.** Caddy renews them itself; the uptime check will notice if it stops.

## 5. Backups and restore

`pdi-backup.timer` runs `deploy/backup-native.sh` daily at about 03:15 as the `postgres` user over the local socket, so no password is stored anywhere. Each run writes a verified custom-format dump, `pdi_<UTC timestamp>.dump`, plus a `.sha256`, keeps the newest three always and prunes anything older than 14 days. `deploy/backup.sh` is the Docker version and is not what production uses.

Install (once, as root):

```bash
install -m 755 deploy/backup-native.sh /usr/local/bin/pdi-backup-native.sh
install -m 644 deploy/pdi-backup.service deploy/pdi-backup.timer /etc/systemd/system/
install -d -o postgres -g postgres -m 700 /var/backups/pdi
systemctl daemon-reload
systemctl enable --now pdi-backup.timer
systemctl start pdi-backup.service        # first run now, then:
journalctl -u pdi-backup.service -n 20 --no-pager
ls -l /var/backups/pdi
```

Install the hardened service file the same way (`deploy/pdi.service` to `/etc/systemd/system/pdi.service`, then `systemctl daemon-reload && systemctl restart pdi`) and confirm with section 1. Check it with `systemd-analyze security pdi` and `systemd-analyze verify /etc/systemd/system/pdi.service` on the host. Run both commands on the host before relying on the unit file: the repository's files were written on a machine without systemd.

**Offsite copy.** A dump on the same machine does not protect against losing the machine. Set `PDI_BACKUP_OFFSITE_CMD` (in a drop-in for `pdi-backup.service`) to a command that takes the dump path as its only argument, for example an `rclone copyto` to a bucket the operator owns, or `scp` to a second host. It is not enabled by default because it needs an account only the operator can create. A backup with no offsite copy is incomplete.

**Restore.** Always into a scratch database first:

```bash
sudo -u postgres createdb pdi_restore_test
sudo -u postgres pg_restore --no-owner --dbname=pdi_restore_test /var/backups/pdi/pdi_<timestamp>.dump
sudo -u postgres psql -d pdi_restore_test -c "select level, count(*) from geographies group by level order by level;"
```

Expect county 72 and tract 1,542 for the Wisconsin instance. To replace the live database: `systemctl stop pdi`, rename the live database (`ALTER DATABASE pdi RENAME TO pdi_old_<date>`), restore into a new `pdi` owned by the application role (`pg_restore --create` or `createdb -O` then `pg_restore --no-owner --role=<app role>`), run `pdi migrate up`, `systemctl start pdi`, then section 1. Keep `pdi_old_<date>` until you are sure. **Test a restore at least once per quarter**: a backup nobody has restored is a guess.

## 6. Logs

- Service logs go to journald. Cap them in `/etc/systemd/journald.conf` (`SystemMaxUse=500M`, `MaxRetentionSec=30day`), then `systemctl restart systemd-journald`. Check with `journalctl --disk-usage`.
- Caddy's access log (`Caddyfile.example`) rotates at 50 MiB and keeps 10 files, or 30 days.
- Logs contain visitor IP addresses. Do not copy them into the repository.

## 7. Lock the origin to Cloudflare

Lock the origin so that only Cloudflare reaches it: the per-visitor chat limit trusts the `CF-Connecting-IP` header, which only Cloudflare should send. Do at least one of these (the first is in `deploy/Caddyfile.example`):

1. **Caddy rule.** Install the Caddyfile from `deploy/Caddyfile.example`. It answers 403 to any connection not from a Cloudflare range and serves the site hostnames only (the apex and `api.`; `www.` gets a permanent redirect to the apex). The file is written for Caddy 2.6 and sets no `trusted_proxies`. When the host's Caddy serves other sites, merge the `cloudflare_only` snippet and the PDI site blocks into the existing Caddyfile; never replace that file with the example. Check:
   `curl -s -o /dev/null -w '%{http_code}\n' --resolve policydatainfrastructure.com:443:<origin address> https://policydatainfrastructure.com/health` must print `403`, while the same URL through Cloudflare prints `200`. After the Cloudflare-only rule is in place, a direct `--resolve` check answering 403 is by design, not a fault.
2. **Firewall.** Allow ports 80 and 443 from Cloudflare's ranges only. If you do, automatic certificates need the DNS challenge, or a Cloudflare Origin CA certificate, because Let's Encrypt can no longer reach the origin.
3. **Cloudflare Tunnel or Authenticated Origin Pulls.** Stronger than address ranges: a tunnel needs no open port at all; authenticated pulls make Caddy require Cloudflare's client certificate.

Cloudflare's published ranges: https://www.cloudflare.com/ips-v4 and https://www.cloudflare.com/ips-v6. The example was written with the lists fetched on 2026-11-30. Check for changes every quarter:

```bash
curl -s https://www.cloudflare.com/ips-v4 https://www.cloudflare.com/ips-v6 | tr '\n' ' ' | wc -w   # 22 on 2026-11-30
```

If the count or the ranges differ, update the `remote_ip` line in the Caddyfile and `systemctl reload caddy`, and update the same list in the app (`DefaultCloudflareRanges` in `pkg/gateway/clientip.go`, or set `PDI_CLOUDFLARE_RANGES` in `/etc/pdi/env` without a rebuild). Also make sure PostgreSQL listens on localhost only (`listen_addresses = 'localhost'`, and nothing on port 5432 in the firewall).

## 8. Two traps found in the November 2026 audit

1. **Files that git ignores never reach a clean build.** The map's two boundary files, `cmd/pdi/frontend/tracts.geojson` and `counties.geojson`, were ignored by a `*.geojson` rule and were never committed. They sat on one machine, were embedded into the binary built there, and every other build (or a fresh clone) served a blank map. The ignore file now makes an exception for exactly those two paths, and `cmd/pdi/frontend_assets_test.go` fails when any `/static/...` file the pages refer to is missing from the embedded frontend. If you add a frontend asset, check `git status` shows it, and run `go test ./cmd/pdi/ -run TestFrontendStaticReferencesExist`.
2. **A deploy does not refresh the evidence-card table unless seeding is content-aware.** The cards come from the embedded `evidence_cards.json`. Before this change a deploy replaced the file inside the binary but left the old rows in the database, so the site kept showing old wording. Seeding now replaces the whole table with the embedded file's contents whenever the file's hash differs from the hash recorded at the last seed. After a deploy that changed `evidence_cards.json`, confirm: `curl -s 'https://policydatainfrastructure.com/v1/policy/evidence-cards?limit=1'` and compare a card's `key_finding` with the file.

## 9. Stored analyses and old vintage labels

After any data reload, list the stored analyses (`GET /v1/policy/analyses`) and read each one's vintage label. Re-run or retire any that carry an old label; the operator decides which. Do not cite an out-of-date entry. Stored LISA cluster labels written before the 2026-11-30 fix are recomputed from their stored quadrant code by a database migration, not by re-running analyses.

## 10. Secrets and passwords

- This repository does not hold secrets and must not. `/etc/pdi/env` holds the production ones.
- **Database password.** Give the production role its own strong password, kept only in `/etc/pdi/env` (mode 600). `PDI_ENV=production` makes the server refuse the built-in development connection string. To rotate it: change the role's password, update `/etc/pdi/env`, `systemctl restart pdi`, and confirm with section 1. Rotate whenever a value may have been exposed.
- A value that was ever committed stays in git history. Rewriting history is a separate decision for the owner; rotating makes an old value useless either way.
- `docker-compose.yml` refuses to start without `PDI_DB_PASSWORD`, and publishes the database on 127.0.0.1 only.

## 11. Things this repository cannot do for you

Switch off GitHub Pages and remove the custom domain in the repository settings; install the unit files and the Caddyfile on the host; open or close firewall rules; set up the uptime monitor and the offsite backup; turn on Dependabot alerts and branch protection for `main`.

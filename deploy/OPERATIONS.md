# Operations guide

How the production service is run, checked, backed up and rolled back. Written 2026-11-30.

This repository is public. **This file holds no secrets, no server address and no key names.** Where a step needs one, it says where the real value lives (the operator's password manager, `/etc/pdi/env` on the host). Do not paste any of them into this file, an issue, a handoff or a commit.

Production is one Go binary under systemd on a single host, with a native PostgreSQL + PostGIS database on the same host, behind Caddy and Cloudflare. Docker Compose (`docker-compose.yml`, `deploy/setup.sh`, `deploy/backup.sh`) is for local development only.

| Thing | Where |
|---|---|
| Binary | `/usr/local/bin/pdi`, owned by `dojo:dojo` (the frontend is embedded in it, so a deploy is a rebuild) |
| Service | `pdi.service` (`deploy/pdi.service`): runs as `User=pdi`. The file in this repository binds the loopback address (`pdi serve --host 127.0.0.1 --port 8340`), which is right behind Caddy on the same host; the unit installed on the production host today still runs `pdi serve --port 8340` (all interfaces) until the hardened file is installed |
| Environment | `/etc/pdi/env`, mode 0640, read by systemd as root (`EnvironmentFile=/etc/pdi/env`). Holds the database URL and API keys. Not in git. |
| Edge | Caddy 2.6.2, `/etc/caddy/Caddyfile` (`deploy/Caddyfile.example` is the template), proxying to `localhost:8340`; the `www` host redirects to the apex there |
| Database | PostgreSQL 16 on the host itself (local socket or localhost), not a container |
| Backups | `/var/backups/pdi/` (`deploy/backup-native.sh`, `pdi-backup.service`, `pdi-backup.timer`) |

Settings the new build reads from `/etc/pdi/env` (names only; the values stay on the host): `PDI_ENV=production` makes the server refuse to start on the built-in local-development database string, and `PDI_HOST=127.0.0.1` binds it to loopback so it cannot be reached around Caddy (the default is `0.0.0.0`). Check both are present before the first start of a new build.

## 1. Confirm what is running

`GET /health` is liveness. `GET /readyz` also checks the database.

```bash
curl -s https://policydatainfrastructure.com/health
curl -s https://policydatainfrastructure.com/readyz
```

A build that includes the version handler answers `{"status":"ok","version":"...","commit":"..."}`. Compare `commit` with the commit you meant to ship. **A deploy is confirmed only when `commit` matches.** On 2026-11-30 the live service answered `{"status":"ok"}` with no version, which means it was built before that handler existed: the last recorded production build is `v0.1.0-173-g3ddac10` (2026-09-30), and the main branch was already eight commits ahead of it.

On the host, `pdi version` prints the version, commit and build date of the installed binary, and `systemctl status pdi` shows how long it has been up.

After any deploy, run the smoke test from a checkout: `./smoke-test.sh https://policydatainfrastructure.com` (read-only requests).

## 2. Deploy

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
6. `systemctl stop pdi` (it drains in-flight requests for up to 45 seconds), `install -o dojo -g dojo -m 755 /tmp/pdi-new /usr/local/bin/pdi`, `systemctl start pdi`.
7. Confirm with section 1. Watch `journalctl -u pdi -f` for the first minute.

## 3. Roll back

The binary and the database roll back separately.

**Binary.** Put the saved copy back and restart:

```bash
systemctl stop pdi
install -o dojo -g dojo -m 755 /usr/local/bin/pdi.bak-<timestamp> /usr/local/bin/pdi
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

Install the hardened service file the same way (`deploy/pdi.service` to `/etc/systemd/system/pdi.service`, then `systemctl daemon-reload && systemctl restart pdi`) and confirm with section 1. Check it with `systemd-analyze security pdi` and `systemd-analyze verify /etc/systemd/system/pdi.service` on the host. The repository's files were written on a machine without systemd, so they have **not** been run through those two commands yet.

**Offsite copy.** A dump on the same machine does not protect against losing the machine. Set `PDI_BACKUP_OFFSITE_CMD` (in a drop-in for `pdi-backup.service`) to a command that takes the dump path as its only argument, for example an `rclone copyto` to a bucket the operator owns, or `scp` to a second host. It is not enabled by default because it needs an account only the operator can create. Until it is set, treat the backup as incomplete.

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

Before this was fixed, the server answered directly on its own address, skipping Cloudflare, and the per-visitor chat limit trusts the `CF-Connecting-IP` header that only Cloudflare should be sending. Do at least one of these (the first is in `deploy/Caddyfile.example`):

1. **Caddy rule.** Install the Caddyfile from `deploy/Caddyfile.example`. It answers 403 to any connection not from a Cloudflare range and serves the site hostnames only (the apex and `api.`; `www.` gets a permanent redirect to the apex, as it does now). The file is written for Caddy 2.6.2 and sets no `trusted_proxies`, like the live config. Before replacing `/etc/caddy/Caddyfile`, compare it with the live file and keep anything the live one does that the example does not. Check:
   `curl -s -o /dev/null -w '%{http_code}\n' --resolve policydatainfrastructure.com:443:<origin address> https://policydatainfrastructure.com/health` must print `403`, while the same URL through Cloudflare prints `200`.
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

## 9. Pending operator review: stored analyses from April 2026

Some stored analyses (composites and a correlation matrix computed on 2026-04-16, before the tract reload) carry old vintage labels (2019 or 2022) and are still listed by the API and on the briefs page. They should be re-run or retired. The operator decides which; the SQL for it is in the store-core report for this fix set and is not repeated here. Until then, treat those entries as out of date and do not cite them. Stored LISA cluster labels written before the 2026-11-30 fix are recomputed from their stored quadrant code by a database migration, not by re-running analyses.

## 10. Secrets and passwords

- This repository does not hold secrets and must not. `/etc/pdi/env` holds the production ones.
- **Rotate the production database password.** An earlier version of the project documentation described a development login for the production database. Change the production role's password, update `/etc/pdi/env`, `systemctl restart pdi`, and confirm with section 1. Do it even if you believe the old value was never the real one.
- The old values remain in git history. Rewriting history is a separate decision for the owner; rotating makes the old values useless either way.
- `docker-compose.yml` refuses to start without `PDI_DB_PASSWORD`, and publishes the database on 127.0.0.1 only.

## 11. Things this repository cannot do for you

Switch off GitHub Pages and remove the custom domain in the repository settings; install the unit files and the Caddyfile on the host; open or close firewall rules; set up the uptime monitor and the offsite backup; turn on Dependabot alerts and branch protection for `main`.

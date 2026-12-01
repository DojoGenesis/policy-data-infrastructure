#!/usr/bin/env bash
# deploy/backup-native.sh - dump the PDI database from a NATIVE PostgreSQL install.
#
# This is the backup production uses. (deploy/backup.sh is for the Docker
# Compose setup only.) It is meant to run as the `postgres` system user from
# pdi-backup.service, so it needs no password: it connects over the local
# socket with peer authentication.
#
# What it does, in order:
#   1. pg_dump in custom format (-Fc) into a hidden ".partial" file;
#   2. checks the dump: pg_restore --list must read it, and it must list the
#      geographies table (a dump of the wrong database fails here);
#   3. renames it to pdi_<UTC timestamp>.dump (so a half-written file never
#      looks like a backup) and writes a .sha256 beside it;
#   4. prunes dumps older than PDI_BACKUP_KEEP_DAYS, but always keeps the
#      newest PDI_BACKUP_KEEP_MIN;
#   5. optionally runs PDI_BACKUP_OFFSITE_CMD with the new file path as $1.
#
# Settings (environment, all optional):
#   PDI_BACKUP_DB            database name              default: pdi
#   PDI_BACKUP_DIR           where dumps go             default: /var/backups/pdi
#   PDI_BACKUP_KEEP_DAYS     delete dumps older than    default: 14
#   PDI_BACKUP_KEEP_MIN      never keep fewer than      default: 3
#   PDI_BACKUP_OFFSITE_CMD   command run as: CMD <dump file>. Not set by
#                            default: a copy on the same machine is not a
#                            backup against losing the machine. See
#                            deploy/OPERATIONS.md for an example.
#
# Restore steps are in deploy/OPERATIONS.md.

set -euo pipefail
umask 077

DB_NAME="${PDI_BACKUP_DB:-pdi}"
BACKUP_DIR="${PDI_BACKUP_DIR:-/var/backups/pdi}"
KEEP_DAYS="${PDI_BACKUP_KEEP_DAYS:-14}"
KEEP_MIN="${PDI_BACKUP_KEEP_MIN:-3}"

case "$KEEP_DAYS$KEEP_MIN" in
    *[!0-9]*) echo "backup: PDI_BACKUP_KEEP_DAYS and PDI_BACKUP_KEEP_MIN must be whole numbers" >&2; exit 2 ;;
esac

mkdir -p "$BACKUP_DIR"
stamp="$(date -u +%Y%m%dT%H%M%SZ)"
final="$BACKUP_DIR/pdi_${stamp}.dump"
partial="$BACKUP_DIR/.pdi_${stamp}.dump.partial"

cleanup() { rm -f "$partial"; }
trap cleanup EXIT

echo "backup: dumping database '$DB_NAME' to $final"
pg_dump --format=custom --dbname="$DB_NAME" --file="$partial"

# Verify before the file gets a real name.
if ! listing="$(pg_restore --list "$partial")"; then
    echo "backup: pg_restore could not read the dump; keeping nothing" >&2
    exit 1
fi
if ! grep -q ' TABLE public geographies ' <<<"$listing"; then
    echo "backup: dump does not list the geographies table; wrong database? keeping nothing" >&2
    exit 1
fi

mv "$partial" "$final"
( cd "$BACKUP_DIR" && sha256sum "$(basename "$final")" > "$(basename "$final").sha256" )
echo "backup: wrote $(basename "$final") ($(wc -c < "$final") bytes)"

# Prune: newest first; skip the newest KEEP_MIN; delete the rest if old enough.
mapfile -t dumps < <(find "$BACKUP_DIR" -maxdepth 1 -name 'pdi_*.dump' -type f | sort -r)
index=0
for f in "${dumps[@]}"; do
    index=$((index + 1))
    [ "$index" -le "$KEEP_MIN" ] && continue
    if [ -n "$(find "$f" -mtime +"$KEEP_DAYS" -print)" ]; then
        rm -f "$f" "$f.sha256"
        echo "backup: pruned $(basename "$f")"
    fi
done

if [ -n "${PDI_BACKUP_OFFSITE_CMD:-}" ]; then
    echo "backup: running offsite command"
    # Word splitting of the command is intended (it may carry arguments).
    # shellcheck disable=SC2086
    $PDI_BACKUP_OFFSITE_CMD "$final"
fi

#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

# Builds (fast if already built) and deletes from Saved Messages the message of
# each media file downloaded by savemedia (reads the msg id from the file name prefix).
#
# WARNING: deleting is PERMANENT. By default it runs in dry-run mode (only lists).
# Pass --confirm to really delete:
#
#   ./run-delete-media.sh                 # dry-run: only lists what would be deleted
#   ./run-delete-media.sh --confirm       # really deletes
#   ./run-delete-media.sh --dir photos    # scans another folder
#
go build -o deletemedia ./cmd/deletemedia

./deletemedia --dir media "$@"

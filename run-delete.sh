#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

# Builds (fast if already built) and runs the deleter.
go build -o deletesaved ./cmd/deletesaved

# Deletes from Saved Messages exactly the IDs listed in the .txt.
#
# WARNING: deleting is PERMANENT. By default it runs in dry-run mode (only lists).
# Pass --confirm to really delete:
#
#   ./run-delete.sh                       # dry-run: only lists what would be deleted
#   ./run-delete.sh --confirm             # really deletes
#   ./run-delete.sh --in other.txt        # uses another ID file
#
./deletesaved --in saved_messages.txt "$@"

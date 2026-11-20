#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

# Builds (fast if already built) and runs the link exporter.
go build -o savelinks ./cmd/savelinks

# Exports ONLY the link messages from Saved Messages to a .txt.
# The format is the same as processtelegram, so the generated file also serves
# as a source of IDs for deletesaved:
#
#   ./run-links.sh                        # generates saved_links.txt
#   ./run-links.sh --out other.txt       # uses another output file
#
./savelinks --out saved_links.txt "$@"

#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

# Builds (fast if already built) and downloads all media from Saved Messages
# in the highest available quality to a local folder (git-ignored).
#
#   ./run-media.sh                        # downloads to ./media
#   ./run-media.sh --out photos            # another output folder
#   ./run-media.sh --workers 6 --threads 4  # more parallelism
#
# Re-running resumes where it left off: it skips files that already exist with
# the expected size.
go build -o savemedia ./cmd/savemedia

./savemedia --out media "$@"

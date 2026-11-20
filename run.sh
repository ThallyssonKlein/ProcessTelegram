#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

# Builds (fast if already built) and runs.
go build -o processtelegram .

# Reads credentials from .env automatically.
# The first time, Telegram sends a code to the app — type it when prompted.
./processtelegram --out saved_messages.txt --workers 8 "$@"

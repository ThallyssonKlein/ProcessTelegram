#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

# Builds (fast if already built) and imports a file exported from Telegram
# into Notion. Reads NOTION_TOKEN and NOTION_DATABASE_ID from .env.
#
#   # first time: create the database and copy the ID into .env
#   ./run-notion.sh -create-under <PAGE_ID>
#
#   # import (resumes where it left off via the <in>.notion-done checkpoint)
#   ./run-notion.sh -in saved_messages.txt
#   ./run-notion.sh -in saved_links.txt
#
go build -o tonotion ./cmd/tonotion

./tonotion "$@"

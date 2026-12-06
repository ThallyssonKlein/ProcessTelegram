# 📬 ProcessTelegram

> Export, download, clean up and migrate your Telegram **Saved Messages** to **Notion** — straight from the terminal, in Go.

If you use *Saved Messages* as a notepad and link dump, you know how it turns into an endless mess. This project fixes that in three steps:

```
Telegram ──► .txt / media/ ──► (delete from Telegram) ──► Notion
   export     inspect              optional              import
```

The exported `.txt` (or the downloaded `media/` folder) is the contract between the tools: you review what was exported **before** deleting or importing anything.

## ✨ Tools

| Command | What it does |
|---|---|
| `processtelegram` | Exports plain-text messages to `saved_messages.txt` (worker pool plus a `processText` hook for translation/cleanup) |
| `savelinks` | Exports only link messages (previews and plain-text URLs) to `saved_links.txt` |
| `deletesaved` | Deletes from Telegram the messages listed in the `.txt` (**dry-run by default**) |
| `tonotion` | Imports the `.txt` into a Notion database, with retry and checkpointing |
| `savemedia` | Downloads all media (photos, videos, audio, documents) in the highest available quality to `./media`, resumable |
| `deletemedia` | Deletes from Telegram the messages behind the files in `./media` (**dry-run by default**) |

> ℹ️ Text and links go through the `.txt` tools; photos, videos, audio and documents go through `savemedia`. Media is not imported into Notion.

## 🚀 Getting started

### Prerequisites

- [Go](https://go.dev/dl/) 1.21+
- Telegram `api_id` and `api_hash` from <https://my.telegram.org> (*API development tools*)
- For Notion: an [integration](https://www.notion.so/my-integrations) with access to the target page

### Configuration

```bash
cp .env.example .env
```

```env
TG_API_ID=123456
TG_API_HASH=xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
TG_PHONE=+5511999998888

# Notion only
NOTION_TOKEN=secret_xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
NOTION_DATABASE_ID=xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
```

On first use, Telegram sends you a code (and asks for your 2FA password, if any), which you type in the terminal. The session is saved to `session.json`.

## 🧭 Usage

Each tool has a `run-*.sh` script that builds and runs it with sensible defaults.

```bash
./run.sh                      # export texts      → saved_messages.txt
./run-links.sh                # export links      → saved_links.txt
./run-notion.sh -in saved_messages.txt   # import into Notion
./run-delete.sh               # simulate deletion (dry-run)
./run-delete-links.sh         # same, for saved_links.txt
./run-media.sh                # download all media → ./media
./run-delete-media.sh         # simulate deleting the messages behind ./media (dry-run)
```

### Downloading media

```bash
./run-media.sh                          # downloads to ./media
./run-media.sh --out photos             # another output folder
./run-media.sh --workers 6 --threads 4  # more parallelism
```

Files are organized into subfolders by type (`photos/`, `videos/`, `audios/`, `images/`, `stickers/`, `documents/`) and named `<msgID>_<original name>`. Photos are saved at their largest size and documents are the untouched originals. Downloads go to a `.part` file first, and re-running skips files that already exist with the expected size, so it is safe to interrupt.

### First time with Notion

```bash
./run-notion.sh -create-under <PAGE_ID>   # creates the database and prints its ID
# copy the ID into NOTION_DATABASE_ID in .env, then:
./run-notion.sh -in saved_links.txt
```

### ⚠️ Deleting is permanent

`deletesaved` only **lists** IDs by default. To actually delete:

```bash
./run-delete.sh --confirm
```

It deletes exactly the IDs present in the `.txt` — it does not rescan Telegram — so only what you already inspected is removed.

`deletemedia` works the same way, but takes its IDs from the `<msgID>_` prefix of the file names in `./media` (ignoring incomplete `.part` files), so only messages whose media is already on disk are deleted:

```bash
./run-delete-media.sh             # dry-run
./run-delete-media.sh --confirm   # really delete
```

## 📄 `.txt` format

```
----- msg 12345 | 2025-01-31 14:22:05 -----
Message text,
possibly spanning several lines.

```

If you change the header, update the regexes in `cmd/deletesaved` and `cmd/tonotion`.

## 🏗️ How it works

- **MTProto** via [`gotd/td`](https://github.com/gotd/td), with `floodwait` (automatic wait on `FLOOD_WAIT`) and a ~10 req/s rate limit.
- **Notion** via plain REST: a worker pool sharing a global limiter (~3 req/s), with exponential backoff retry honoring `Retry-After`.
- **Media downloads** use the `gotd/td` downloader: files run in a worker pool, and each large file is split across several threads, all behind the same floodwait/ratelimit middlewares.
- **Resumable**: `tonotion` records each created message in `<file>.notion-done`; running it again skips what was already imported.
- **Schema by type**: the importer identifies Notion columns by type (title/date/number/url/select), not by name.
- Notion limits handled: titles and text truncated to 2000 characters; body split into blocks of up to 2000 characters.

## 🔒 Security

`.env` and `session.json` give access to your account. They are git-ignored and must **never** be committed.

## 🛠️ Development

```bash
go build -o processtelegram .
go build -o savelinks   ./cmd/savelinks
go build -o tonotion    ./cmd/tonotion
go build -o deletesaved ./cmd/deletesaved
go build -o savemedia   ./cmd/savemedia
go build -o deletemedia ./cmd/deletemedia
go vet ./...
```

## 📄 License

Released under the [MIT License](LICENSE).

// Command savemedia reads your "Saved Messages" (self peer) and downloads ALL
// media and files (photos, videos, audio, documents) to a local folder,
// always in the highest available quality (the largest PhotoSize for photos and
// the original document, without recompression).
//
// Reading the history is sequential and rate-limited (that is where the
// Telegram API limits bite); downloads run in a parallel worker pool, and each
// large file is downloaded in several threads. All traffic goes through the
// floodwait + ratelimit middlewares, so the parallelism respects the API cap.
// Re-running the command skips files that already exist with the right size.
//
//	./savemedia                         # downloads to ./media
//	./savemedia --out photos --workers 6 # another folder, more workers
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/joho/godotenv"

	"github.com/gotd/contrib/middleware/floodwait"
	"github.com/gotd/contrib/middleware/ratelimit"
	"github.com/gotd/td/session"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/telegram/auth"
	"github.com/gotd/td/telegram/downloader"
	"github.com/gotd/td/telegram/query"
	"github.com/gotd/td/tg"
	"golang.org/x/time/rate"
)

func main() {
	var (
		out         = flag.String("out", "media", "output folder for the media")
		workers     = flag.Int("workers", 4, "files downloaded in parallel")
		threads     = flag.Int("threads", 4, "threads per file (for large files)")
		batch       = flag.Int("batch", 100, "messages per page when reading (max 100)")
		sessionFile = flag.String("session", "session.json", "session file (keeps you logged in)")
		envFile     = flag.String("env", ".env", ".env file with credentials")
	)
	flag.Parse()

	if err := godotenv.Load(*envFile); err != nil && !os.IsNotExist(err) {
		log.Fatalf("reading %s: %v", *envFile, err)
	}

	apiID, err := strconv.Atoi(os.Getenv("TG_API_ID"))
	if err != nil {
		log.Fatal("set TG_API_ID (get it at https://my.telegram.org)")
	}
	apiHash := os.Getenv("TG_API_HASH")
	if apiHash == "" {
		log.Fatal("set TG_API_HASH (get it at https://my.telegram.org)")
	}
	phone := os.Getenv("TG_PHONE")
	if phone == "" {
		log.Fatal("set TG_PHONE (e.g. +5511999998888)")
	}

	ctx := context.Background()
	if err := run(ctx, apiID, apiHash, phone, *sessionFile, *out, *workers, *threads, *batch); err != nil {
		log.Fatal(err)
	}
}

// mediaJob describes a file to download: where it comes from, where it goes and
// the expected size (used to skip already-complete downloads).
type mediaJob struct {
	msgID int
	date  time.Time
	loc   tg.InputFileLocationClass
	name  string // final file name (already prefixed with the msg id)
	size  int64  // expected size in bytes (0 = unknown)
	kind  string // "photo", "document", etc. — for logging only
	dir   string // per-type subfolder: "photos", "videos", "documents", ...
}

func run(ctx context.Context, apiID int, apiHash, phone, sessionPath, outDir string, workers, threads, batch int) error {
	if err := os.MkdirAll(outDir, 0755); err != nil {
		return fmt.Errorf("creating folder %s: %w", outDir, err)
	}

	client := telegram.NewClient(apiID, apiHash, telegram.Options{
		SessionStorage: &sessionStorageFile{Path: sessionPath},
		Middlewares: []telegram.Middleware{
			// Automatically waits when Telegram returns FLOOD_WAIT.
			floodwait.NewSimpleWaiter(),
			// Safety cap: ~10 req/s with a small burst.
			ratelimit.New(rate.Every(time.Millisecond*100), 5),
		},
	})

	return client.Run(ctx, func(ctx context.Context) error {
		flow := auth.NewFlow(termAuth{phone: phone}, auth.SendCodeOptions{})
		if err := client.Auth().IfNecessary(ctx, flow); err != nil {
			return fmt.Errorf("auth: %w", err)
		}
		api := client.API()

		// 1) Sequential, rate-limited scan of the history, building the job
		//    list. No download happens here — it only collects the media locations.
		log.Println("reading Saved Messages (looking for media)...")
		iter := query.Messages(api).
			GetHistory(&tg.InputPeerSelf{}).
			BatchSize(batch).
			Iter()

		var jobs []mediaJob
		var scanned int
		for iter.Next(ctx) {
			scanned++
			if scanned%500 == 0 {
				log.Printf("  ...%d messages scanned, %d media so far", scanned, len(jobs))
			}
			m, ok := iter.Value().Msg.(*tg.Message)
			if !ok || m.Media == nil {
				continue
			}
			if j, ok := jobFromMedia(m); ok {
				jobs = append(jobs, j)
			}
		}
		if err := iter.Err(); err != nil {
			return fmt.Errorf("reading history: %w", err)
		}
		log.Printf("scan complete: %d messages, %d media to download", scanned, len(jobs))
		if len(jobs) == 0 {
			return nil
		}

		// 2) Parallel download (worker pool). The ratelimit middleware
		//    ensures the parallelism does not blow past the Telegram API cap.
		dl := downloader.NewDownloader()
		var (
			downloaded int64
			skipped    int64
			failed     int64
			bytesGot   int64
			nextIdx    int64 // counter only to number the logs (X/N)
		)
		total := len(jobs)

		jobsCh := make(chan mediaJob)
		var wg sync.WaitGroup
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func(worker int) {
				defer wg.Done()
				for j := range jobsCh {
					n := atomic.AddInt64(&nextIdx, 1)
					dir := filepath.Join(outDir, j.dir)
					if err := os.MkdirAll(dir, 0755); err != nil {
						atomic.AddInt64(&failed, 1)
						log.Printf("[%d/%d] FAILED to create %s: %v", n, total, dir, err)
						continue
					}
					rel := filepath.Join(j.dir, j.name)
					path := filepath.Join(dir, j.name)

					// Skip if it already exists with the expected size (resume).
					if fi, err := os.Stat(path); err == nil && (j.size == 0 || fi.Size() == j.size) {
						atomic.AddInt64(&skipped, 1)
						log.Printf("[%d/%d] skipping (already exists) msg %d -> %s", n, total, j.msgID, rel)
						continue
					}

					log.Printf("[%d/%d] downloading msg %d (%s, %s) -> %s",
						n, total, j.msgID, j.kind, humanSize(j.size), rel)
					start := time.Now()

					tmp := path + ".part"
					if _, err := dl.Download(api, j.loc).WithThreads(threads).ToPath(ctx, tmp); err != nil {
						atomic.AddInt64(&failed, 1)
						log.Printf("[%d/%d] FAILED msg %d (%s): %v", n, total, j.msgID, rel, err)
						os.Remove(tmp)
						continue
					}
					if err := os.Rename(tmp, path); err != nil {
						atomic.AddInt64(&failed, 1)
						log.Printf("[%d/%d] FAILED to finalize %s: %v", n, total, rel, err)
						os.Remove(tmp)
						continue
					}

					got := int64(0)
					if fi, err := os.Stat(path); err == nil {
						got = fi.Size()
					}
					atomic.AddInt64(&bytesGot, got)
					done := atomic.AddInt64(&downloaded, 1)
					log.Printf("[%d/%d] OK msg %d -> %s (%s in %s) | %d downloaded",
						n, total, j.msgID, rel, humanSize(got), time.Since(start).Round(time.Millisecond), done)
				}
			}(w)
		}

		for _, j := range jobs {
			jobsCh <- j
		}
		close(jobsCh)
		wg.Wait()

		log.Printf("done: %d downloaded, %d skipped (already existed), %d failures | total %s in %s",
			downloaded, skipped, failed, humanSize(bytesGot), outDir)
		if failed > 0 {
			return fmt.Errorf("%d downloads failed — run again to resume (skips the ones already downloaded)", failed)
		}
		return nil
	})
}

// jobFromMedia extracts the download location, file name and size from a
// message with media. Returns ok=false for types without a downloadable file
// (e.g. webpage, geo, contact).
func jobFromMedia(m *tg.Message) (mediaJob, bool) {
	date := time.Unix(int64(m.Date), 0)
	switch media := m.Media.(type) {
	case *tg.MessageMediaPhoto:
		p, ok := media.Photo.(*tg.Photo)
		if !ok {
			return mediaJob{}, false
		}
		thumb, size := largestPhotoSize(p)
		if thumb == "" {
			return mediaJob{}, false
		}
		name := fmt.Sprintf("%d_photo_%d.jpg", m.ID, p.ID)
		return mediaJob{
			msgID: m.ID, date: date,
			loc:  p.AsInputPhotoFileLocation(thumb),
			name: name, size: size, kind: "photo", dir: "photos",
		}, true

	case *tg.MessageMediaDocument:
		d, ok := media.Document.(*tg.Document)
		if !ok {
			return mediaJob{}, false
		}
		name := documentName(m.ID, d)
		kind := documentKind(d)
		return mediaJob{
			msgID: m.ID, date: date,
			loc:  d.AsInputDocumentFileLocation(""), // "" = original file, no thumb
			name: name, size: d.Size, kind: kind, dir: dirForKind(kind),
		}, true
	}
	return mediaJob{}, false
}

// largestPhotoSize picks the largest available size of a photo (largest area),
// which is the "maximum quality". It ignores the embedded stripped/cached thumbs.
func largestPhotoSize(p *tg.Photo) (thumbType string, size int64) {
	bestArea := -1
	for _, s := range p.Sizes {
		switch v := s.(type) {
		case *tg.PhotoSize:
			if area := v.W * v.H; area > bestArea {
				bestArea, thumbType, size = area, v.Type, int64(v.Size)
			}
		case *tg.PhotoSizeProgressive:
			mx := 0
			for _, n := range v.Sizes {
				if n > mx {
					mx = n
				}
			}
			if area := v.W * v.H; area > bestArea {
				bestArea, thumbType, size = area, v.Type, int64(mx)
			}
		// PhotoStrippedSize / PhotoCachedSize are tiny previews: ignored.
		}
	}
	return thumbType, size
}

// documentName builds a unique, readable file name: prefixed with the msg id
// (to avoid collisions and make tracing easy) and using the original name if any.
func documentName(msgID int, d *tg.Document) string {
	orig := ""
	for _, a := range d.Attributes {
		if fn, ok := a.(*tg.DocumentAttributeFilename); ok {
			orig = fn.FileName
			break
		}
	}
	if orig == "" {
		ext := extFromMime(d.MimeType)
		orig = fmt.Sprintf("doc_%d%s", d.ID, ext)
	}
	return fmt.Sprintf("%d_%s", msgID, sanitize(orig))
}

// documentKind gives a short label for the log based on the document attributes.
func documentKind(d *tg.Document) string {
	for _, a := range d.Attributes {
		switch a.(type) {
		case *tg.DocumentAttributeVideo:
			return "video"
		case *tg.DocumentAttributeAudio:
			return "audio"
		case *tg.DocumentAttributeSticker:
			return "sticker"
		case *tg.DocumentAttributeImageSize:
			return "image"
		}
	}
	return "document"
}

// dirForKind maps the kind label to the output subfolder name.
func dirForKind(kind string) string {
	switch kind {
	case "video":
		return "videos"
	case "audio":
		return "audios"
	case "sticker":
		return "stickers"
	case "image":
		return "images"
	default:
		return "documents"
	}
}

func extFromMime(mime string) string {
	switch strings.ToLower(strings.TrimSpace(mime)) {
	case "image/jpeg":
		return ".jpg"
	case "image/png":
		return ".png"
	case "image/gif":
		return ".gif"
	case "image/webp":
		return ".webp"
	case "video/mp4":
		return ".mp4"
	case "video/webm":
		return ".webm"
	case "video/quicktime":
		return ".mov"
	case "audio/mpeg":
		return ".mp3"
	case "audio/ogg":
		return ".ogg"
	case "application/pdf":
		return ".pdf"
	case "application/zip":
		return ".zip"
	}
	return ".bin"
}

// sanitize replaces path separators with "_" so the name cannot escape the folder.
func sanitize(name string) string {
	name = strings.TrimSpace(name)
	name = strings.NewReplacer("/", "_", "\\", "_", "\x00", "").Replace(name)
	if name == "" || name == "." || name == ".." {
		return "file"
	}
	return name
}

func humanSize(n int64) string {
	if n <= 0 {
		return "? B"
	}
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := int64(unit), 0
	for m := n / unit; m >= unit; m /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %cB", float64(n)/float64(div), "KMGTPE"[exp])
}

// --- Terminal authentication (same as the other commands) ---

type termAuth struct {
	phone string
}

func (a termAuth) Phone(_ context.Context) (string, error) { return a.phone, nil }

func (a termAuth) Password(_ context.Context) (string, error) {
	fmt.Print("2FA password (leave empty if none): ")
	var p string
	fmt.Scanln(&p)
	return strings.TrimSpace(p), nil
}

func (a termAuth) Code(_ context.Context, _ *tg.AuthSentCode) (string, error) {
	fmt.Print("Code received on Telegram: ")
	var c string
	fmt.Scanln(&c)
	return strings.TrimSpace(c), nil
}

func (a termAuth) AcceptTermsOfService(_ context.Context, _ tg.HelpTermsOfService) error {
	return nil
}

func (a termAuth) SignUp(_ context.Context) (auth.UserInfo, error) {
	return auth.UserInfo{}, fmt.Errorf("account not registered")
}

type sessionStorageFile = session.FileStorage

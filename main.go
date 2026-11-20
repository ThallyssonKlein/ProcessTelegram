// Command processtelegram reads all messages from your "Saved Messages"
// (self peer) via MTProto, keeps only plain-text ones and writes them to a .txt.
//
// Reading the history is sequential and bound by rate limit / floodwait
// (that is where the Telegram API limits bite). Per-message processing
// runs in parallel in a worker pool, and the output preserves the original
// order.
package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/joho/godotenv"

	"github.com/gotd/contrib/middleware/floodwait"
	"github.com/gotd/contrib/middleware/ratelimit"
	"github.com/gotd/td/session"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/telegram/auth"
	"github.com/gotd/td/telegram/query"
	"github.com/gotd/td/tg"
	"golang.org/x/time/rate"
)

func main() {
	var (
		out     = flag.String("out", "saved_messages.txt", "output file")
		workers = flag.Int("workers", 8, "number of parallel workers to process messages")
		batch   = flag.Int("batch", 100, "messages per page when reading (max 100)")
		sessionFile = flag.String("session", "session.json", "session file (keeps you logged in)")
		envFile     = flag.String("env", ".env", ".env file with credentials")
	)
	flag.Parse()

	// Load .env if it exists; variables already set in the environment take precedence.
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
	if err := run(ctx, apiID, apiHash, phone, *sessionFile, *out, *workers, *batch); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, apiID int, apiHash, phone, sessionPath, outPath string, workers, batch int) error {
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
		// Login (only asks for code/password the first time; afterwards uses the session).
		flow := auth.NewFlow(termAuth{phone: phone}, auth.SendCodeOptions{})
		if err := client.Auth().IfNecessary(ctx, flow); err != nil {
			return fmt.Errorf("auth: %w", err)
		}

		api := client.API()

		// 1) Sequential, rate-limited read of the Saved Messages history.
		type item struct {
			idx  int
			id   int
			date time.Time
			text string
		}
		var items []item

		log.Println("reading Saved Messages...")
		iter := query.Messages(api).
			GetHistory(&tg.InputPeerSelf{}).
			BatchSize(batch).
			Iter()

		i := 0
		for iter.Next(ctx) {
			m, ok := iter.Value().Msg.(*tg.Message)
			if !ok {
				continue // service messages, etc.
			}
			// "plain text only": no media and non-empty content.
			if m.Media != nil {
				continue
			}
			if strings.TrimSpace(m.Message) == "" {
				continue
			}
			items = append(items, item{
				idx:  i,
				id:   m.ID,
				date: time.Unix(int64(m.Date), 0),
				text: m.Message,
			})
			i++
		}
		if err := iter.Err(); err != nil {
			return fmt.Errorf("reading history: %w", err)
		}
		log.Printf("%d text messages found", len(items))

		// 2) Parallel processing (worker pool).
		//    processText is where you plug in heavy per-message work.
		results := make([]item, len(items))
		jobs := make(chan int)
		var wg sync.WaitGroup
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for k := range jobs {
					it := items[k]
					it.text = processText(it.text)
					results[k] = it // fixed index => order preserved
				}
			}()
		}
		for k := range items {
			jobs <- k
		}
		close(jobs)
		wg.Wait()

		// 3) Write in the original order (newest -> oldest, as Telegram returns it).
		sort.SliceStable(results, func(a, b int) bool { return results[a].idx < results[b].idx })

		f, err := os.Create(outPath)
		if err != nil {
			return err
		}
		defer f.Close()
		bw := bufio.NewWriter(f)
		defer bw.Flush()

		for _, it := range results {
			fmt.Fprintf(bw, "----- msg %d | %s -----\n%s\n\n",
				it.id, it.date.Format("2006-01-02 15:04:05"), it.text)
		}

		log.Printf("written to %s", outPath)
		return nil
	})
}

// processText is where the parallel per-message work goes.
// By default it is the identity; swap it for translation, cleanup, API calls, etc.
func processText(s string) string {
	return s
}

// --- Terminal authentication ---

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

// sessionStorageFile persists the session on disk so you do not log in every time.
type sessionStorageFile = session.FileStorage

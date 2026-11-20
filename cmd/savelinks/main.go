// Command savelinks reads your "Saved Messages" (self peer) and exports ONLY the
// messages that are links: both those that come with a page preview
// (MessageMediaWebPage) — which processtelegram discards because they have "media" —
// and plain-text ones containing a URL.
//
// The output uses the same header format as processtelegram
// ("----- msg <id> | <date> -----"), so the file generated here can also be
// used as a source of IDs for deletesaved.
package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"regexp"
	"strconv"
	"strings"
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

// urlRe detects a URL in the message text (http/https, www. or t.me/...).
var urlRe = regexp.MustCompile(`(?i)\b(?:https?://|www\.|t\.me/)\S+`)

func main() {
	var (
		out         = flag.String("out", "saved_links.txt", "output file")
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
	if err := run(ctx, apiID, apiHash, phone, *sessionFile, *out, *batch); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, apiID int, apiHash, phone, sessionPath, outPath string, batch int) error {
	client := telegram.NewClient(apiID, apiHash, telegram.Options{
		SessionStorage: &sessionStorageFile{Path: sessionPath},
		Middlewares: []telegram.Middleware{
			floodwait.NewSimpleWaiter(),
			ratelimit.New(rate.Every(time.Millisecond*100), 5),
		},
	})

	return client.Run(ctx, func(ctx context.Context) error {
		flow := auth.NewFlow(termAuth{phone: phone}, auth.SendCodeOptions{})
		if err := client.Auth().IfNecessary(ctx, flow); err != nil {
			return fmt.Errorf("auth: %w", err)
		}
		api := client.API()

		f, err := os.Create(outPath)
		if err != nil {
			return err
		}
		defer f.Close()
		bw := bufio.NewWriter(f)
		defer bw.Flush()

		log.Println("reading Saved Messages (looking for links)...")
		iter := query.Messages(api).
			GetHistory(&tg.InputPeerSelf{}).
			BatchSize(batch).
			Iter()

		n := 0
		for iter.Next(ctx) {
			m, ok := iter.Value().Msg.(*tg.Message)
			if !ok {
				continue // service messages, etc.
			}
			if !isLink(m) {
				continue
			}
			// The output preserves the order Telegram returns (newest -> oldest).
			fmt.Fprintf(bw, "----- msg %d | %s -----\n%s\n\n",
				m.ID, time.Unix(int64(m.Date), 0).Format("2006-01-02 15:04:05"), m.Message)
			n++
		}
		if err := iter.Err(); err != nil {
			return fmt.Errorf("reading history: %w", err)
		}

		log.Printf("%d link messages exported to %s", n, outPath)
		return nil
	})
}

// isLink reports whether the message is "a link": either it has a page preview
// attached, or the text contains a URL. It discards real media (photo/video/doc)
// even if the caption has a link, so only messages that are actually links are exported.
func isLink(m *tg.Message) bool {
	if strings.TrimSpace(m.Message) == "" {
		return false
	}
	if m.Media != nil {
		if _, isWebPage := m.Media.(*tg.MessageMediaWebPage); !isWebPage {
			return false // photo/video/document/etc.
		}
		return true // link with page preview
	}
	return urlRe.MatchString(m.Message) // plain text containing a URL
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

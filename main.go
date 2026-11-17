// whatsapp-mcp is a read-only WhatsApp MCP server built on whatsmeow.
//
//	whatsapp-mcp login            link your phone (QR code) and pull your message history
//	whatsapp-mcp login --relink   unlink and link again to re-sync full history
//	whatsapp-mcp serve            run the MCP server over stdio (what Claude launches)
//	whatsapp-mcp status           show what's cached
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	_ "github.com/mattn/go-sqlite3"
	"github.com/mdp/qrterminal/v3"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
)

func main() {
	fs := flag.NewFlagSet("whatsapp-mcp", flag.ExitOnError)
	dataDir := fs.String("data-dir", defaultDataDir(), "where the session and message cache live (env WHATSAPP_MCP_DATA)")
	logLevel := fs.String("log-level", "WARN", "DEBUG, INFO, WARN or ERROR (logs go to stderr)")
	idle := fs.Duration("idle", 3*time.Minute, "login: exit after this long with no new history from the phone")
	relink := fs.Bool("relink", false, "login: unlink this device and link again, to re-sync full history (keeps cached messages)")

	cmd := "serve"
	args := os.Args[1:]
	if len(args) > 0 && args[0] != "" && args[0][0] != '-' {
		cmd, args = args[0], args[1:]
	}
	_ = fs.Parse(args)

	if err := os.MkdirAll(*dataDir, 0o700); err != nil {
		fatal(err)
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	var err error
	switch cmd {
	case "login":
		err = runLogin(ctx, *dataDir, *logLevel, *idle, *relink)
	case "serve":
		err = runServe(ctx, *dataDir, *logLevel)
	case "status":
		err = runStatus(ctx, *dataDir)
	default:
		err = fmt.Errorf("unknown command %q (use login, serve or status)", cmd)
	}
	if err != nil && ctx.Err() == nil {
		fatal(err)
	}
}

func defaultDataDir() string {
	if d := os.Getenv("WHATSAPP_MCP_DATA"); d != "" {
		return d
	}
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".whatsapp-mcp")
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "error:", err)
	os.Exit(1)
}

// Only one process may hold the WhatsApp connection at a time (a second one
// would kick the first off). Others serve from the cache in read-only mode.
func tryLock(dataDir string) (*os.File, bool) {
	f, err := os.OpenFile(filepath.Join(dataDir, "connection.lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, false
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		return nil, false
	}
	return f, true
}

// takeConnection gets the lock, asking a running MCP server (e.g. inside
// Claude Desktop) to step aside if it holds it. It takes the connection back
// once the returned release func runs.
func takeConnection(ctx context.Context, dataDir string) (release func(), err error) {
	if lock, ok := tryLock(dataDir); ok {
		return func() { lock.Close() }, nil
	}
	hp := handoffPath(dataDir)
	if err := os.WriteFile(hp, []byte(fmt.Sprint(os.Getpid())), 0o600); err != nil {
		return nil, err
	}
	fmt.Println("The MCP server (Claude) is connected; asking it to step aside…")
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if lock, ok := tryLock(dataDir); ok {
			return func() { os.Remove(hp); lock.Close() }, nil
		}
		select {
		case <-ctx.Done():
			os.Remove(hp)
			return nil, ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
	os.Remove(hp)
	return nil, fmt.Errorf("another whatsapp-mcp process holds the connection and didn't step aside; quit Claude Desktop and try again")
}

func open(ctx context.Context, dataDir, logLevel string) (*WA, error) {
	ms, err := OpenMessageStore(filepath.Join(dataDir, "messages.db"))
	if err != nil {
		return nil, err
	}
	return NewWA(ctx, dataDir, ms, logLevel)
}

func runLogin(ctx context.Context, dataDir, logLevel string, idle time.Duration, relink bool) error {
	release, err := takeConnection(ctx, dataDir)
	if err != nil {
		return err
	}
	defer release()

	wa, err := open(ctx, dataDir, logLevel)
	if err != nil {
		return err
	}
	activity := make(chan struct{}, 1)
	wa.OnHistory = func(t waHistorySync.HistorySync_HistorySyncType, progress uint32, convs, saved int) {
		chats, msgs, oldest := wa.Store.Stats(context.Background())
		line := fmt.Sprintf("  history: %-18s +%-5d new   total %d messages in %d chats", t, saved, msgs, chats)
		if !oldest.IsZero() {
			line += ", oldest " + oldest.Format("2006-01-02")
		}
		if progress > 0 {
			line += fmt.Sprintf("  (%d%%)", progress)
		}
		fmt.Println(line)
		select {
		case activity <- struct{}{}:
		default:
		}
	}

	if relink && wa.Linked() {
		fmt.Println("Unlinking the current device so the phone sends full history again (cached messages are kept)…")
		if err := wa.C().Connect(); err == nil {
			waitConnected(wa, 15*time.Second)
			if err := wa.C().Logout(ctx); err != nil {
				fmt.Println("  couldn't unlink cleanly (", err, "); removing the local session instead. You may see an old 'whatsapp-mcp' entry under Linked devices on your phone — log it out there.")
				wa.C().Disconnect()
				_ = wa.C().Store.Delete(ctx)
			}
		} else {
			_ = wa.C().Store.Delete(ctx)
		}
		if err := wa.Reload(ctx); err != nil {
			return err
		}
	}

	if !wa.Linked() {
		qr, err := wa.C().GetQRChannel(ctx)
		if err != nil {
			return err
		}
		if err := wa.C().Connect(); err != nil {
			return err
		}
		fmt.Println("On your phone: WhatsApp → Settings → Linked devices → Link a device, then scan:")
		for item := range qr {
			switch item.Event {
			case "code":
				fmt.Println()
				qrterminal.GenerateHalfBlock(item.Code, qrterminal.L, os.Stdout)
				fmt.Println("(the code refreshes every ~20s if it expires)")
			case "success":
				fmt.Println("\nLinked! Your phone is now sending your message history. Keep WhatsApp open on the phone.")
			default:
				return fmt.Errorf("pairing failed: %s %v", item.Event, item.Error)
			}
		}
	} else {
		fmt.Println("Already linked; connecting to catch up on anything new… (use --relink to re-sync full history)")
		if err := wa.C().Connect(); err != nil {
			return err
		}
	}
	defer wa.C().Disconnect()

	fmt.Printf("Waiting for history. I'll stop after %s with nothing new (Ctrl+C to stop sooner; you can re-run login any time).\n", idle)
	timer := time.NewTimer(idle)
	for {
		select {
		case <-activity:
			timer.Reset(idle)
		case <-timer.C:
			chats, msgs, oldest := wa.Store.Stats(ctx)
			withRaw, total := wa.Store.BackfillStats(ctx)
			fmt.Printf("\nDone. %d messages cached across %d chats", msgs, chats)
			if !oldest.IsZero() {
				fmt.Printf(", going back to %s", oldest.Format("2006-01-02"))
			}
			fmt.Printf(".\n%d of %d have full details (attachments, replies, mentions).\n", withRaw, total)
			fmt.Println("Claude's WhatsApp server will reconnect on its own within a few seconds.")
			return nil
		case <-ctx.Done():
			return nil
		}
	}
}

func waitConnected(wa *WA, timeout time.Duration) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) && !wa.connected() {
		time.Sleep(200 * time.Millisecond)
	}
}

func runStatus(ctx context.Context, dataDir string) error {
	wa, err := open(ctx, dataDir, "ERROR")
	if err != nil {
		return err
	}
	chats, msgs, oldest := wa.Store.Stats(ctx)
	withRaw, total := wa.Store.BackfillStats(ctx)
	fmt.Printf("linked: %v\nchats: %d\nmessages: %d (%d with full details)\n", wa.Linked(), chats, msgs, withRaw)
	_ = total
	if !oldest.IsZero() {
		fmt.Printf("oldest message: %s\n", oldest.Format("2006-01-02"))
	}
	if s := wa.Store.Meta(ctx, "last_history_sync"); s != "" {
		fmt.Printf("last history sync: %s\n", s)
	}
	return nil
}

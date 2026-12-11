package gdrive

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
)

// TestLive polls one real account. It reads only: the changes feed, the watch set
// and comments. With GDRIVE_LIVE_WAIT set it keeps polling that long and logs
// each comment event it sees (add one on a watched file meanwhile).
func TestLive(t *testing.T) {
	if os.Getenv("GDRIVE_LIVE") != "1" || os.Getenv("GDRIVE_CREDENTIALS_FILE") == "" || os.Getenv("GDRIVE_LIVE_ACCOUNT") == "" {
		t.Skip("set GDRIVE_LIVE=1, GDRIVE_CREDENTIALS_FILE and GDRIVE_LIVE_ACCOUNT")
	}
	wait, _ := time.ParseDuration(os.Getenv("GDRIVE_LIVE_WAIT"))
	ctx, cancel := context.WithTimeout(context.Background(), wait+2*time.Minute)
	defer cancel()
	account := os.Getenv("GDRIVE_LIVE_ACCOUNT")
	c, err := New(ctx, Config{
		CredentialsFile: os.Getenv("GDRIVE_CREDENTIALS_FILE"),
		Accounts:        []string{account},
		StatePath:       filepath.Join(t.TempDir(), "state.json"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if st, err := c.Login(ctx); err != nil {
		t.Fatalf("login: %v %+v", err, st)
	}
	out := make(chan event.Message, 1000)
	deadline := time.Now().Add(wait)
	for i := 0; i == 0 || time.Now().Before(deadline); i++ {
		start := time.Now()
		if err := c.Tick(ctx, account, out); err != nil {
			t.Fatalf("tick %d: %v", i, err)
		}
		c.mu.Lock()
		watched := len(c.state.account(account).Files)
		c.mu.Unlock()
		t.Logf("tick %d: %d files watched, %v", i, watched, time.Since(start).Round(time.Millisecond))
	drain:
		for {
			select {
			case m := <-out:
				t.Logf("event %s kind=%s from=%q email=%q mentions=%v text=%.60q", m.ID, m.Kind, m.Sender.DisplayName, m.Sender.Email, m.Mentions, m.Text)
			default:
				break drain
			}
		}
		if wait > 0 {
			time.Sleep(DefaultPollInterval)
		}
	}
}

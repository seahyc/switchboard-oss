package daemon

import (
	"context"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
	"github.com/seahyc/switchboard-oss/internal/store"
)

// downloadingConnector reads as one account and says who fetched.
type downloadingConnector struct {
	*fakeConnector
	account string
}

func (c *downloadingConnector) AccountIDs() []string { return []string{c.account} }
func (c *downloadingConnector) DownloadMedia(context.Context, string) (io.ReadCloser, int64, error) {
	return io.NopCloser(strings.NewReader(c.account)), int64(len(c.account)), nil
}

// twoAccountConnector reads as a user and a bot with different credentials.
type twoAccountConnector struct {
	*downloadingConnector
	bot string
}

func (c *twoAccountConnector) BotAccountIDs() []string { return []string{c.bot} }
func (c *twoAccountConnector) DownloadMediaAs(_ context.Context, account, _ string) (io.ReadCloser, int64, error) {
	return io.NopCloser(strings.NewReader("as " + account)), 0, nil
}

func fetchedBy(t *testing.T, d *Daemon, eventID string) string {
	t.Helper()
	dl, ok := d.mediaDownloaderFor(context.Background(), store.MediaRow{EventID: eventID, Platform: "telegram"})
	if !ok {
		return ""
	}
	rc, _, err := dl.DownloadMedia(context.Background(), "ref")
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(rc)
	return string(b)
}

// An attachment is fetched by the instance of an account that saw its event,
// never with another account's credential.
func TestMediaFetchedAsTheAccountThatSawIt(t *testing.T) {
	d, err := New(Config{DBPath: ":memory:"})
	if err != nil {
		t.Fatal(err)
	}
	first := &downloadingConnector{&fakeConnector{name: "telegram"}, "telegram:1"}
	second := &twoAccountConnector{&downloadingConnector{&fakeConnector{name: "telegram"}, "telegram:2"}, "telegram:bot"}
	d.Register(first)
	d.RegisterAs("telegram:second", second)
	ctx := context.Background()
	ingest := func(id, account string) {
		m := event.Message{Platform: "telegram", AccountID: account, ChatID: "telegram:channel:1", ChatType: event.ChatChannel,
			TS: time.Now(), Kind: event.KindMedia, Source: event.SourceLive}
		m.SetID(id)
		if _, err := d.pipe.Ingest(ctx, m); err != nil {
			t.Fatal(err)
		}
	}
	ingest("channel:1:1", "telegram:1")
	ingest("channel:1:2", "telegram:2")
	ingest("channel:1:3", "telegram:bot")
	ingest("channel:1:4", "telegram:gone")
	for id, want := range map[string]string{
		"telegram:channel:1:1": "telegram:1",
		"telegram:channel:1:2": "as telegram:2",
		"telegram:channel:1:3": "as telegram:bot",
		"telegram:channel:1:4": "", // no instance reads as it: the platform's own downloader
	} {
		if got := fetchedBy(t, d, id); got != want {
			t.Errorf("%s fetched by %q, want %q", id, got, want)
		}
	}
	// Seen first by the second account, then by the first: its own account wins.
	ingest("channel:1:2", "telegram:1")
	if got := fetchedBy(t, d, "telegram:channel:1:2"); got != "as telegram:2" {
		t.Errorf("fetched by %q", got)
	}
}

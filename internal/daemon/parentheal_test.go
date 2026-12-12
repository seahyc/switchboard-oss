package daemon

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/event"
)

type fakeFetcher struct {
	mu    sync.Mutex
	calls [][]string
	msgs  map[string]event.Message
}

func (f *fakeFetcher) FetchMessages(_ context.Context, chatID string, ids []string) ([]event.Message, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, append([]string{chatID}, ids...))
	var out []event.Message
	for _, id := range ids {
		if m, ok := f.msgs[id]; ok {
			out = append(out, m)
		}
	}
	return out, nil
}

func (f *fakeFetcher) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

func TestParentHealerReadsMissingParentOnce(t *testing.T) {
	stored := map[string]bool{"lark:om_known": true}
	var mu sync.Mutex
	var ingested []event.Message
	ff := &fakeFetcher{msgs: map[string]event.Message{
		"lark:om_missing": {ID: "lark:om_missing", Platform: event.PlatformLark, ChatID: "lark:oc_chat", ChatType: event.ChatGroup, AccountID: "lark:ou_user", Text: "forwarded"},
	}}
	h := newParentHealer(slog.New(slog.NewTextHandler(io.Discard, nil)))
	h.delay, h.gap = 0, 0
	h.has = func(_ context.Context, id string) (bool, error) {
		mu.Lock()
		defer mu.Unlock()
		return stored[id], nil
	}
	h.fetcher = func(p string) connectors.MessageFetcher {
		if p == event.PlatformLark {
			return ff
		}
		return nil
	}
	done := make(chan struct{}, 4)
	h.ingest = func(_ context.Context, m event.Message) error {
		mu.Lock()
		ingested = append(ingested, m)
		stored[m.ID] = true
		mu.Unlock()
		done <- struct{}{}
		return nil
	}

	reply := func(id, parent string) event.Message {
		return event.Message{ID: id, Platform: event.PlatformLark, ChatID: "lark:oc_chat", ChatType: event.ChatDM,
			AccountID: "lark:ou_bot", Kind: event.KindText, Source: event.SourceLive, ReplyTo: parent}
	}
	// Ignored: a backfilled reply, a reaction, a reply whose parent is stored,
	// and a platform without healing.
	bf := reply("lark:om_a", "lark:om_missing")
	bf.Source = event.SourceBackfill
	h.OnIngest(bf)
	react := reply("lark:om_b", "lark:om_missing")
	react.Kind = event.KindReaction
	h.OnIngest(react)
	h.OnIngest(reply("lark:om_c", "lark:om_known"))
	tg := reply("telegram:1", "telegram:0")
	tg.Platform = event.PlatformTelegram
	h.OnIngest(tg)
	// Healed once, though two replies point at it.
	h.OnIngest(reply("lark:om_d", "lark:om_missing"))
	h.OnIngest(reply("lark:om_e", "lark:om_missing"))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go h.run(ctx)
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("parent not ingested")
	}
	// Let the queue drain.
	deadline := time.Now().Add(time.Second)
	for len(h.queue) > 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(50 * time.Millisecond)

	if n := ff.count(); n != 1 {
		t.Fatalf("fetched %d times, want 1", n)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(ingested) != 1 {
		t.Fatalf("ingested %d", len(ingested))
	}
	p := ingested[0]
	if p.ChatType != event.ChatDM || p.AccountID != "lark:ou_bot" || p.Source != event.SourceBackfill {
		t.Fatalf("parent not taken into the reply's chat/account: %+v", p)
	}
}

func TestParentHealerQueueNeverBlocks(t *testing.T) {
	h := newParentHealer(slog.New(slog.NewTextHandler(io.Discard, nil)))
	for i := 0; i < parentHealQueue*3; i++ {
		h.OnIngest(event.Message{Platform: event.PlatformLark, ChatID: "lark:oc_chat", Source: event.SourceLive, ReplyTo: "lark:om_p", Kind: event.KindText})
	}
	if len(h.queue) != parentHealQueue {
		t.Fatalf("queue %d", len(h.queue))
	}
}

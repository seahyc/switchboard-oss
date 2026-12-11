package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
	"github.com/seahyc/switchboard-oss/internal/store"
)

// seedMisdirectedEdit stores a made-up Telegram question, a reply to it, and an
// edit of the reply in the shape the connector emitted before it was fixed, which
// the store applies to the question.
func seedMisdirectedEdit(t *testing.T, st *store.Store) (parentID, replyID string) {
	t.Helper()
	t0 := time.Date(2026, 6, 9, 9, 0, 0, 0, time.UTC)
	msg := func(n int, text string, ts time.Time) event.Message {
		raw, _ := json.Marshal(map[string]any{"ID": n, "Message": text})
		m := event.Message{
			Platform: event.PlatformTelegram, ChatID: "telegram:user:1", ChatType: event.ChatDM,
			Sender: event.Sender{PlatformUserID: "u1", DisplayName: "Alice"}, TS: ts,
			Kind: event.KindText, Text: text, Source: event.SourceLive, Raw: raw,
		}
		m.SetID("user:1:" + strconv.Itoa(n))
		return m
	}
	parent := msg(10, "question", t0)
	reply := msg(11, "thinking", t0.Add(time.Second))
	reply.ReplyTo = parent.ID
	edit := msg(11, "answer", reply.TS)
	edit.ReplyTo = parent.ID
	edit.Kind = event.KindEdit
	editedAt := t0.Add(2 * time.Second)
	edit.EditedTS = &editedAt
	for _, m := range []event.Message{parent, reply, edit} {
		if _, err := st.Append(context.Background(), m, nil); err != nil {
			t.Fatalf("seed %s: %v", m.ID, err)
		}
	}
	return parent.ID, reply.ID
}

func TestAPIRepairTelegramEdits(t *testing.T) {
	st, err := store.Open(":memory:")
	if err != nil {
		t.Fatalf("store: %v", err)
	}
	defer st.Close()
	hub := NewHub()
	srv := httptest.NewServer(NewServer(&fakeBackend{st: st}, hub).Handler())
	defer srv.Close()
	c := &Client{base: srv.URL, http: srv.Client()}
	ctx := context.Background()
	parentID, replyID := seedMisdirectedEdit(t, st)
	events, unsubscribe := hub.Subscribe()
	defer unsubscribe()

	text := func(id string) string {
		m, ok, err := st.MessageByID(ctx, id)
		if err != nil || !ok {
			t.Fatalf("message %s: ok=%v err=%v", id, ok, err)
		}
		return m.Text
	}

	// The default is a dry run.
	rep, err := c.RepairTelegramEdits(ctx, store.EditRepairOptions{Samples: 2})
	if err != nil {
		t.Fatalf("dry run: %v", err)
	}
	if rep.Applied || rep.MisdirectedEvents != 1 || rep.Changes != 2 || len(rep.Samples) != 2 || len(rep.Chats) != 1 {
		t.Fatalf("dry run report: %+v", rep)
	}
	if text(parentID) != "answer" || text(replyID) != "thinking" {
		t.Fatal("dry run changed the archive")
	}

	rep, err = c.RepairTelegramEdits(ctx, store.EditRepairOptions{Apply: true})
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if !rep.Applied || rep.Changes != 2 {
		t.Fatalf("apply report: %+v", rep)
	}
	if text(parentID) != "question" || text(replyID) != "answer" {
		t.Fatalf("after repair: parent=%q reply=%q", text(parentID), text(replyID))
	}

	// A repair is not news: nothing reaches the push stream.
	select {
	case m := <-events:
		t.Fatalf("repair emitted an event to subscribers: %s", m.ID)
	default:
	}

	// An empty body is a dry run of everything.
	resp, err := srv.Client().Post(srv.URL+"/repair/telegram-edits", "application/json", strings.NewReader(""))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("empty body status = %d", resp.StatusCode)
	}
	if err := json.NewDecoder(resp.Body).Decode(&rep); err != nil || rep.Applied || rep.Changes != 0 {
		t.Fatalf("empty body report: %+v %v", rep, err)
	}
	bad, err := srv.Client().Post(srv.URL+"/repair/telegram-edits", "application/json", strings.NewReader("{not json"))
	if err != nil {
		t.Fatal(err)
	}
	bad.Body.Close()
	if bad.StatusCode != http.StatusBadRequest {
		t.Fatalf("bad body status = %d", bad.StatusCode)
	}
}

func TestAPIRepairTelegramText(t *testing.T) {
	st, err := store.Open(":memory:")
	if err != nil {
		t.Fatalf("store: %v", err)
	}
	defer st.Close()
	// A made-up formatted reply, archived by a connector that could not read it.
	m := event.Message{
		Platform: event.PlatformTelegram, ChatID: "telegram:user:1", ChatType: event.ChatDM,
		Sender: event.Sender{PlatformUserID: "u1", DisplayName: "Bot"},
		TS:     time.Date(2026, 6, 9, 9, 0, 0, 0, time.UTC), Kind: event.KindMedia,
		Source: event.SourceLive, Raw: json.RawMessage(`{"ID":11,"Message":"","Media":{}}`),
	}
	m.SetID("user:1:11")
	if _, err := st.Append(context.Background(), m, nil); err != nil {
		t.Fatal(err)
	}
	fetches := 0
	be := &fakeBackend{st: st, fetch: func(_ context.Context, chatID string, ids []string) ([]event.Message, error) {
		fetches++
		if chatID != m.ChatID || len(ids) != 1 || ids[0] != m.ID {
			t.Errorf("fetch %s %v", chatID, ids)
		}
		f := m
		f.Kind, f.Text = event.KindText, "- one\n- two"
		return []event.Message{f}, nil
	}}
	hub := NewHub()
	srv := httptest.NewServer(NewServer(be, hub).Handler())
	defer srv.Close()
	c := &Client{base: srv.URL, http: srv.Client()}
	ctx := context.Background()
	events, unsubscribe := hub.Subscribe()
	defer unsubscribe()

	rep, err := c.RepairTelegramText(ctx, store.TextRepairOptions{Samples: 1})
	if err != nil {
		t.Fatalf("dry run: %v", err)
	}
	if rep.Applied || rep.Unreadable != 1 || rep.Changes != 1 || len(rep.Samples) != 1 || fetches != 1 {
		t.Fatalf("dry run report: %+v (fetches %d)", rep, fetches)
	}
	if got, _, _ := st.MessageByID(ctx, m.ID); got.Kind != event.KindMedia || got.Text != "" {
		t.Fatal("dry run changed the archive")
	}
	rep, err = c.RepairTelegramText(ctx, store.TextRepairOptions{Apply: true})
	if err != nil || !rep.Applied || rep.Changes != 1 {
		t.Fatalf("apply: %+v %v", rep, err)
	}
	if got, _, _ := st.MessageByID(ctx, m.ID); got.Kind != event.KindText || got.Text != "- one\n- two" {
		t.Fatalf("after repair: %+v", got)
	}
	select {
	case e := <-events:
		t.Fatalf("repair emitted an event to subscribers: %s", e.ID)
	default:
	}
	bad, err := srv.Client().Post(srv.URL+"/repair/telegram-text", "application/json", strings.NewReader("{not json"))
	if err != nil {
		t.Fatal(err)
	}
	bad.Body.Close()
	if bad.StatusCode != http.StatusBadRequest {
		t.Fatalf("bad body status = %d", bad.StatusCode)
	}
}

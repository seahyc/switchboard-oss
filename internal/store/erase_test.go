package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
)

func TestEraseMessageBlanksEveryCopy(t *testing.T) {
	ctx := context.Background()
	s := mustOpen(t)
	t0 := time.Date(2026, 12, 21, 8, 0, 0, 0, time.UTC)
	secret := mkMsg("lark", "secret", "lark:chat", "zebrakey one", t0)
	secret.Raw = []byte(`{"content":"zebrakey one"}`)
	edited := t0.Add(time.Minute)
	edit := mkMsg("lark", "edit", "lark:chat", "zebrakey two", edited)
	edit.Kind, edit.TargetID, edit.EditedTS = event.KindEdit, secret.ID, &edited
	keep := mkMsg("lark", "keep", "lark:chat", "ordinary words", t0.Add(-time.Minute))
	for _, m := range []event.Message{keep, secret, edit} {
		if _, err := s.Append(ctx, m, nil); err != nil {
			t.Fatal(err)
		}
	}
	count := func(q string, args ...any) int {
		t.Helper()
		var n int
		if err := s.db.QueryRow(q, args...).Scan(&n); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		return n
	}
	left := func() map[string]int {
		return map[string]int{
			"messages":  count(`SELECT COUNT(*) FROM messages WHERE text LIKE '%zebrakey%' OR body LIKE '%zebrakey%' OR COALESCE(sb_unz(raw_z),'') LIKE '%zebrakey%'`),
			"events":    count(`SELECT COUNT(*) FROM event_log WHERE sb_body(body, body_z) LIKE '%zebrakey%'`),
			"revisions": count(`SELECT COUNT(*) FROM message_revisions WHERE body LIKE '%zebrakey%'`),
			"fts":       count(`SELECT COUNT(*) FROM messages_fts WHERE messages_fts MATCH 'zebrakey'`),
			"trgm":      count(`SELECT COUNT(*) FROM messages_trgm WHERE messages_trgm MATCH 'zebrakey'`),
			"chats":     count(`SELECT COUNT(*) FROM chats WHERE last_text LIKE '%zebrakey%'`),
		}
	}

	rep, err := s.EraseMessage(ctx, EraseOptions{ID: secret.ID})
	if err != nil || rep.Applied || rep.Events != 2 || rep.Revisions != 2 || rep.ChatID != "lark:chat" {
		t.Fatalf("dry run = %+v, %v", rep, err)
	}
	for where, n := range left() {
		if n == 0 {
			t.Errorf("before the erase %s holds nothing: the check proves nothing", where)
		}
	}

	if rep, err = s.EraseMessage(ctx, EraseOptions{ID: secret.ID, Apply: true}); err != nil || !rep.Applied {
		t.Fatalf("erase = %+v, %v", rep, err)
	}
	for where, n := range left() {
		if n != 0 {
			t.Errorf("%s still holds the text (%d)", where, n)
		}
	}
	if n := count(`SELECT COUNT(*) FROM messages WHERE id=? AND text=? AND sender_id!=''`, secret.ID, ErasedText); n != 1 {
		t.Error("the message row lost its place in the chat")
	}
	if n := count(`SELECT COUNT(*) FROM messages_fts WHERE messages_fts MATCH 'ordinary'`); n != 1 {
		t.Error("another message in the chat was touched")
	}

	// A backfill that reads the original again does not bring it back.
	if res, err := s.Append(ctx, secret, nil); err != nil || res.Inserted {
		t.Fatalf("re-append = %+v, %v", res, err)
	}
	for where, n := range left() {
		if n != 0 {
			t.Errorf("after a backfill %s holds the text again", where)
		}
	}
}

func TestEraseMessageUnknownID(t *testing.T) {
	s := mustOpen(t)
	if _, err := s.EraseMessage(context.Background(), EraseOptions{ID: "lark:none", Apply: true}); !errors.Is(err, ErrMessageNotFound) {
		t.Fatalf("err = %v", err)
	}
}

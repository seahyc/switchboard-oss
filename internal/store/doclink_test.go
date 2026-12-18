package store

import (
	"context"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
)

func TestDocLinkedInChat(t *testing.T) {
	s := openMediaTextStore(t)
	ctx := context.Background()
	ts := time.Date(2026, 12, 18, 4, 23, 0, 0, time.UTC)
	token := "F3qjddhbaoA0m6xmc77laMZOgwf"
	ref := "lark:docx:" + token
	m := event.Message{ID: "lark:om_doc", Platform: "lark", ChatID: "lark:oc_project", TS: ts,
		Kind: event.KindText, Text: "the drill doc: https://glints.sg.larksuite.com/docx/" + token}
	if _, err := s.Append(ctx, m, nil); err != nil {
		t.Fatal(err)
	}
	got, err := s.DocLinkedInChat(ctx, m.ChatID, ref, token)
	if err != nil || !got {
		t.Fatalf("message text: got=%v err=%v", got, err)
	}
	if got, err := s.DocLinkedInChat(ctx, "lark:oc_elsewhere", ref, token); err != nil || got {
		t.Fatalf("another chat: got=%v err=%v", got, err)
	}
	// The extractor's row counts even when the message text lost the link.
	rec := MediaText{ID: m.ID + "@link:0", Source: SourceLink, EventID: m.ID, ChatID: m.ChatID, Platform: "lark",
		Name: "Chaos Monkey Dry Run (18 Dec)", Ref: ref, MsgTS: ts, Status: TextDone, Extractor: "lark-doc", Text: "..."}
	if err := s.SaveMediaText(ctx, rec); err != nil {
		t.Fatal(err)
	}
	if got, err := s.DocLinkedInChat(ctx, m.ChatID, ref, token); err != nil || !got {
		t.Fatalf("extracted link: got=%v err=%v", got, err)
	}
	if _, err := s.DocLinkedInChat(ctx, "", ref, token); err == nil {
		t.Fatal("no chat accepted")
	}
}

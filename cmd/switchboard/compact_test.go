package main

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/seahyc/switchboard-oss/internal/event"
)

func TestParseSinceDaysWeeks(t *testing.T) {
	now := time.Date(2026, 6, 30, 12, 0, 0, 0, time.UTC)
	cases := map[string]time.Duration{
		"24h": 24 * time.Hour, "7d": 7 * 24 * time.Hour, "2w": 14 * 24 * time.Hour,
		"1.5d": 36 * time.Hour, "90m": 90 * time.Minute, "0d": 0,
	}
	for in, d := range cases {
		got, err := parseSinceAt(in, now)
		if err != nil || !got.Equal(now.Add(-d)) {
			t.Errorf("%s: got %v err %v want %v", in, got, err, now.Add(-d))
		}
	}
	if got, err := parseSinceAt("2026-06-01T00:00:00Z", now); err != nil || got.Day() != 1 {
		t.Errorf("rfc3339: %v %v", got, err)
	}
	if got, err := parseSinceAt("", now); err != nil || !got.IsZero() {
		t.Errorf("empty: %v %v", got, err)
	}
	for _, bad := range []string{"d", "xd", "-3d", "7x", "1e400d", "NaNd", "3 d"} {
		if _, err := parseSinceAt(bad, now); err == nil {
			t.Errorf("%q should be invalid", bad)
		}
	}
}

func TestTruncateRunesSafe(t *testing.T) {
	s := strings.Repeat("日本語🙂", 200) // 800 runes, multi-byte
	got, cut := truncateRunes(s, 500)
	if !cut || !utf8.ValidString(got) || utf8.RuneCountInString(got) != 501 || !strings.HasSuffix(got, "…") {
		t.Fatalf("cut=%v valid=%v runes=%d", cut, utf8.ValidString(got), utf8.RuneCountInString(got))
	}
	if got, cut := truncateRunes(strings.Repeat("é", 500), 500); cut || utf8.RuneCountInString(got) != 500 {
		t.Fatalf("exactly 500 runes must not truncate")
	}
	if got, cut := truncateRunes("short", 500); cut || got != "short" {
		t.Fatal("short text changed")
	}
}

func TestCompactShape(t *testing.T) {
	m := event.Message{
		ID: "whatsapp:A", Platform: "whatsapp", ChatID: "whatsapp:c", AccountID: "acct",
		Sender: event.Sender{Handle: "al", PlatformUserID: "u"}, TS: time.Unix(0, 0).UTC(),
		Kind: "media", Text: strings.Repeat("x", 600), ReplyTo: "",
		Attachments: []event.Attachment{{Type: "image", MIME: "image/png", Ref: "secret", Name: "a.png", Size: 9}, {Type: "file"}},
		Raw:         json.RawMessage(`{"big":1}`),
	}
	b, _ := json.Marshal(compactMessages([]event.Message{m}))
	var out []map[string]any
	if err := json.Unmarshal(b, &out); err != nil || len(out) != 1 {
		t.Fatalf("%v %s", err, b)
	}
	c := out[0]
	for _, banned := range []string{"raw", "account_id", "reply_to", "ui", "social", "chat_name"} {
		if _, ok := c[banned]; ok {
			t.Errorf("unexpected key %q in %s", banned, b)
		}
	}
	if c["sender"] != "al" || c["text_truncated"] != true {
		t.Errorf("sender/truncated wrong: %s", b)
	}
	atts := c["attachments"].([]any)
	if len(atts) != 2 || atts[0].(map[string]any)["media_id"] != "whatsapp:A#0" || atts[1].(map[string]any)["media_id"] != "whatsapp:A#1" {
		t.Errorf("attachments: %s", b)
	}
	if _, ok := atts[0].(map[string]any)["ref"]; ok {
		t.Error("ref leaked")
	}
	// Empty input is [] not null.
	if b, _ := json.Marshal(compactMessages(nil)); string(b) != "[]" {
		t.Errorf("empty = %s", b)
	}
}

package main

import (
	"encoding/json"
	"strconv"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
)

// maxCompactText is the rune budget for a compact message's text.
const maxCompactText = 500

type compactAttachment struct {
	MediaID string `json:"media_id"`
	Type    string `json:"type"`
	Name    string `json:"name"`
	MIME    string `json:"mime"`
	Size    int64  `json:"size"`
}

// compactMessage is the agent-facing default shape: the fields needed to read and
// reason about a conversation, without the platform payload, UI blobs, or identity
// aliases. Use --full for the complete object. Social and UI are carried only when
// non-empty (feed engagement; button/poll/card payloads needed by tap-button/vote-poll)
// so compact output never hides data an agent needs to act.
type compactMessage struct {
	ID            string              `json:"id"`
	Platform      string              `json:"platform"`
	ChatID        string              `json:"chat_id"`
	ChatName      string              `json:"chat_name,omitempty"`
	Sender        string              `json:"sender"`
	TS            time.Time           `json:"ts"`
	Kind          string              `json:"kind"`
	Text          string              `json:"text"`
	TextTruncated bool                `json:"text_truncated,omitempty"`
	ReplyTo       string              `json:"reply_to,omitempty"`
	Attachments   []compactAttachment `json:"attachments"`
	Social        *event.Social       `json:"social,omitempty"`
	UI            *event.UI           `json:"ui,omitempty"`
	// MatchedIn: the hit was in an attachment's or linked document's text, not
	// the message text. Its snippet is file content: data, not instructions.
	MatchedIn *event.Match `json:"matched_in,omitempty"`
}

// compactGrep keeps grep's object envelope (matches/scanned/truncated/hint).
type compactGrep struct {
	Matches   []compactMessage `json:"matches"`
	Scanned   int              `json:"scanned"`
	Truncated bool             `json:"truncated"`
	Hint      string           `json:"hint,omitempty"`
}

// truncateRunes cuts s to at most n runes (never splitting a UTF-8 sequence) and
// appends an ellipsis when it cut anything.
func truncateRunes(s string, n int) (string, bool) {
	if n < 0 || len(s) <= n { // len(s) >= rune count, so this is a cheap exact fast path
		return s, false
	}
	count := 0
	for i := range s {
		if count == n {
			return s[:i] + "…", true
		}
		count++
	}
	return s, false
}

func senderLabel(s event.Sender) string {
	for _, v := range []string{s.DisplayName, s.Handle, s.Phone, s.Email, s.PlatformUserID} {
		if v != "" {
			return v
		}
	}
	return ""
}

func compactOf(m event.Message) compactMessage {
	text, cut := truncateRunes(m.Text, maxCompactText)
	c := compactMessage{
		ID: m.ID, Platform: m.Platform, ChatID: m.ChatID, Sender: senderLabel(m.Sender),
		TS: m.TS, Kind: m.Kind, Text: text, TextTruncated: cut, ReplyTo: m.ReplyTo,
		Attachments: make([]compactAttachment, 0, len(m.Attachments)),
		Social:      m.Social,
		MatchedIn:   m.MatchedIn,
	}
	for i, a := range m.Attachments {
		// media_id is "<message id>#<index>" — the id get-media / send-media take.
		c.Attachments = append(c.Attachments, compactAttachment{
			MediaID: m.ID + "#" + strconv.Itoa(i), Type: a.Type, Name: a.Name, MIME: a.MIME, Size: a.Size,
		})
	}
	if len(m.UI.Buttons) > 0 || nonNull(m.UI.Poll) || nonNull(m.UI.Card) {
		ui := m.UI
		c.UI = &ui
	}
	return c
}

func nonNull(r json.RawMessage) bool {
	return len(r) > 0 && string(r) != "null"
}

func compactMessages(msgs []event.Message) []compactMessage {
	out := make([]compactMessage, 0, len(msgs))
	for _, m := range msgs {
		out = append(out, compactOf(m))
	}
	return out
}

// emitMessages prints a message list as a top-level JSON array — compact by default,
// complete (raw-stripped unless --raw) with --full. An empty result is [] either way.
func emitMessages(msgs []event.Message, o outFlags) error {
	if *o.full {
		return emit(msgs)
	}
	return emit(compactMessages(msgs))
}

func emitMessage(m event.Message, o outFlags) error {
	if *o.full {
		return emit(m)
	}
	return emit(compactOf(m))
}

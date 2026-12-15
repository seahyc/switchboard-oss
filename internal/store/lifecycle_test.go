package store

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
)

func TestMessageDeleteUpdatesExistingProjection(t *testing.T) {
	s := mustOpen(t)
	ctx := context.Background()
	original := mkMsg(event.PlatformTelegram, "C:1", "telegram:C", "privateword", time.Now().UTC())
	if _, err := s.Append(ctx, original, nil); err != nil {
		t.Fatal(err)
	}
	deleted := original
	deleted.Kind = event.KindDelete
	deleted.Deleted = true
	deleted.Text = ""
	deleted.Raw = nil
	deleted.TS = original.TS.Add(time.Minute)
	if res, err := s.Append(ctx, deleted, nil); err != nil || !res.Inserted {
		t.Fatalf("delete must be a distinct event: %+v %v", res, err)
	}
	msg, ok, err := s.MessageByID(ctx, original.ID)
	if err != nil || !ok || !msg.Deleted || msg.Text != "" {
		t.Fatalf("stored message: %+v %v", msg, err)
	}
	hits, err := s.Search(ctx, "privateword", "", "", time.Time{}, 10)
	if err != nil || len(hits) != 0 {
		t.Fatalf("deleted text still searchable: %v %v", hits, err)
	}
	if _, err := s.Append(ctx, original, nil); err != nil {
		t.Fatal(err)
	}
	msg, _, _ = s.MessageByID(ctx, original.ID)
	if !msg.Deleted {
		t.Fatal("backfill resurrected deleted message")
	}
}

func TestMessageEditsReplaceSearchWithoutDuplicatingMessages(t *testing.T) {
	s := mustOpen(t)
	ctx := context.Background()
	original := mkMsg(event.PlatformTelegram, "C:2", "telegram:C", "oldword", time.Now().UTC())
	if _, err := s.Append(ctx, original, nil); err != nil {
		t.Fatal(err)
	}
	changed := original
	changed.Text = "newword"
	ts := original.TS.Add(time.Minute)
	changed.EditedTS = &ts
	if res, err := s.Append(ctx, changed, nil); err != nil || !res.Inserted {
		t.Fatalf("edit: %+v %v", res, err)
	}
	msg, _, err := s.MessageByID(ctx, original.ID)
	if err != nil || msg.Text != "newword" || msg.Sender.PlatformUserID != original.Sender.PlatformUserID {
		t.Fatalf("projection: %+v %v", msg, err)
	}
	hits, err := s.Search(ctx, "oldword", "", "", time.Time{}, 10)
	if err != nil || len(hits) != 0 {
		t.Fatalf("old word: %v %v", hits, err)
	}
	if res, err := s.Append(ctx, changed, nil); err != nil || res.Inserted {
		t.Fatalf("duplicate edit: %+v %v", res, err)
	}
	msgs, err := s.Read(ctx, original.ChatID, time.Time{}, 10)
	if err != nil || len(msgs) != 1 {
		t.Fatalf("read: %v %v", msgs, err)
	}
	stale := changed
	stale.Text = "stale"
	oldts := ts.Add(-time.Second)
	stale.EditedTS = &oldts
	if _, err := s.Append(ctx, stale, nil); err != nil {
		t.Fatal(err)
	}
	msg, _, _ = s.MessageByID(ctx, original.ID)
	if msg.Text != "newword" {
		t.Fatalf("stale edit changed projection: %+v", msg)
	}
}

func revisionTexts(t *testing.T, s *Store, id string) []string {
	t.Helper()
	rows, err := s.DB().Query(`SELECT body FROM message_revisions WHERE id=? ORDER BY revision`, id)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var body string
		if err := rows.Scan(&body); err != nil {
			t.Fatal(err)
		}
		var m event.Message
		if err := json.Unmarshal([]byte(body), &m); err != nil {
			t.Fatal(err)
		}
		out = append(out, m.Text)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestLifecycleKeepsEveryAppliedRevision(t *testing.T) {
	s := mustOpen(t)
	ctx := context.Background()
	base := time.Now().UTC().Truncate(time.Second)
	original := mkMsg(event.PlatformTelegram, "REV:1", "telegram:rev", "version one", base)
	second := original
	second.Kind = event.KindEdit
	second.Text = "version two"
	secondTS := base.Add(time.Minute)
	second.EditedTS = &secondTS
	third := original
	third.Kind = event.KindEdit
	third.Text = "version three"
	thirdTS := base.Add(2 * time.Minute)
	third.EditedTS = &thirdTS
	stale := original
	stale.Kind = event.KindEdit
	stale.Text = "stale version"
	staleTS := secondTS.Add(30 * time.Second)
	stale.EditedTS = &staleTS
	for _, m := range []event.Message{original, second, third, stale} {
		if _, err := s.Append(ctx, m, nil); err != nil {
			t.Fatal(err)
		}
	}
	want := []string{"version one", "version two", "version three"}
	if got := revisionTexts(t, s, original.ID); !reflect.DeepEqual(got, want) {
		t.Fatalf("revisions = %v, want %v", got, want)
	}
	if _, err := s.Append(ctx, third, nil); err != nil {
		t.Fatal(err)
	}
	if got := revisionTexts(t, s, original.ID); !reflect.DeepEqual(got, want) {
		t.Fatalf("duplicate append changed revisions: %v", got)
	}
	current, _, err := s.MessageByID(ctx, original.ID)
	if err != nil || current.Text != "version three" {
		t.Fatalf("current text = %q, %v", current.Text, err)
	}
}

func TestDeleteBeforeBackfillDoesNotExposeText(t *testing.T) {
	s := mustOpen(t)
	ctx := context.Background()
	original := mkMsg(event.PlatformLark, "M1", "lark:C", "secretword", time.Now().UTC())
	deleted := original
	deleted.Text = ""
	deleted.Kind = event.KindDelete
	deleted.Deleted = true
	if _, err := s.Append(ctx, deleted, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Append(ctx, original, nil); err != nil {
		t.Fatal(err)
	}
	msg, _, err := s.MessageByID(ctx, original.ID)
	if err != nil || !msg.Deleted || msg.Text != "" {
		t.Fatalf("late backfill resurrected text: %+v %v", msg, err)
	}
}

// A connector whose edit update is the edited message itself (Telegram) sends the
// message again with EditedTS set and its real ReplyTo. The edit belongs to that
// message; the message it replied to must stay exactly as it was.
func TestEditOfAReplyLeavesTheParentAlone(t *testing.T) {
	s := mustOpen(t)
	ctx := context.Background()
	base := time.Now().UTC().Truncate(time.Second)
	parent := mkMsg(event.PlatformTelegram, "user:1:10", "telegram:user:1", "approval card", base)
	reply := mkMsg(event.PlatformTelegram, "user:1:11", "telegram:user:1", "ok", base.Add(time.Second))
	reply.ReplyTo = parent.ID
	edited := reply
	edited.Text = "ok go ahead"
	editedAt := base.Add(2 * time.Second)
	edited.EditedTS = &editedAt
	for _, m := range []event.Message{parent, reply, edited} {
		if _, err := s.Append(ctx, m, nil); err != nil {
			t.Fatal(err)
		}
	}
	gotParent, _, err := s.MessageByID(ctx, parent.ID)
	if err != nil {
		t.Fatal(err)
	}
	if gotParent.Text != "approval card" || gotParent.EditedTS != nil {
		t.Fatalf("parent changed by an edit of its reply: text=%q edited=%v", gotParent.Text, gotParent.EditedTS)
	}
	gotReply, _, err := s.MessageByID(ctx, reply.ID)
	if err != nil {
		t.Fatal(err)
	}
	if gotReply.Text != "ok go ahead" || gotReply.EditedTS == nil || gotReply.ReplyTo != parent.ID {
		t.Fatalf("reply after its edit: text=%q edited=%v reply_to=%q", gotReply.Text, gotReply.EditedTS, gotReply.ReplyTo)
	}
}

func TestMutationLogReplayPreservesFinalState(t *testing.T) {
	s := mustOpen(t)
	ctx := context.Background()
	original := mkMsg(event.PlatformWhatsApp, "A", "whatsapp:C", "original", time.Now().UTC())
	changed := original
	changed.ID = "whatsapp:edit-envelope"
	changed.Kind = event.KindEdit
	changed.ReplyTo = original.ID
	changed.Text = "edited"
	changed.TS = original.TS.Add(time.Minute)
	deleted := original
	deleted.ID = "whatsapp:delete-envelope"
	deleted.Kind = event.KindDelete
	deleted.ReplyTo = original.ID
	deleted.Deleted = true
	deleted.Text = ""
	deleted.TS = changed.TS.Add(time.Minute)
	for _, m := range []event.Message{original, changed, deleted} {
		if _, err := s.Append(ctx, m, nil); err != nil {
			t.Fatal(err)
		}
	}
	log, err := s.QuerySQL(ctx, "SELECT sb_body(body, body_z) FROM event_log ORDER BY seq", 10)
	if err != nil {
		t.Fatal(err)
	}
	replay := mustOpen(t)
	for _, row := range log.Rows {
		var m event.Message
		if err := json.Unmarshal([]byte(row[0].(string)), &m); err != nil {
			t.Fatal(err)
		}
		if _, err := replay.Append(ctx, m, nil); err != nil {
			t.Fatal(err)
		}
	}
	msg, ok, err := replay.MessageByID(ctx, original.ID)
	if err != nil || !ok || !msg.Deleted || msg.Text != "" {
		t.Fatalf("replay: %+v %v", msg, err)
	}
}

func TestNewMessageIndexedOnceWithoutReplaceDelete(t *testing.T) {
	s := mustOpen(t)
	ctx := context.Background()
	m := mkMsg(event.PlatformWhatsApp, "N:1", "whatsapp:N", "freshword", time.Now().UTC())
	if _, err := s.Append(ctx, m, nil); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := s.DB().QueryRowContext(ctx, `SELECT COUNT(*) FROM messages_fts WHERE id = ?`, m.ID).Scan(&n); err != nil || n != 1 {
		t.Fatalf("fts rows for new message = %d, %v; want 1", n, err)
	}
	hits, err := s.Search(ctx, "freshword", "", "", time.Time{}, 10)
	if err != nil || len(hits) != 1 {
		t.Fatalf("search hits = %v, %v; want 1", hits, err)
	}
}

func TestSearchFiltersAndOrdersViaFTSMeta(t *testing.T) {
	s := mustOpen(t)
	ctx := context.Background()
	base := time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC)
	for i, p := range []string{event.PlatformWhatsApp, event.PlatformTelegram, event.PlatformWhatsApp} {
		m := mkMsg(p, fmt.Sprintf("S:%d", i), p+":S", "standup notes", base.Add(time.Duration(i)*time.Hour))
		if _, err := s.Append(ctx, m, nil); err != nil {
			t.Fatal(err)
		}
	}
	hits, err := s.Search(ctx, "standup", event.PlatformWhatsApp, "", time.Time{}, 10)
	if err != nil || len(hits) != 2 || !hits[0].TS.After(hits[1].TS) {
		t.Fatalf("platform filter/order: %v %+v", err, hits)
	}
	hits, err = s.Search(ctx, "standup", "", "", base.Add(90*time.Minute), 10)
	if err != nil || len(hits) != 1 {
		t.Fatalf("since filter: %v %d", err, len(hits))
	}
	edited := mkMsg(event.PlatformWhatsApp, "S:0", "whatsapp:S", "retro notes", base)
	edited.Kind = event.KindEdit
	edited.TargetID = edited.ID
	edited.SetID("S:0-edit")
	edited.TS = base.Add(3 * time.Hour)
	if _, err := s.Append(ctx, edited, nil); err != nil {
		t.Fatal(err)
	}
	if hits, _ := s.Search(ctx, "standup", event.PlatformWhatsApp, "", time.Time{}, 10); len(hits) != 1 {
		t.Fatalf("edited text still matches old words: %d hits", len(hits))
	}
}

func TestRawStoredOnceAndRestorable(t *testing.T) {
	s := mustOpen(t)
	ctx := context.Background()
	m := mkMsg(event.PlatformWhatsApp, "R:1", "whatsapp:R", "hello", time.Now().UTC())
	m.Raw = json.RawMessage(`{"payload":"BULKY"}`)
	if _, err := s.Append(ctx, m, nil); err != nil {
		t.Fatal(err)
	}
	var body string
	if err := s.DB().QueryRowContext(ctx, `SELECT body FROM messages WHERE id = ?`, m.ID).Scan(&body); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(body, "BULKY") {
		t.Fatal("messages.body still stores the raw payload")
	}
	got, err := s.Read(ctx, "whatsapp:R", time.Time{}, 10)
	if err != nil || len(got) != 1 {
		t.Fatalf("read: %v %d", err, len(got))
	}
	if err := s.AttachRaw(ctx, got); err != nil || string(got[0].Raw) != `{"payload":"BULKY"}` {
		t.Fatalf("attach raw: %v %s", err, got[0].Raw)
	}
	one, _, _ := s.MessageByID(ctx, m.ID)
	if string(one.Raw) != `{"payload":"BULKY"}` {
		t.Fatalf("MessageByID raw = %s", one.Raw)
	}
	del := m
	del.SetID("R:1-del")
	del.Kind, del.TargetID, del.Deleted, del.Text = event.KindDelete, m.ID, true, ""
	del.TS = m.TS.Add(time.Minute)
	if _, err := s.Append(ctx, del, nil); err != nil {
		t.Fatal(err)
	}
	if one, _, _ := s.MessageByID(ctx, m.ID); len(one.Raw) > 0 && string(one.Raw) != "null" {
		t.Fatalf("deleted message regained raw: %s", one.Raw)
	}
}

func TestEmailStoredOnceAcrossMailboxes(t *testing.T) {
	s := mustOpen(t)
	ctx := context.Background()
	email := func(platform string) event.Message {
		m := mkMsg(platform, "abc@mail.example", platform+":me:thread1", "Quarterly numbers", time.Now().UTC())
		m.ChatType = event.ChatEmail
		return m
	}
	g := email(event.PlatformGmail)
	if r, err := s.Append(ctx, g, nil); err != nil || !r.Inserted {
		t.Fatalf("gmail append: %+v %v", r, err)
	}
	l := email(event.PlatformLarkMail)
	if r, err := s.Append(ctx, l, nil); err != nil || r.Inserted {
		t.Fatalf("lark mail copy of the same email must be skipped: %+v %v", r, err)
	}
	if r, err := s.Append(ctx, g, nil); err != nil || r.Inserted {
		t.Fatalf("re-ingesting the gmail copy is an idempotent no-op: %+v %v", r, err)
	}
	other := email(event.PlatformLarkMail)
	other.SetID("different@mail.example")
	if r, err := s.Append(ctx, other, nil); err != nil || !r.Inserted {
		t.Fatalf("a different email must be stored: %+v %v", r, err)
	}
	var n int
	s.DB().QueryRowContext(ctx, `SELECT COUNT(*) FROM messages WHERE chat_type = 'email'`).Scan(&n)
	if n != 2 {
		t.Fatalf("stored emails = %d, want 2", n)
	}
}

// A bot streams its answer by editing the message several times a second, and
// Telegram's edit time has one-second resolution. Every edit of the same second
// is a newer state than the one before it, so the last to arrive must win.
func TestSameSecondEditsLastArrivalWins(t *testing.T) {
	s := mustOpen(t)
	ctx := context.Background()
	base := time.Date(2026, 6, 9, 9, 0, 0, 0, time.UTC)
	original := mkMsg(event.PlatformTelegram, "user:1:20", "telegram:user:1", "Thinking", base)
	if _, err := s.Append(ctx, original, nil); err != nil {
		t.Fatal(err)
	}
	second := base.Add(3 * time.Second)
	chunks := []string{"The answer", "The answer is", "The answer is forty-two."}
	for _, text := range chunks {
		edit := original
		edit.Text = text
		at := second
		edit.EditedTS = &at
		res, err := s.Append(ctx, edit, nil)
		if err != nil || !res.Inserted {
			t.Fatalf("edit %q: %+v %v", text, res, err)
		}
		msg, _, err := s.MessageByID(ctx, original.ID)
		if err != nil {
			t.Fatal(err)
		}
		if msg.Text != text {
			t.Fatalf("after edit %q the row reads %q", text, msg.Text)
		}
	}
	hits, err := s.Search(ctx, "forty", "", "", time.Time{}, 10)
	if err != nil || len(hits) != 1 {
		t.Fatalf("final chunk not searchable: %v %v", hits, err)
	}

	// An edit from an earlier second is still stale, and a repeat of an earlier
	// chunk of the same second is a duplicate event, not a new state.
	stale := original
	stale.Text = "The"
	earlier := second.Add(-time.Second)
	stale.EditedTS = &earlier
	if _, err := s.Append(ctx, stale, nil); err != nil {
		t.Fatal(err)
	}
	repeat := original
	repeat.Text = chunks[0]
	at := second
	repeat.EditedTS = &at
	if res, err := s.Append(ctx, repeat, nil); err != nil || res.Inserted {
		t.Fatalf("repeated chunk: %+v %v", res, err)
	}
	msg, _, err := s.MessageByID(ctx, original.ID)
	if err != nil || msg.Text != chunks[len(chunks)-1] {
		t.Fatalf("final row: %q %v", msg.Text, err)
	}
}

func TestALateVerifiedSenderReplacesOnlyAPlaceholder(t *testing.T) {
	s := mustOpen(t)
	ctx := context.Background()
	base := time.Now().UTC().Truncate(time.Second)
	stored := mkMsg(event.PlatformGDrive, "bot@x:f:c1", "gdrive:bot@x:f", "add me pls", base)
	stored.Sender = event.Sender{PlatformUserID: "name:Ana", DisplayName: "Ana"}
	verified := stored
	at := base.Add(time.Minute)
	verified.EditedTS = &at
	verified.Sender = event.Sender{PlatformUserID: "people/111", DisplayName: "Ana"}
	for _, m := range []event.Message{stored, verified} {
		if _, err := s.Append(ctx, m, nil); err != nil {
			t.Fatal(err)
		}
	}
	got, _, err := s.MessageByID(ctx, stored.ID)
	if err != nil || got.Sender.PlatformUserID != "people/111" || got.Text != "add me pls" {
		t.Fatalf("placeholder not upgraded: %+v %v", got.Sender, err)
	}
	// A known sender is never replaced by an edit, nor a placeholder by another placeholder.
	other := verified
	later := base.Add(2 * time.Minute)
	other.EditedTS = &later
	other.Text = "edited"
	other.Sender = event.Sender{PlatformUserID: "people/999", DisplayName: "Ana"}
	if _, err := s.Append(ctx, other, nil); err != nil {
		t.Fatal(err)
	}
	got, _, _ = s.MessageByID(ctx, stored.ID)
	if got.Sender.PlatformUserID != "people/111" || got.Text != "edited" {
		t.Fatalf("a verified sender was replaced: %+v", got.Sender)
	}
	if upgradesSender(stored, event.Message{Platform: event.PlatformGDrive, Sender: event.Sender{PlatformUserID: "name:Mallory"}}) {
		t.Fatal("a placeholder replaced a placeholder")
	}
	if upgradesSender(stored, event.Message{Platform: event.PlatformTelegram, Sender: event.Sender{PlatformUserID: "people/111"}}) {
		t.Fatal("another platform's edit named the sender")
	}
}

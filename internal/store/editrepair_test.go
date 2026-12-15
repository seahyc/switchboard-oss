package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
)

// All fixtures here are made up: chat "telegram:user:1", message numbers from 10.

const repairChat = "telegram:user:1"

var repairT0 = time.Date(2026, 6, 9, 9, 0, 0, 0, time.UTC)

func repairID(n int) string { return fmt.Sprintf("%s:%d", repairChat, n) }

// tgFixture is a Telegram message as the connector maps it: its raw payload
// carries its own message number.
func tgFixture(n int, text string, ts time.Time) event.Message {
	m := mkMsg(event.PlatformTelegram, fmt.Sprintf("user:1:%d", n), repairChat, text, ts)
	m.Raw = tgRaw(n, text)
	return m
}

func tgRaw(n int, text string) json.RawMessage {
	b, _ := json.Marshal(map[string]any{"ID": n, "Message": text})
	return b
}

func tgReply(n, parent int, text string, ts time.Time) event.Message {
	m := tgFixture(n, text, ts)
	m.ReplyTo = repairID(parent)
	return m
}

// oldEdit is the event the connector emitted for an edit before it was fixed: the
// edited message marked as an edit, with reply_to still naming its reply parent.
// Appending it reproduces the damage, because the store reads reply_to as the
// target of such an event.
func oldEdit(msg event.Message, text string, at time.Time) event.Message {
	e := msg
	e.Kind = event.KindEdit
	e.Text = text
	e.EditedTS = &at
	n, _ := telegramMsgNumber(msg.ID)
	e.Raw = tgRaw(int(n), text)
	return e
}

// fixedEdit is the event the connector emits for an edit now: the message again,
// with edited_ts set.
func fixedEdit(msg event.Message, text string, at time.Time) event.Message {
	e := oldEdit(msg, text, at)
	e.Kind = msg.Kind
	return e
}

func appendAll(t *testing.T, s *Store, msgs ...event.Message) {
	t.Helper()
	for _, m := range msgs {
		if _, err := s.Append(context.Background(), m, nil); err != nil {
			t.Fatalf("append %s: %v", m.ID, err)
		}
	}
}

func repairRun(t *testing.T, s *Store, opts EditRepairOptions) EditRepairReport {
	t.Helper()
	rep, err := s.RepairTelegramEdits(context.Background(), opts)
	if err != nil {
		t.Fatalf("repair: %v", err)
	}
	return rep
}

func mustMessage(t *testing.T, s *Store, id string) event.Message {
	t.Helper()
	m, ok, err := s.MessageByID(context.Background(), id)
	if err != nil || !ok {
		t.Fatalf("message %s: ok=%v err=%v", id, ok, err)
	}
	return m
}

func rowExists(t *testing.T, s *Store, id string) bool {
	t.Helper()
	var n int
	if err := s.DB().QueryRow(`SELECT COUNT(*) FROM messages WHERE id=?`, id).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n > 0
}

// versionOf returns the message_versions entry for id ("" when there is none).
func versionOf(t *testing.T, s *Store, id string) string {
	t.Helper()
	var v string
	err := s.DB().QueryRow(`SELECT version_ts FROM message_versions WHERE id=?`, id).Scan(&v)
	if err != nil {
		return ""
	}
	return v
}

func rawNumber(t *testing.T, m event.Message) int {
	t.Helper()
	var raw struct{ ID int }
	if err := json.Unmarshal(m.Raw, &raw); err != nil {
		t.Fatalf("raw of %s: %v (%s)", m.ID, err, m.Raw)
	}
	return raw.ID
}

func searchIDs(t *testing.T, s *Store, word string) []string {
	t.Helper()
	hits, err := s.Search(context.Background(), word, "", "", time.Time{}, 50)
	if err != nil {
		t.Fatal(err)
	}
	ids := make([]string, 0, len(hits))
	for _, h := range hits {
		ids = append(ids, h.ID)
	}
	return ids
}

// dump renders tables as text so a test can assert that nothing changed.
func dump(t *testing.T, s *Store, queries ...string) string {
	t.Helper()
	var b strings.Builder
	for _, q := range queries {
		rows, err := s.DB().Query(q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		cols, _ := rows.Columns()
		for rows.Next() {
			vals := make([]any, len(cols))
			ptrs := make([]any, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			for _, v := range vals {
				if raw, ok := v.([]byte); ok {
					v = string(raw)
				}
				fmt.Fprintf(&b, "%v|", v)
			}
			b.WriteByte('\n')
		}
		rows.Close()
	}
	return b.String()
}

const (
	dumpMessages = `SELECT id, sender_id, sender_name, ts, kind, text, reply_to, mentions_self, deleted, edited_ts, body FROM messages ORDER BY id`
	dumpVersions = `SELECT id, version_ts, deleted FROM message_versions ORDER BY id`
	dumpLog      = `SELECT seq, id, chat_id, ts, source, body FROM event_log ORDER BY seq`
	dumpChats    = `SELECT chat_id, last_ts, last_text, msg_count FROM chats ORDER BY chat_id`
)

// assertSearchInStep checks that full-text search holds exactly the text of
// every message that has text.
func assertSearchInStep(t *testing.T, s *Store) {
	t.Helper()
	var withText, indexed, matching int
	db := s.DB()
	if err := db.QueryRow(`SELECT COUNT(*) FROM messages WHERE text != ''`).Scan(&withText); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM messages_fts`).Scan(&indexed); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM messages m JOIN fts_meta f ON f.id = m.id
		JOIN messages_fts x ON x.rowid = f.fts_rowid WHERE x.text = m.text AND x.id = m.id`).Scan(&matching); err != nil {
		t.Fatal(err)
	}
	if withText != indexed || withText != matching {
		t.Fatalf("search out of step: %d messages with text, %d full-text rows, %d matching", withText, indexed, matching)
	}
}

func TestRepairTelegramEdits_RestoresParentAndUpdatesReply(t *testing.T) {
	s := mustOpen(t)
	ctx := context.Background()
	parent := tgFixture(10, "question", repairT0)
	reply := tgReply(11, 10, "thinking", repairT0.Add(time.Second))
	editedAt := repairT0.Add(3 * time.Second)
	appendAll(t, s, parent, reply, oldEdit(reply, "answer", editedAt))

	// The damage, as found in an archive: the parent holds the reply's edit.
	if got := mustMessage(t, s, parent.ID); got.Text != "answer" || got.EditedTS == nil || rawNumber(t, got) != 11 {
		t.Fatalf("fixture did not reproduce the bug: parent text=%q edited=%v raw=%s", got.Text, got.EditedTS, got.Raw)
	}
	if got := mustMessage(t, s, reply.ID); got.Text != "thinking" || got.EditedTS != nil {
		t.Fatalf("fixture did not reproduce the bug: reply text=%q edited=%v", got.Text, got.EditedTS)
	}
	// A sender name filled in after ingest and a self mention are not in the row
	// body; the repair must keep them.
	if _, err := s.DB().Exec(`UPDATE messages SET sender_name='Filled Later', mentions_self=1 WHERE id=?`, parent.ID); err != nil {
		t.Fatal(err)
	}
	before := dump(t, s, dumpMessages, dumpVersions, dumpChats)
	logBefore := dump(t, s, dumpLog)

	// A dry run reports and writes nothing.
	dry := repairRun(t, s, EditRepairOptions{Samples: 4})
	if dry.Applied || dry.MisdirectedEvents != 1 || dry.Messages != 2 || dry.Changes != 2 {
		t.Fatalf("dry run report: %+v", dry)
	}
	if dry.Outcomes[EditRepairRestored] != 1 || dry.Outcomes[EditRepairEditApplied] != 1 {
		t.Fatalf("dry run outcomes: %v", dry.Outcomes)
	}
	if len(dry.Chats) != 1 || dry.Chats[0].ChatID != repairChat || dry.Chats[0].Parents != 1 || dry.Chats[0].Replies != 1 {
		t.Fatalf("dry run chats: %+v", dry.Chats)
	}
	if len(dry.Samples) != 2 {
		t.Fatalf("dry run samples: %+v", dry.Samples)
	}
	for _, sm := range dry.Samples {
		switch sm.ID {
		case parent.ID:
			if sm.Role != "parent" || sm.Before.Text != "answer" || sm.After.Text != "question" || sm.After.EditedTS != "" {
				t.Fatalf("parent sample: %+v", sm)
			}
		case reply.ID:
			if sm.Role != "reply" || sm.Before.Text != "thinking" || sm.After.Text != "answer" || sm.After.EditedTS == "" {
				t.Fatalf("reply sample: %+v", sm)
			}
		default:
			t.Fatalf("unexpected sample %+v", sm)
		}
	}
	if after := dump(t, s, dumpMessages, dumpVersions, dumpChats); after != before {
		t.Fatal("dry run changed the archive")
	}

	rep := repairRun(t, s, EditRepairOptions{Apply: true})
	if !rep.Applied || rep.Changes != 2 {
		t.Fatalf("apply report: %+v", rep)
	}
	gotParent := mustMessage(t, s, parent.ID)
	if gotParent.Text != "question" || gotParent.EditedTS != nil || gotParent.Kind != event.KindText {
		t.Fatalf("parent after repair: text=%q edited=%v kind=%q", gotParent.Text, gotParent.EditedTS, gotParent.Kind)
	}
	if rawNumber(t, gotParent) != 10 {
		t.Fatalf("parent raw after repair: %s", gotParent.Raw)
	}
	gotReply := mustMessage(t, s, reply.ID)
	if gotReply.Text != "answer" || gotReply.EditedTS == nil || !gotReply.EditedTS.Equal(editedAt) || gotReply.ReplyTo != parent.ID {
		t.Fatalf("reply after repair: text=%q edited=%v reply_to=%q", gotReply.Text, gotReply.EditedTS, gotReply.ReplyTo)
	}
	if rawNumber(t, gotReply) != 11 {
		t.Fatalf("reply raw after repair: %s", gotReply.Raw)
	}

	// Columns and derived tables.
	var senderName, editedCol string
	var mentionsSelf int
	var parentEdited any
	if err := s.DB().QueryRow(`SELECT sender_name, mentions_self, edited_ts FROM messages WHERE id=?`, parent.ID).
		Scan(&senderName, &mentionsSelf, &parentEdited); err != nil {
		t.Fatal(err)
	}
	if senderName != "Filled Later" || mentionsSelf != 1 || parentEdited != nil {
		t.Fatalf("parent columns after repair: name=%q mentions_self=%d edited=%v", senderName, mentionsSelf, parentEdited)
	}
	if err := s.DB().QueryRow(`SELECT edited_ts FROM messages WHERE id=?`, reply.ID).Scan(&editedCol); err != nil || editedCol != editedAt.Format(time.RFC3339Nano) {
		t.Fatalf("reply edited_ts column: %q %v", editedCol, err)
	}
	if v := versionOf(t, s, parent.ID); v != "" {
		t.Fatalf("parent still has a version entry %q", v)
	}
	if v := versionOf(t, s, reply.ID); v != editedAt.Format(time.RFC3339Nano) {
		t.Fatalf("reply version entry = %q", v)
	}
	if ids := searchIDs(t, s, "question"); len(ids) != 1 || ids[0] != parent.ID {
		t.Fatalf("search question: %v", ids)
	}
	if ids := searchIDs(t, s, "answer"); len(ids) != 1 || ids[0] != reply.ID {
		t.Fatalf("search answer: %v", ids)
	}
	if ids := searchIDs(t, s, "thinking"); len(ids) != 0 {
		t.Fatalf("the reply's old text is still searchable: %v", ids)
	}
	assertSearchInStep(t, s)
	chats, err := s.ListChats(ctx, event.PlatformTelegram, time.Time{}, 10)
	if err != nil || len(chats) != 1 || chats[0].MsgCount != 2 || chats[0].LastText != "answer" {
		t.Fatalf("chat summary after repair: %+v %v", chats, err)
	}
	// The log is the record of what arrived and is left as it was.
	if after := dump(t, s, dumpLog); after != logBefore {
		t.Fatal("repair changed the event log")
	}

	// Running again changes nothing.
	fixed := dump(t, s, dumpMessages, dumpVersions, dumpChats)
	again := repairRun(t, s, EditRepairOptions{Apply: true})
	if again.Changes != 0 || again.Outcomes[EditRepairUnchanged] != 2 {
		t.Fatalf("second run: %+v", again)
	}
	if after := dump(t, s, dumpMessages, dumpVersions, dumpChats); after != fixed {
		t.Fatal("second run changed the archive")
	}

	if got := revisionTexts(t, s, parent.ID); !reflect.DeepEqual(got, []string{"question", "answer", "question"}) {
		t.Fatalf("parent revisions = %v", got)
	}
	if got := revisionTexts(t, s, reply.ID); !reflect.DeepEqual(got, []string{"thinking", "answer"}) {
		t.Fatalf("reply revisions = %v", got)
	}

	// The parent can be edited for real afterwards, even with an edit time
	// before the reply's: nothing of the misdirected edit is left to block it.
	realEdit := repairT0.Add(2 * time.Second)
	appendAll(t, s, fixedEdit(parent, "question, reworded", realEdit))
	if got := mustMessage(t, s, parent.ID); got.Text != "question, reworded" || got.EditedTS == nil || !got.EditedTS.Equal(realEdit) {
		t.Fatalf("parent after a real edit: text=%q edited=%v", got.Text, got.EditedTS)
	}
}

// A bot streams its answer by editing its reply many times, several times a
// second. The reply must end with the last edit, and the parent with its own text.
func TestRepairTelegramEdits_SeveralEditsOfOneReply(t *testing.T) {
	s := mustOpen(t)
	parent := tgFixture(10, "question", repairT0)
	reply := tgReply(11, 10, "", repairT0.Add(time.Second))
	sameSecond := repairT0.Add(2 * time.Second)
	last := repairT0.Add(3 * time.Second)
	appendAll(t, s, parent, reply,
		oldEdit(reply, "one", sameSecond),
		oldEdit(reply, "one two", sameSecond),
		oldEdit(reply, "one two three", last),
		// Telegram's edit time has one-second resolution: this is a later edit.
		oldEdit(reply, "one two three four", last),
	)
	rep := repairRun(t, s, EditRepairOptions{Apply: true})
	if rep.MisdirectedEvents != 4 || rep.Changes != 2 {
		t.Fatalf("report: %+v", rep)
	}
	if got := mustMessage(t, s, parent.ID); got.Text != "question" || got.EditedTS != nil {
		t.Fatalf("parent: text=%q edited=%v", got.Text, got.EditedTS)
	}
	got := mustMessage(t, s, reply.ID)
	if got.Text != "one two three four" || got.EditedTS == nil || !got.EditedTS.Equal(last) {
		t.Fatalf("reply: text=%q edited=%v", got.Text, got.EditedTS)
	}
	if ids := searchIDs(t, s, "four"); len(ids) != 1 || ids[0] != reply.ID {
		t.Fatalf("search: %v", ids)
	}
	assertSearchInStep(t, s)
}

// Several replies to one message each overwrote it in turn.
func TestRepairTelegramEdits_SeveralRepliesToOneParent(t *testing.T) {
	s := mustOpen(t)
	parent := tgFixture(10, "topic", repairT0)
	a := tgReply(11, 10, "a", repairT0.Add(time.Second))
	b := tgReply(12, 10, "b", repairT0.Add(2*time.Second))
	appendAll(t, s, parent, a, b,
		oldEdit(a, "a edited", repairT0.Add(3*time.Second)),
		oldEdit(b, "b edited", repairT0.Add(4*time.Second)),
	)
	rep := repairRun(t, s, EditRepairOptions{Apply: true})
	if rep.Messages != 3 || rep.Changes != 3 || rep.Chats[0].Parents != 1 || rep.Chats[0].Replies != 2 {
		t.Fatalf("report: %+v", rep)
	}
	for id, want := range map[string]string{parent.ID: "topic", a.ID: "a edited", b.ID: "b edited"} {
		if got := mustMessage(t, s, id); got.Text != want {
			t.Errorf("%s text = %q, want %q", id, got.Text, want)
		}
	}
	assertSearchInStep(t, s)
}

// A reply to a reply: each edit went one step up the chain.
func TestRepairTelegramEdits_ChainOfReplies(t *testing.T) {
	s := mustOpen(t)
	root := tgFixture(10, "root", repairT0)
	mid := tgReply(11, 10, "mid", repairT0.Add(time.Second))
	leaf := tgReply(12, 11, "leaf", repairT0.Add(2*time.Second))
	midEdit := repairT0.Add(3 * time.Second)
	appendAll(t, s, root, mid, leaf,
		oldEdit(mid, "mid edited", midEdit),
		oldEdit(leaf, "leaf edited", repairT0.Add(4*time.Second)),
	)
	// mid now holds the leaf's edit and root holds mid's.
	if got := mustMessage(t, s, mid.ID); got.Text != "leaf edited" {
		t.Fatalf("fixture: mid text=%q", got.Text)
	}
	rep := repairRun(t, s, EditRepairOptions{Apply: true})
	if rep.Messages != 3 || rep.Changes != 3 {
		t.Fatalf("report: %+v", rep)
	}
	if got := mustMessage(t, s, root.ID); got.Text != "root" || got.EditedTS != nil {
		t.Fatalf("root: %q %v", got.Text, got.EditedTS)
	}
	gotMid := mustMessage(t, s, mid.ID)
	if gotMid.Text != "mid edited" || gotMid.EditedTS == nil || !gotMid.EditedTS.Equal(midEdit) || rawNumber(t, gotMid) != 11 {
		t.Fatalf("mid: %q %v %s", gotMid.Text, gotMid.EditedTS, gotMid.Raw)
	}
	if got := mustMessage(t, s, leaf.ID); got.Text != "leaf edited" || got.ReplyTo != mid.ID {
		t.Fatalf("leaf: %q reply_to=%q", got.Text, got.ReplyTo)
	}
	assertSearchInStep(t, s)
}

// The parent had been edited for real before a reply's edit overwrote it. It
// must come back as its own edit, not as its first text.
func TestRepairTelegramEdits_ParentEditedBefore(t *testing.T) {
	s := mustOpen(t)
	parent := tgFixture(10, "draft", repairT0)
	parentEdit := repairT0.Add(2 * time.Second)
	reply := tgReply(11, 10, "ok", repairT0.Add(3*time.Second))
	appendAll(t, s, parent, fixedEdit(parent, "final wording", parentEdit), reply,
		oldEdit(reply, "ok, done", repairT0.Add(5*time.Second)))
	if got := mustMessage(t, s, parent.ID); got.Text != "ok, done" {
		t.Fatalf("fixture: parent text=%q", got.Text)
	}
	repairRun(t, s, EditRepairOptions{Apply: true})
	got := mustMessage(t, s, parent.ID)
	if got.Text != "final wording" || got.EditedTS == nil || !got.EditedTS.Equal(parentEdit) || rawNumber(t, got) != 10 {
		t.Fatalf("parent: text=%q edited=%v raw=%s", got.Text, got.EditedTS, got.Raw)
	}
	if v := versionOf(t, s, parent.ID); v != parentEdit.Format(time.RFC3339Nano) {
		t.Fatalf("parent version entry = %q", v)
	}
	if got := mustMessage(t, s, reply.ID); got.Text != "ok, done" {
		t.Fatalf("reply: %q", got.Text)
	}
	assertSearchInStep(t, s)
}

// The parent was edited for real after a reply's edit overwrote it. Two cases:
// the parent's edit was applied over the damage, so the parent is already right
// and only the reply needs its edit; or the parent's edit carried an older edit
// time than the reply's and was dropped as stale, so the parent still holds the
// reply's text.
func TestRepairTelegramEdits_ParentEditedAfter(t *testing.T) {
	t.Run("applied over the damage", func(t *testing.T) {
		s := mustOpen(t)
		parent := tgFixture(10, "draft", repairT0)
		reply := tgReply(11, 10, "ok", repairT0.Add(time.Second))
		parentEdit := repairT0.Add(9 * time.Second)
		appendAll(t, s, parent, reply,
			oldEdit(reply, "ok, done", repairT0.Add(5*time.Second)),
			fixedEdit(parent, "final wording", parentEdit))
		parentBefore := dump(t, s, `SELECT id, text, edited_ts, body FROM messages WHERE id='`+parent.ID+`'`)
		rep := repairRun(t, s, EditRepairOptions{Apply: true})
		if rep.Changes != 1 || rep.Outcomes[EditRepairUnchanged] != 1 || rep.Outcomes[EditRepairEditApplied] != 1 {
			t.Fatalf("report: %+v", rep)
		}
		if after := dump(t, s, `SELECT id, text, edited_ts, body FROM messages WHERE id='`+parent.ID+`'`); after != parentBefore {
			t.Fatal("a parent that was already right was rewritten")
		}
		if got := mustMessage(t, s, reply.ID); got.Text != "ok, done" {
			t.Fatalf("reply: %q", got.Text)
		}
	})
	t.Run("dropped as stale", func(t *testing.T) {
		s := mustOpen(t)
		parent := tgFixture(10, "draft", repairT0)
		reply := tgReply(11, 10, "ok", repairT0.Add(time.Second))
		parentEdit := repairT0.Add(3 * time.Second)
		appendAll(t, s, parent, reply,
			oldEdit(reply, "ok, done", repairT0.Add(5*time.Second)),
			// Logged later, but with an earlier edit time than the reply's.
			fixedEdit(parent, "final wording", parentEdit))
		if got := mustMessage(t, s, parent.ID); got.Text != "ok, done" {
			t.Fatalf("fixture: parent text=%q", got.Text)
		}
		repairRun(t, s, EditRepairOptions{Apply: true})
		got := mustMessage(t, s, parent.ID)
		if got.Text != "final wording" || got.EditedTS == nil || !got.EditedTS.Equal(parentEdit) {
			t.Fatalf("parent: text=%q edited=%v", got.Text, got.EditedTS)
		}
		if got := mustMessage(t, s, reply.ID); got.Text != "ok, done" {
			t.Fatalf("reply: %q", got.Text)
		}
		assertSearchInStep(t, s)
	})
}

// A deleted message stays deleted and blank, on either side.
func TestRepairTelegramEdits_DeletedMessagesStayDeleted(t *testing.T) {
	s := mustOpen(t)
	parent := tgFixture(10, "secretparent", repairT0)
	reply := tgReply(11, 10, "ok", repairT0.Add(time.Second))
	gone := tgReply(12, 10, "secretreply", repairT0.Add(2*time.Second))
	del := func(m event.Message, at time.Time) event.Message {
		d := event.Message{ID: m.ID, Platform: m.Platform, AccountID: m.AccountID, ChatID: m.ChatID,
			Kind: event.KindDelete, Deleted: true, TS: at, Source: event.SourceLive, IngestedAt: at}
		return d
	}
	appendAll(t, s, parent, reply, gone,
		oldEdit(reply, "ok, done", repairT0.Add(3*time.Second)),
		oldEdit(gone, "secretreply edited", repairT0.Add(4*time.Second)),
		del(parent, repairT0.Add(5*time.Second)),
		del(gone, repairT0.Add(6*time.Second)),
	)
	rep := repairRun(t, s, EditRepairOptions{Apply: true})
	if rep.Outcomes[EditRepairDeleted] != 2 || rep.Outcomes[EditRepairEditApplied] != 1 || rep.Changes != 1 {
		t.Fatalf("report: %+v", rep)
	}
	for _, id := range []string{parent.ID, gone.ID} {
		got := mustMessage(t, s, id)
		if !got.Deleted || got.Text != "" || (len(got.Raw) > 0 && string(got.Raw) != "null") {
			t.Fatalf("%s after repair: deleted=%v text=%q raw=%s", id, got.Deleted, got.Text, got.Raw)
		}
	}
	if got := mustMessage(t, s, reply.ID); got.Text != "ok, done" {
		t.Fatalf("reply: %q", got.Text)
	}
	for _, word := range []string{"secretparent", "secretreply"} {
		if ids := searchIDs(t, s, word); len(ids) != 0 {
			t.Fatalf("deleted text %q is searchable: %v", word, ids)
		}
	}
	assertSearchInStep(t, s)
}

// A chat with only correct history is reported as clean and left untouched,
// including edits of replies made by the fixed connector and edits on other
// platforms, where reply_to really is the target of an edit event.
func TestRepairTelegramEdits_NothingToRepair(t *testing.T) {
	s := mustOpen(t)
	parent := tgFixture(10, "question", repairT0)
	reply := tgReply(11, 10, "answer", repairT0.Add(time.Second))
	appendAll(t, s, parent, reply,
		fixedEdit(reply, "answer, improved", repairT0.Add(2*time.Second)),
		fixedEdit(parent, "question, improved", repairT0.Add(3*time.Second)))

	wa := mkMsg(event.PlatformWhatsApp, "W1", "whatsapp:c1", "hello", repairT0)
	waEdit := mkMsg(event.PlatformWhatsApp, "W2", "whatsapp:c1", "hello there", repairT0.Add(time.Minute))
	waEdit.Kind = event.KindEdit
	waEdit.ReplyTo = wa.ID
	appendAll(t, s, wa, waEdit)
	if got := mustMessage(t, s, wa.ID); got.Text != "hello there" {
		t.Fatalf("fixture: whatsapp edit not applied: %q", got.Text)
	}

	before := dump(t, s, dumpMessages, dumpVersions, dumpChats, dumpLog)
	for _, apply := range []bool{false, true} {
		rep := repairRun(t, s, EditRepairOptions{Apply: apply, Samples: 5})
		if rep.MisdirectedEvents != 0 || rep.Messages != 0 || rep.Changes != 0 || len(rep.Chats) != 0 || len(rep.Samples) != 0 {
			t.Fatalf("apply=%v report: %+v", apply, rep)
		}
	}
	if after := dump(t, s, dumpMessages, dumpVersions, dumpChats, dumpLog); after != before {
		t.Fatal("a clean archive was changed")
	}
}

// A run that fails part way leaves whole batches done and the failed batch
// untouched; running again finishes the job.
func TestRepairTelegramEdits_RerunAfterPartialRun(t *testing.T) {
	s := mustOpen(t)
	oldBatch := editRepairBatch
	editRepairBatch = 2
	t.Cleanup(func() { editRepairBatch = oldBatch })

	// Three parent/reply pairs: ids 10/11, 20/21, 30/31 make three batches of two.
	var want = map[string]string{}
	for i, n := range []int{10, 20, 30} {
		at := repairT0.Add(time.Duration(i) * time.Minute)
		parent := tgFixture(n, fmt.Sprintf("question%d", n), at)
		reply := tgReply(n+1, n, "wait", at.Add(time.Second))
		appendAll(t, s, parent, reply, oldEdit(reply, fmt.Sprintf("answer%d", n), at.Add(2*time.Second)))
		want[parent.ID] = fmt.Sprintf("question%d", n)
		want[reply.ID] = fmt.Sprintf("answer%d", n)
	}
	// Make the second batch fail on its second message, after its first was written.
	if _, err := s.DB().Exec(`CREATE TRIGGER repair_test_stop BEFORE UPDATE ON messages
		WHEN new.id = '` + repairID(21) + `' BEGIN SELECT RAISE(ABORT, 'stopped by test'); END`); err != nil {
		t.Fatal(err)
	}
	if _, err := s.RepairTelegramEdits(context.Background(), EditRepairOptions{Apply: true}); err == nil || !strings.Contains(err.Error(), "stopped by test") {
		t.Fatalf("expected the run to stop, got %v", err)
	}
	// First batch committed; second rolled back as a whole; third never ran.
	state := map[string]string{
		repairID(10): "question10", repairID(11): "answer10",
		repairID(20): "answer20", repairID(21): "wait",
		repairID(30): "answer30", repairID(31): "wait",
	}
	for id, text := range state {
		if got := mustMessage(t, s, id); got.Text != text {
			t.Errorf("after the stopped run %s text = %q, want %q", id, got.Text, text)
		}
	}
	assertSearchInStep(t, s)

	if _, err := s.DB().Exec(`DROP TRIGGER repair_test_stop`); err != nil {
		t.Fatal(err)
	}
	rep := repairRun(t, s, EditRepairOptions{Apply: true})
	if rep.Changes != 4 || rep.Outcomes[EditRepairUnchanged] != 2 {
		t.Fatalf("second run: %+v", rep)
	}
	for id, text := range want {
		if got := mustMessage(t, s, id); got.Text != text {
			t.Errorf("after the second run %s text = %q, want %q", id, got.Text, text)
		}
	}
	assertSearchInStep(t, s)
	if rep := repairRun(t, s, EditRepairOptions{Apply: true}); rep.Changes != 0 {
		t.Fatalf("third run still changes rows: %+v", rep)
	}
}

// The parent was not in the archive when the reply's edit came, so the bug made
// a row under the parent's id out of the reply's edit.
func TestRepairTelegramEdits_ParentNotArchived(t *testing.T) {
	t.Run("never archived: the made-up row is removed", func(t *testing.T) {
		s := mustOpen(t)
		reply := tgReply(11, 10, "wait", repairT0.Add(time.Second))
		appendAll(t, s, reply, oldEdit(reply, "answer", repairT0.Add(2*time.Second)))
		if got := mustMessage(t, s, repairID(10)); got.Text != "answer" || got.ReplyTo != repairID(10) {
			t.Fatalf("fixture: made-up parent row: %+v", got)
		}
		rep := repairRun(t, s, EditRepairOptions{Apply: true})
		if rep.Outcomes[EditRepairRemoved] != 1 || rep.Outcomes[EditRepairEditApplied] != 1 {
			t.Fatalf("report: %+v", rep)
		}
		if rowExists(t, s, repairID(10)) {
			t.Fatal("made-up parent row is still there")
		}
		if got := mustMessage(t, s, reply.ID); got.Text != "answer" || got.ReplyTo != repairID(10) {
			t.Fatalf("reply: %q reply_to=%q", got.Text, got.ReplyTo)
		}
		if ids := searchIDs(t, s, "answer"); len(ids) != 1 || ids[0] != reply.ID {
			t.Fatalf("search: %v", ids)
		}
		assertSearchInStep(t, s)
		chats, err := s.ListChats(context.Background(), event.PlatformTelegram, time.Time{}, 10)
		if err != nil || len(chats) != 1 || chats[0].MsgCount != 1 {
			t.Fatalf("chat summary: %+v %v", chats, err)
		}
		// With the made-up row gone, a backfill can now store the real parent.
		appendAll(t, s, tgFixture(10, "question", repairT0))
		if got := mustMessage(t, s, repairID(10)); got.Text != "question" || got.ReplyTo != "" {
			t.Fatalf("parent after backfill: %+v", got)
		}
	})
	t.Run("archived later: the made-up row becomes the real parent", func(t *testing.T) {
		s := mustOpen(t)
		reply := tgReply(11, 10, "wait", repairT0.Add(time.Second))
		parent := tgFixture(10, "question", repairT0)
		parent.Sender = event.Sender{PlatformUserID: "u2", DisplayName: "Bob"}
		// The parent arrives after the damage and is logged, but the row made by
		// the bug blocks it from being stored.
		appendAll(t, s, reply, oldEdit(reply, "answer", repairT0.Add(2*time.Second)), parent)
		if got := mustMessage(t, s, parent.ID); got.Text != "answer" {
			t.Fatalf("fixture: parent text=%q", got.Text)
		}
		rep := repairRun(t, s, EditRepairOptions{Apply: true})
		if rep.Outcomes[EditRepairReplaced] != 1 || rep.Outcomes[EditRepairEditApplied] != 1 {
			t.Fatalf("report: %+v", rep)
		}
		got := mustMessage(t, s, parent.ID)
		if got.Text != "question" || got.Kind != event.KindText || got.ReplyTo != "" || got.EditedTS != nil ||
			got.Sender.PlatformUserID != "u2" || !got.TS.Equal(repairT0) {
			t.Fatalf("parent: %+v", got)
		}
		var senderID string
		if err := s.DB().QueryRow(`SELECT sender_id FROM messages WHERE id=?`, parent.ID).Scan(&senderID); err != nil || senderID != "u2" {
			t.Fatalf("parent sender column: %q %v", senderID, err)
		}
		if got := mustMessage(t, s, reply.ID); got.Text != "answer" {
			t.Fatalf("reply: %q", got.Text)
		}
		assertSearchInStep(t, s)
	})
}

// The reply itself was never stored: its first sighting was the edit. It gets a
// row made from the edit, as an edit that arrives before its original does.
func TestRepairTelegramEdits_ReplyNotArchived(t *testing.T) {
	s := mustOpen(t)
	parent := tgFixture(10, "question", repairT0)
	reply := tgReply(11, 10, "", repairT0.Add(time.Second))
	editedAt := repairT0.Add(2 * time.Second)
	appendAll(t, s, parent, oldEdit(reply, "answer", editedAt))
	if rowExists(t, s, reply.ID) {
		t.Fatal("fixture: the reply should have no row")
	}
	rep := repairRun(t, s, EditRepairOptions{Apply: true})
	if rep.Outcomes[EditRepairInserted] != 1 || rep.Outcomes[EditRepairRestored] != 1 {
		t.Fatalf("report: %+v", rep)
	}
	got := mustMessage(t, s, reply.ID)
	if got.Text != "answer" || got.ReplyTo != parent.ID || got.TargetID != "" || got.EditedTS == nil ||
		!got.EditedTS.Equal(editedAt) || !got.TS.Equal(reply.TS) || got.ChatID != repairChat {
		t.Fatalf("reply: %+v", got)
	}
	if got := mustMessage(t, s, parent.ID); got.Text != "question" {
		t.Fatalf("parent: %q", got.Text)
	}
	assertSearchInStep(t, s)
	chats, err := s.ListChats(context.Background(), event.PlatformTelegram, time.Time{}, 10)
	if err != nil || len(chats) != 1 || chats[0].MsgCount != 2 || chats[0].LastText != "answer" {
		t.Fatalf("chat summary: %+v %v", chats, err)
	}
	if rep := repairRun(t, s, EditRepairOptions{Apply: true}); rep.Changes != 0 {
		t.Fatalf("second run still changes rows: %+v", rep)
	}
}

// What the log cannot give back is reported, not guessed.
func TestRepairTelegramEdits_ReportsWhatItCannotRepair(t *testing.T) {
	t.Run("edit whose payload does not name its message", func(t *testing.T) {
		s := mustOpen(t)
		parent := tgFixture(10, "question", repairT0)
		reply := tgReply(11, 10, "wait", repairT0.Add(time.Second))
		edit := oldEdit(reply, "answer", repairT0.Add(2*time.Second))
		edit.Raw = json.RawMessage(`{}`)
		appendAll(t, s, parent, reply, edit)
		rep := repairRun(t, s, EditRepairOptions{Apply: true})
		if rep.MisdirectedEvents != 1 || rep.OwnerUnknown != 1 || rep.Outcomes[EditRepairRestored] != 1 || rep.Changes != 1 {
			t.Fatalf("report: %+v", rep)
		}
		if got := mustMessage(t, s, parent.ID); got.Text != "question" {
			t.Fatalf("parent: %q", got.Text)
		}
		if got := mustMessage(t, s, reply.ID); got.Text != "wait" {
			t.Fatalf("reply changed without knowing the edit was its own: %q", got.Text)
		}
	})
	t.Run("parent whose own payload is not in the log", func(t *testing.T) {
		s := mustOpen(t)
		parent := tgFixture(10, "question", repairT0)
		reply := tgReply(11, 10, "wait", repairT0.Add(time.Second))
		appendAll(t, s, parent, reply, oldEdit(reply, "answer", repairT0.Add(2*time.Second)))
		if _, err := s.DB().Exec(`DELETE FROM event_log WHERE id=?`, parent.ID); err != nil {
			t.Fatal(err)
		}
		parentBefore := dump(t, s, `SELECT id, text, edited_ts, body FROM messages WHERE id='`+parent.ID+`'`)
		rep := repairRun(t, s, EditRepairOptions{Apply: true})
		if rep.Outcomes[EditRepairUnrecoverable] != 1 || rep.Outcomes[EditRepairEditApplied] != 1 || rep.Changes != 1 {
			t.Fatalf("report: %+v", rep)
		}
		if after := dump(t, s, `SELECT id, text, edited_ts, body FROM messages WHERE id='`+parent.ID+`'`); after != parentBefore {
			t.Fatal("a parent that cannot be restored was changed")
		}
		if got := mustMessage(t, s, reply.ID); got.Text != "answer" {
			t.Fatalf("reply: %q", got.Text)
		}
	})
}

func TestRepairTelegramEdits_OneChat(t *testing.T) {
	s := mustOpen(t)
	parent := tgFixture(10, "question", repairT0)
	reply := tgReply(11, 10, "wait", repairT0.Add(time.Second))
	appendAll(t, s, parent, reply, oldEdit(reply, "answer", repairT0.Add(2*time.Second)))

	const otherChat = "telegram:channel:2"
	otherParent := mkMsg(event.PlatformTelegram, "channel:2:10", otherChat, "post", repairT0)
	otherParent.Raw = tgRaw(10, "post")
	otherReply := mkMsg(event.PlatformTelegram, "channel:2:11", otherChat, "comment", repairT0.Add(time.Second))
	otherReply.ReplyTo = otherParent.ID
	otherReply.Raw = tgRaw(11, "comment")
	appendAll(t, s, otherParent, otherReply, oldEdit(otherReply, "comment edited", repairT0.Add(2*time.Second)))

	rep := repairRun(t, s, EditRepairOptions{Apply: true, ChatID: otherChat})
	if rep.MisdirectedEvents != 1 || rep.Changes != 2 || len(rep.Chats) != 1 || rep.Chats[0].ChatID != otherChat {
		t.Fatalf("one-chat report: %+v", rep)
	}
	if got := mustMessage(t, s, otherParent.ID); got.Text != "post" {
		t.Fatalf("chosen chat parent: %q", got.Text)
	}
	if got := mustMessage(t, s, otherReply.ID); got.Text != "comment edited" {
		t.Fatalf("chosen chat reply: %q", got.Text)
	}
	if got := mustMessage(t, s, parent.ID); got.Text != "answer" {
		t.Fatalf("the other chat was repaired too: %q", got.Text)
	}
	rep = repairRun(t, s, EditRepairOptions{Apply: true})
	if rep.Changes != 2 || len(rep.Chats) != 2 {
		t.Fatalf("full report: %+v", rep)
	}
	if got := mustMessage(t, s, parent.ID); got.Text != "question" {
		t.Fatalf("parent: %q", got.Text)
	}
	assertSearchInStep(t, s)
}

func TestRepairTelegramEdits_SamplesCanLeaveOutText(t *testing.T) {
	s := mustOpen(t)
	long := strings.Repeat("long text ", 30)
	parent := tgFixture(10, long, repairT0)
	reply := tgReply(11, 10, "wait", repairT0.Add(time.Second))
	appendAll(t, s, parent, reply, oldEdit(reply, "answer", repairT0.Add(2*time.Second)))

	rep := repairRun(t, s, EditRepairOptions{Samples: 2})
	if len(rep.Samples) != 2 {
		t.Fatalf("samples: %+v", rep.Samples)
	}
	for _, sm := range rep.Samples {
		if sm.ID != parent.ID {
			continue
		}
		if sm.After.TextLen != len(long) || len([]rune(sm.After.Text)) != editRepairSampleText+1 || !strings.HasSuffix(sm.After.Text, "…") {
			t.Fatalf("long text not truncated: len=%d text=%q", sm.After.TextLen, sm.After.Text)
		}
	}
	rep = repairRun(t, s, EditRepairOptions{Samples: 2, Redact: true})
	for _, sm := range rep.Samples {
		if sm.Before.Text != "" || sm.After.Text != "" || sm.Before.TextLen == 0 || sm.After.TextLen == 0 {
			t.Fatalf("redacted sample carries text or no length: %+v", sm)
		}
	}
	if rep = repairRun(t, s, EditRepairOptions{}); len(rep.Samples) != 0 {
		t.Fatalf("samples returned without being asked for: %+v", rep.Samples)
	}
}

// A dry run works on a database opened read-only, next to a daemon that holds
// the writer lease, and such a store refuses to apply.
func TestRepairTelegramEdits_ReadOnlyStore(t *testing.T) {
	path := filepath.Join(t.TempDir(), "switchboard.db")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	parent := tgFixture(10, "question", repairT0)
	reply := tgReply(11, 10, "wait", repairT0.Add(time.Second))
	appendAll(t, s, parent, reply, oldEdit(reply, "answer", repairT0.Add(2*time.Second)))

	// The writer is still open and holds the lease.
	ro, err := OpenReadOnly(path)
	if err != nil {
		t.Fatalf("open read-only next to the writer: %v", err)
	}
	defer ro.Close()
	rep, err := ro.RepairTelegramEdits(context.Background(), EditRepairOptions{Samples: 1})
	if err != nil || rep.Changes != 2 || rep.Applied {
		t.Fatalf("read-only dry run: %+v %v", rep, err)
	}
	if _, err := ro.RepairTelegramEdits(context.Background(), EditRepairOptions{Apply: true}); !errors.Is(err, ErrReadOnlyStore) {
		t.Fatalf("apply on a read-only store: %v", err)
	}
	if got := mustMessage(t, s, parent.ID); got.Text != "answer" {
		t.Fatalf("read-only store changed the archive: %q", got.Text)
	}
	if _, err := OpenReadOnly(filepath.Join(t.TempDir(), "missing.db")); err == nil {
		t.Fatal("opening a missing database read-only should fail")
	}
}

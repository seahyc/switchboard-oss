package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
)

// All fixtures here are made up: chats "telegram:user:1" and "telegram:user:2".

const otherChat = "telegram:user:2"

// unreadable is a formatted message as a connector without rich-message support
// archived it: kind media, no text, no attachment, an empty Media in its raw.
func unreadable(chat string, n int, ts time.Time) event.Message {
	m := mkMsg(event.PlatformTelegram, fmt.Sprintf("%s:%d", strings.TrimPrefix(chat, "telegram:"), n), chat, "", ts)
	m.Kind = event.KindMedia
	m.Raw = json.RawMessage(fmt.Sprintf(`{"ID":%d,"Message":"","Media":{}}`, n))
	return m
}

func withMedia(m event.Message, media string) event.Message {
	n, _ := telegramMsgNumber(m.ID)
	m.Kind = event.KindMedia
	m.Raw = json.RawMessage(fmt.Sprintf(`{"ID":%d,"Message":%q,"Media":%s}`, n, m.Text, media))
	return m
}

// fetched is what the fixed connector maps the message to when read again.
func fetched(m event.Message, text string) event.Message {
	f := m
	f.Kind = event.KindText
	f.Text = text
	f.Source = event.SourceBackfill
	f.Mentions = []string{"self-1"}
	n, _ := telegramMsgNumber(m.ID)
	f.Raw = json.RawMessage(fmt.Sprintf(`{"ID":%d,"Message":"","RichMessage":{"Blocks":[]}}`, n))
	return f
}

// fakeTelegram serves fetches from a fixed set of messages and records calls.
type fakeTelegram struct {
	msgs  map[string]event.Message
	fail  map[string]error
	calls []string
}

func (f *fakeTelegram) fetch(_ context.Context, chatID string, ids []string) ([]event.Message, error) {
	f.calls = append(f.calls, chatID+":"+strings.Join(ids, ","))
	if err := f.fail[chatID]; err != nil {
		return nil, err
	}
	var out []event.Message
	for _, id := range ids {
		if m, ok := f.msgs[id]; ok {
			out = append(out, m)
		}
	}
	return out, nil
}

func textRepairRun(t *testing.T, s *Store, opts TextRepairOptions, fetch TelegramFetcher) TextRepairReport {
	t.Helper()
	rep, err := s.RepairTelegramText(context.Background(), opts, fetch)
	if err != nil {
		t.Fatalf("text repair: %v", err)
	}
	return rep
}

func TestRepairTelegramText(t *testing.T) {
	defer func(p time.Duration) { textRepairFetchPause = p }(textRepairFetchPause)
	textRepairFetchPause = 0
	s := mustOpen(t)

	question := tgFixture(10, "what is the plan", repairT0)
	answer := unreadable(repairChat, 11, repairT0.Add(time.Second))
	answer.ReplyTo = question.ID
	// A streamed answer: the edits were unreadable too, so they all logged the
	// same empty content.
	streamed := unreadable(repairChat, 12, repairT0.Add(2*time.Second))
	streamedAt := repairT0.Add(4 * time.Second)
	streamedEdit := streamed
	streamedEdit.EditedTS = &streamedAt
	streamedEdit.Raw = json.RawMessage(`{"ID":12,"Message":"","Media":{},"EditDate":1}`)
	preview := tgFixture(13, "see https://example.com/page", repairT0.Add(3*time.Second))
	preview = withMedia(preview, `{"Flags":0,"ForceLargeMedia":false,"Webpage":{"ID":1}}`)
	gone := unreadable(repairChat, 14, repairT0.Add(4*time.Second))
	stillEmpty := unreadable(repairChat, 15, repairT0.Add(5*time.Second))
	photo := tgFixture(16, "", repairT0.Add(6*time.Second))
	photo = withMedia(photo, `{"Flags":1,"Photo":{"ID":7}}`)
	photo.Attachments = []event.Attachment{{Type: "image", Ref: "ref"}}
	location := tgFixture(17, "", repairT0.Add(7*time.Second))
	location = withMedia(location, `{"Geo":{"Lat":1,"Long":2}}`)
	elsewhere := unreadable(otherChat, 20, repairT0.Add(8*time.Second))
	appendAll(t, s, question, answer, streamed, streamedEdit, preview, gone, stillEmpty, photo, location, elsewhere)

	// A sender name filled in after ingest is not in the row body; keep it.
	if _, err := s.DB().Exec(`UPDATE messages SET sender_name='Filled Later' WHERE id=?`, answer.ID); err != nil {
		t.Fatal(err)
	}

	answerText := "Plan for today\n\n- Review the draft\n- Book the room\n\nfunc main() {}"
	streamedText := "The answer is forty-two."
	empty := fetched(stillEmpty, "")
	empty.Kind = event.KindMedia
	tel := &fakeTelegram{
		msgs: map[string]event.Message{
			answer.ID:     fetched(answer, answerText),
			streamed.ID:   fetched(streamed, streamedText),
			stillEmpty.ID: empty,
		},
		fail: map[string]error{otherChat: errors.New("peer not known")},
	}
	before := dump(t, s, dumpMessages, dumpVersions, dumpChats)
	logBefore := dump(t, s, dumpLog)

	// A dry run reads Telegram, reports and writes nothing.
	dry := textRepairRun(t, s, TextRepairOptions{Samples: 10}, tel.fetch)
	if dry.Applied || dry.Unreadable != 5 || dry.LinkPreviews != 1 || dry.Changes != 3 {
		t.Fatalf("dry run report: %+v", dry)
	}
	wantOutcomes := map[string]int{
		TextRepairRestored: 2, TextRepairReclassified: 1, TextRepairGone: 1,
		TextRepairStillEmpty: 1, TextRepairFetchFailed: 1,
	}
	if fmt.Sprint(dry.Outcomes) != fmt.Sprint(wantOutcomes) {
		t.Fatalf("dry run outcomes: %v, want %v", dry.Outcomes, wantOutcomes)
	}
	if len(dry.Chats) != 2 || dry.Chats[1].ChatID != otherChat || dry.Chats[1].Error == "" {
		t.Fatalf("dry run chats: %+v", dry.Chats)
	}
	if len(dry.Samples) != 3 {
		t.Fatalf("dry run samples: %+v", dry.Samples)
	}
	for _, sm := range dry.Samples {
		if sm.ID == answer.ID && (sm.Before.Kind != "media" || sm.Before.TextLen != 0 || sm.After.Kind != "text" || sm.After.TextLen == 0) {
			t.Fatalf("answer sample: %+v", sm)
		}
	}
	if after := dump(t, s, dumpMessages, dumpVersions, dumpChats); after != before {
		t.Fatal("dry run changed the archive")
	}
	if redacted := textRepairRun(t, s, TextRepairOptions{Samples: 10, Redact: true}, tel.fetch); redacted.Samples[0].After.Text != "" || redacted.Samples[0].After.TextLen == 0 {
		t.Fatalf("redacted sample: %+v", redacted.Samples[0])
	}

	// A self id the archive knows, so the restored mention is a self mention.
	self := tgFixture(30, "hi", repairT0.Add(-time.Hour))
	self.Sender = event.Sender{PlatformUserID: "self-1", IsSelf: true}
	appendAll(t, s, self)

	rep := textRepairRun(t, s, TextRepairOptions{Apply: true}, tel.fetch)
	if !rep.Applied || rep.Changes != 3 {
		t.Fatalf("apply report: %+v", rep)
	}

	got := mustMessage(t, s, answer.ID)
	if got.Kind != event.KindText || got.Text != answerText || got.ReplyTo != question.ID || got.Source != event.SourceLive || !got.TS.Equal(answer.TS) {
		t.Fatalf("answer after repair: %+v", got)
	}
	if !strings.Contains(string(got.Raw), "RichMessage") {
		t.Fatalf("answer keeps the fetched raw inline: %s", got.Raw)
	}
	var name string
	var mentionsSelf int
	if err := s.DB().QueryRow(`SELECT sender_name, mentions_self FROM messages WHERE id=?`, answer.ID).Scan(&name, &mentionsSelf); err != nil {
		t.Fatal(err)
	}
	if name != "Filled Later" || mentionsSelf != 1 {
		t.Fatalf("answer columns: name=%q mentions_self=%d", name, mentionsSelf)
	}
	if got := mustMessage(t, s, streamed.ID); got.Kind != event.KindText || got.Text != streamedText || got.EditedTS == nil {
		t.Fatalf("streamed answer after repair: %+v", got)
	}
	if got := mustMessage(t, s, preview.ID); got.Kind != event.KindText || got.Text != preview.Text {
		t.Fatalf("preview after repair: kind=%q text=%q", got.Kind, got.Text)
	}
	for _, id := range []string{gone.ID, stillEmpty.ID, elsewhere.ID, location.ID} {
		if got := mustMessage(t, s, id); got.Kind != event.KindMedia || got.Text != "" {
			t.Fatalf("%s should be left alone: %+v", id, got)
		}
	}
	if got := mustMessage(t, s, photo.ID); got.Kind != event.KindMedia || len(got.Attachments) != 1 {
		t.Fatalf("photo should be left alone: %+v", got)
	}
	if ids := searchIDs(t, s, "forty"); len(ids) != 1 || ids[0] != streamed.ID {
		t.Fatalf("search forty: %v", ids)
	}
	if ids := searchIDs(t, s, "draft"); len(ids) != 1 || ids[0] != answer.ID {
		t.Fatalf("search draft: %v", ids)
	}
	assertSearchInStep(t, s)
	// The log is the record of what arrived and is left as it was (the self
	// message appended above is the only addition).
	if after := dump(t, s, dumpLog); !strings.HasPrefix(after, logBefore) || strings.Count(after, "\n") != strings.Count(logBefore, "\n")+1 {
		t.Fatal("repair changed the event log")
	}

	// Running again only retries what is still missing, and writes nothing.
	fixed := dump(t, s, dumpMessages, dumpVersions, dumpChats)
	tel.calls = nil
	again := textRepairRun(t, s, TextRepairOptions{Apply: true}, tel.fetch)
	if again.Changes != 0 || again.Unreadable != 3 || again.LinkPreviews != 0 {
		t.Fatalf("second run: %+v", again)
	}
	if after := dump(t, s, dumpMessages, dumpVersions, dumpChats); after != fixed {
		t.Fatal("second run changed the archive")
	}

	// Without a Telegram connection nothing is fetched or changed.
	none := textRepairRun(t, s, TextRepairOptions{ChatID: repairChat}, nil)
	if none.Changes != 0 || none.Outcomes[TextRepairFetchFailed] != 2 || len(none.Chats) != 1 || none.Chats[0].Error == "" {
		t.Fatalf("run without a fetcher: %+v", none)
	}
}

// The newest row wins over the scan: a live edit or delete between the scan
// and the write leaves the row to that event.
func TestRepairTelegramText_RowChangedMeanwhile(t *testing.T) {
	defer func(p time.Duration) { textRepairFetchPause = p }(textRepairFetchPause)
	textRepairFetchPause = 0
	s := mustOpen(t)
	m := unreadable(repairChat, 11, repairT0)
	appendAll(t, s, m)
	fetch := func(ctx context.Context, chatID string, ids []string) ([]event.Message, error) {
		// A delete arrives while Telegram is being read.
		del := m
		del.Kind = event.KindDelete
		del.Deleted = true
		appendAll(t, s, del)
		return []event.Message{fetched(m, "late text")}, nil
	}
	rep := textRepairRun(t, s, TextRepairOptions{Apply: true}, fetch)
	if rep.Changes != 0 || rep.Outcomes[TextRepairChanged] != 1 {
		t.Fatalf("report: %+v", rep)
	}
	if got := mustMessage(t, s, m.ID); !got.Deleted || got.Text != "" {
		t.Fatalf("deleted row was rewritten: %+v", got)
	}
}

// A read-only store refuses to apply.
func TestRepairTelegramText_ReadOnlyRefusesApply(t *testing.T) {
	s := mustOpen(t)
	s.readOnly = true
	if _, err := s.RepairTelegramText(context.Background(), TextRepairOptions{Apply: true}, nil); !errors.Is(err, ErrReadOnlyStore) {
		t.Fatalf("err = %v", err)
	}
}

// An edited link-preview message keeps its edited raw payload when it becomes
// kind text: the row's raw_z is carried over, not dropped for the logged original.
func TestRepairTelegramText_EditedPreviewKeepsItsPayload(t *testing.T) {
	defer func(p time.Duration) { textRepairFetchPause = p }(textRepairFetchPause)
	textRepairFetchPause = 0
	s := mustOpen(t)
	preview := tgFixture(30, "see https://example.com/a", repairT0)
	preview = withMedia(preview, `{"Webpage":{"ID":1}}`)
	edited := preview
	editedAt := repairT0.Add(time.Minute)
	edited.EditedTS = &editedAt
	edited.Text = "see https://example.com/b"
	edited.Raw = json.RawMessage(`{"ID":30,"Message":"see https://example.com/b","Media":{"Webpage":{"ID":2}},"EditDate":1}`)
	appendAll(t, s, preview, edited)
	rawOf := func() string {
		var raw sql.NullString
		if err := s.DB().QueryRow(`SELECT CAST(sb_unz(raw_z) AS TEXT) FROM messages WHERE id=?`, preview.ID).Scan(&raw); err != nil {
			t.Fatal(err)
		}
		return raw.String
	}
	before := rawOf()
	if !strings.Contains(before, "example.com/b") {
		t.Fatalf("edited row's raw_z = %q, want the edit's payload", before)
	}
	rep := textRepairRun(t, s, TextRepairOptions{Apply: true}, (&fakeTelegram{}).fetch)
	if rep.Outcomes[TextRepairReclassified] != 1 {
		t.Fatalf("outcomes: %v", rep.Outcomes)
	}
	if got := mustMessage(t, s, preview.ID); got.Kind != event.KindText || got.Text != edited.Text {
		t.Fatalf("after repair: kind=%q text=%q", got.Kind, got.Text)
	}
	if after := rawOf(); after != before {
		t.Fatalf("raw payload after repair = %q, want %q", after, before)
	}
}

func TestRepairTelegramText_PreservesRevisionsAndAdvancesWatermark(t *testing.T) {
	defer func(p time.Duration) { textRepairFetchPause = p }(textRepairFetchPause)
	textRepairFetchPause = 0
	s := mustOpen(t)
	m := unreadable(repairChat, 50, repairT0)
	appendAll(t, s, m)
	restoredAt := repairT0.Add(5 * time.Minute)
	restored := fetched(m, "restored formatted text")
	restored.EditedTS = &restoredAt
	tel := &fakeTelegram{msgs: map[string]event.Message{m.ID: restored}}
	rep := textRepairRun(t, s, TextRepairOptions{Apply: true}, tel.fetch)
	if rep.Changes != 1 {
		t.Fatalf("apply report: %+v", rep)
	}
	want := []string{"", "restored formatted text"}
	if got := revisionTexts(t, s, m.ID); !reflect.DeepEqual(got, want) {
		t.Fatalf("revisions = %v, want %v", got, want)
	}
	var watermark string
	if err := s.DB().QueryRow(`SELECT version_ts FROM message_versions WHERE id=?`, m.ID).Scan(&watermark); err != nil {
		t.Fatal(err)
	}
	if watermark != restoredAt.Format(time.RFC3339Nano) {
		t.Fatalf("watermark = %q, want %q", watermark, restoredAt.Format(time.RFC3339Nano))
	}
	stale := m
	stale.Kind = event.KindEdit
	stale.Text = "stale overwrite"
	staleAt := restoredAt.Add(-time.Second)
	stale.EditedTS = &staleAt
	if _, err := s.Append(context.Background(), stale, nil); err != nil {
		t.Fatal(err)
	}
	if got := mustMessage(t, s, m.ID); got.Text != "restored formatted text" {
		t.Fatalf("stale edit replaced restored text: %+v", got)
	}
	if got := revisionTexts(t, s, m.ID); !reflect.DeepEqual(got, want) {
		t.Fatalf("stale edit changed revisions: %v", got)
	}
	if again := textRepairRun(t, s, TextRepairOptions{Apply: true}, tel.fetch); again.Changes != 0 {
		t.Fatalf("second repair changed rows: %+v", again)
	}
	if got := revisionTexts(t, s, m.ID); !reflect.DeepEqual(got, want) {
		t.Fatalf("second repair changed revisions: %v", got)
	}
}

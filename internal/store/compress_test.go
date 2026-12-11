package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"

	"github.com/seahyc/switchboard-oss/internal/event"
)

// sampleMsg is a message with a raw payload shaped like a platform's.
func sampleMsg(i int, base time.Time) event.Message {
	m := mkMsg(event.PlatformTelegram, fmt.Sprintf("c%d:%d", i%7, i), fmt.Sprintf("telegram:c%d", i%7), fmt.Sprintf("message number %d about lunch", i), base.Add(time.Duration(i)*time.Minute))
	m.Raw = json.RawMessage(fmt.Sprintf(`{"ID":%d,"Out":false,"Message":"message number %d about lunch","PeerID":{"ChannelID":%d},"FromID":{"UserID":%d},"Date":%d,"Entities":[],"Media":null}`,
		i, i, i%7, 1000+i%13, base.Unix()+int64(i*60)))
	return m
}

func dumpReads(t *testing.T, s *Store, ids []string) string {
	t.Helper()
	ctx := context.Background()
	var b strings.Builder
	for _, id := range ids {
		m, ok, err := s.MessageByID(ctx, id)
		if err != nil || !ok {
			t.Fatalf("MessageByID %s: %v %v", id, ok, err)
		}
		raw, err := s.RawByEventID(ctx, id)
		if errors.Is(err, sql.ErrNoRows) {
			raw = []byte("-") // logged only as an edit of the message
		} else if err != nil {
			t.Fatalf("RawByEventID %s: %v", id, err)
		}
		fmt.Fprintf(&b, "%s|%s|%s|%s\n", m.ID, m.Text, m.Raw, raw)
	}
	return b.String()
}

func TestNewRowsAreStoredCompressed(t *testing.T) {
	s := mustOpen(t)
	ctx := context.Background()
	m := sampleMsg(1, time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC))
	if _, err := s.Append(ctx, m, nil); err != nil {
		t.Fatal(err)
	}
	var body string
	var bodyZ []byte
	if err := s.db.QueryRow(`SELECT body, body_z FROM event_log WHERE id=?`, m.ID).Scan(&body, &bodyZ); err != nil {
		t.Fatal(err)
	}
	if body != "" || len(bodyZ) == 0 {
		t.Fatalf("event_log row not compressed: body=%q z=%d bytes", body, len(bodyZ))
	}
	var plain string
	if err := s.db.QueryRow(`SELECT json_extract(sb_body(body, body_z), '$.raw.Message') FROM event_log WHERE id=?`, m.ID).Scan(&plain); err != nil || plain != m.Text {
		t.Fatalf("sb_body: %q %v", plain, err)
	}
	got, ok, err := s.MessageByID(ctx, m.ID)
	if err != nil || !ok || string(got.Raw) != string(m.Raw) {
		t.Fatalf("MessageByID raw = %s (%v)", got.Raw, err)
	}
	// query_sql can read the log the same way.
	res, err := s.QuerySQL(ctx, `SELECT json_extract(sb_body(body, body_z), '$.text') FROM event_log`, 10)
	if err != nil || len(res.Rows) != 1 || res.Rows[0][0] != m.Text {
		t.Fatalf("query_sql: %+v %v", res, err)
	}
	var mb string
	var rawZ []byte
	if err := s.db.QueryRow(`SELECT body, raw_z FROM messages WHERE id=?`, m.ID).Scan(&mb, &rawZ); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(mb, "about lunch\",\"PeerID") || rawZ != nil {
		t.Fatalf("message row keeps the raw payload: raw_z=%d body=%s", len(rawZ), mb)
	}
}

func TestEditedMessageKeepsItsOwnRawCompressed(t *testing.T) {
	s := mustOpen(t)
	ctx := context.Background()
	base := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	m := sampleMsg(1, base)
	if _, err := s.Append(ctx, m, nil); err != nil {
		t.Fatal(err)
	}
	edit := m
	edit.Kind = event.KindEdit
	edit.TargetID = m.ID
	edit.SetID("c1:1:edit:1")
	edit.Text = "message number 1 about dinner"
	edited := base.Add(time.Hour)
	edit.EditedTS = &edited
	edit.Raw = json.RawMessage(`{"ID":1,"Message":"message number 1 about dinner","EditDate":1}`)
	if _, err := s.Append(ctx, edit, nil); err != nil {
		t.Fatal(err)
	}
	var mb string
	var rawZ []byte
	if err := s.db.QueryRow(`SELECT body, raw_z FROM messages WHERE id=?`, m.ID).Scan(&mb, &rawZ); err != nil {
		t.Fatal(err)
	}
	if len(rawZ) == 0 || strings.Contains(mb, "EditDate") {
		t.Fatalf("edited row: raw_z=%d body=%s", len(rawZ), mb)
	}
	got, _, err := s.MessageByID(ctx, m.ID)
	if err != nil || string(got.Raw) != string(edit.Raw) || got.Text != edit.Text {
		t.Fatalf("edited raw = %s text=%q (%v)", got.Raw, got.Text, err)
	}
	// A deletion drops the kept payload.
	del := m
	del.Kind, del.TargetID, del.Deleted, del.Text = event.KindDelete, m.ID, true, ""
	del.SetID("c1:1:delete")
	del.TS = base.Add(2 * time.Hour)
	if _, err := s.Append(ctx, del, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.db.QueryRow(`SELECT raw_z FROM messages WHERE id=?`, m.ID).Scan(&rawZ); err != nil || rawZ != nil {
		t.Fatalf("deleted row keeps raw_z: %d %v", len(rawZ), err)
	}
}

// makeLegacy rewrites every row into the form older versions wrote: plain event
// bodies, and edited messages carrying their raw payload inline.
func makeLegacy(t *testing.T, s *Store) {
	t.Helper()
	if _, err := s.db.Exec(`UPDATE event_log SET body = sb_body(body, body_z), body_z = NULL`); err != nil {
		t.Fatal(err)
	}
	rows, err := s.db.Query(`SELECT id, body, raw_z FROM messages`)
	if err != nil {
		t.Fatal(err)
	}
	type row struct {
		id, body string
		rawZ     []byte
	}
	var all []row
	for rows.Next() {
		var r row
		if err := rows.Scan(&r.id, &r.body, &r.rawZ); err != nil {
			t.Fatal(err)
		}
		all = append(all, r)
	}
	rows.Close()
	for _, r := range all {
		var m event.Message
		if err := json.Unmarshal([]byte(r.body), &m); err != nil {
			t.Fatal(err)
		}
		// Edited rows kept their payload inline; so did every row once.
		if m.EditedTS == nil && m.ID != "telegram:c0:0" {
			continue
		}
		one := []event.Message{m}
		if err := s.AttachRaw(context.Background(), one); err != nil {
			t.Fatal(err)
		}
		b, _ := json.Marshal(one[0])
		if _, err := s.db.Exec(`UPDATE messages SET body = ?, raw_z = NULL WHERE id = ?`, string(b), r.id); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.db.Exec(`DELETE FROM log_dicts`); err != nil {
		t.Fatal(err)
	}
	s.dict = 0
}

func TestCompressLogMigratesLegacyRowsResumably(t *testing.T) {
	s := mustOpen(t)
	ctx := context.Background()
	base := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	var ids []string
	for i := 0; i < 600; i++ {
		m := sampleMsg(i, base)
		if _, err := s.Append(ctx, m, nil); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, m.ID)
	}
	// Edits: one of a stored message, and a message that first arrives already
	// edited (logged only as an edit). Both keep their payload in the row.
	edit := sampleMsg(3, base)
	edit.Kind, edit.TargetID = event.KindEdit, edit.ID
	edit.SetID("c3:3:edit:1")
	edit.Text = "rewritten"
	when := base.Add(48 * time.Hour)
	edit.EditedTS = &when
	edit.Raw = json.RawMessage(`{"ID":3,"Message":"rewritten"}`)
	if _, err := s.Append(ctx, edit, nil); err != nil {
		t.Fatal(err)
	}
	pre := sampleMsg(9000, base)
	pre.EditedTS = &when
	if _, err := s.Append(ctx, pre, nil); err != nil {
		t.Fatal(err)
	}
	ids = append(ids, pre.ID)

	makeLegacy(t, s)
	before := dumpReads(t, s, ids)
	var inline int
	s.db.QueryRow(`SELECT COUNT(*) FROM messages WHERE instr(body, '"raw":null') = 0`).Scan(&inline)
	if inline != 3 {
		t.Fatalf("legacy setup: %d rows with inline raw, want 3", inline)
	}

	// Ingestion during the migration is written compressed and is unaffected.
	live := sampleMsg(5000, base)
	if _, err := s.Append(ctx, live, nil); err != nil {
		t.Fatal(err)
	}
	ids = append(ids, live.ID)
	before += dumpReads(t, s, []string{live.ID})

	// Run one batch at a time, as if interrupted after each.
	var total CompressReport
	for runs := 0; ; runs++ {
		if runs > 50 {
			t.Fatal("compress-log never finished")
		}
		rep, err := s.CompressLog(ctx, CompressOptions{Batch: 100, PauseMs: -1, MaxBatches: 1})
		if err != nil {
			t.Fatal(err)
		}
		total.DictTrained = total.DictTrained || rep.DictTrained
		total.EventsRewritten += rep.EventsRewritten
		total.MessagesRaw += rep.MessagesRaw
		if rep.Done {
			break
		}
	}
	if !total.DictTrained || s.dictID() == 0 {
		t.Fatal("no dictionary was trained")
	}
	if total.EventsRewritten != 602 || total.MessagesRaw != 3 {
		t.Fatalf("rewrote %d events, %d message payloads", total.EventsRewritten, total.MessagesRaw)
	}
	var plain, kept int
	s.db.QueryRow(`SELECT COUNT(*) FROM event_log WHERE body_z IS NULL OR body != ''`).Scan(&plain)
	s.db.QueryRow(`SELECT COUNT(*) FROM messages WHERE raw_z IS NOT NULL`).Scan(&kept)
	s.db.QueryRow(`SELECT COUNT(*) FROM messages WHERE instr(body, '"raw":null') = 0`).Scan(&inline)
	if plain != 0 || inline != 0 || kept != 2 {
		t.Fatalf("after: %d plain events, %d inline payloads, %d kept payloads (want 0, 0, 2)", plain, inline, kept)
	}
	if after := dumpReads(t, s, ids); after != before {
		t.Fatalf("reads changed:\nbefore:\n%s\nafter:\n%s", before, after)
	}
	hits, err := s.Search(ctx, "lunch", "", "", time.Time{}, 5)
	if err != nil || len(hits) == 0 {
		t.Fatalf("search after compress: %d %v", len(hits), err)
	}
	// A second run has nothing to do.
	rep, err := s.CompressLog(ctx, CompressOptions{PauseMs: -1})
	if err != nil || rep.EventsRewritten != 0 || rep.MessagesRaw != 0 || !rep.Done {
		t.Fatalf("rerun: %+v %v", rep, err)
	}
}

func TestOlderDictionaryStillReads(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sb.db")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	base := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	for i := 0; i < 300; i++ {
		if _, err := s.Append(ctx, sampleMsg(i, base), nil); err != nil {
			t.Fatal(err)
		}
	}
	if ok, err := s.TrainDict(ctx, 300); err != nil || !ok {
		t.Fatalf("train: %v %v", ok, err)
	}
	first := s.dictID()
	withFirst := sampleMsg(1000, base)
	if _, err := s.Append(ctx, withFirst, nil); err != nil {
		t.Fatal(err)
	}
	if ok, err := s.TrainDict(ctx, 300); err != nil || !ok || s.dictID() == first {
		t.Fatalf("second train: %v %v", ok, err)
	}
	s.Close()

	// A fresh process view: forget the registry, reopen, read rows of both.
	codec.mu.Lock()
	codec.dicts = map[uint32][]byte{}
	codec.enc = map[uint32]*zstd.Encoder{}
	_ = rebuildDecoderLocked()
	codec.mu.Unlock()
	ro, err := OpenReadOnly(path)
	if err != nil {
		t.Fatal(err)
	}
	defer ro.Close()
	raw, err := ro.RawByEventID(ctx, withFirst.ID)
	if err != nil || string(raw) != string(withFirst.Raw) {
		t.Fatalf("row written with the first dictionary: %s %v", raw, err)
	}
}

func TestDictionaryTrainingSurvivesLargeSamplesAndBadInput(t *testing.T) {
	var input [][]byte
	base := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	for i := 0; i < 400; i++ {
		b, _ := json.Marshal(sampleMsg(i, base))
		input = append(input, b)
	}
	input = append(input, []byte(strings.Repeat(`{"x":"`+strings.Repeat("y", 1000)+`"}`, 200))) // 200 KB
	d, err := buildDict(input)
	if err != nil || len(d) == 0 {
		t.Fatalf("buildDict: %d bytes, %v", len(d), err)
	}
	s := mustOpen(t)
	if err := s.UseDict(context.Background(), []byte("not a dictionary")); err == nil {
		t.Fatal("UseDict accepted garbage")
	}
	if err := s.UseDict(context.Background(), d); err != nil {
		t.Fatal(err)
	}
	m := sampleMsg(1, base)
	if _, err := s.Append(context.Background(), m, nil); err != nil {
		t.Fatal(err)
	}
	if raw, err := s.RawByEventID(context.Background(), m.ID); err != nil || string(raw) != string(m.Raw) {
		t.Fatalf("read with imported dictionary: %s %v", raw, err)
	}
}

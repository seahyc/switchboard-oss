package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
	"github.com/seahyc/switchboard-oss/internal/store"
)

// seedRepairDB writes a database holding a made-up Telegram question, a reply,
// and an edit of the reply in the shape the connector emitted before it was
// fixed, which the store applies to the question.
func seedRepairDB(t *testing.T) (dbPath, parentID, replyID string) {
	t.Helper()
	dbPath = filepath.Join(t.TempDir(), "switchboard.db")
	st, err := store.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	t0 := time.Date(2026, 6, 9, 9, 0, 0, 0, time.UTC)
	msg := func(id string, n int, text string, ts time.Time) event.Message {
		raw, _ := json.Marshal(map[string]any{"ID": n, "Message": text})
		return event.Message{
			ID: id, Platform: event.PlatformTelegram, AccountID: "telegram:self", ChatID: "telegram:user:1",
			ChatType: event.ChatDM, Sender: event.Sender{PlatformUserID: "u1", DisplayName: "Alice"},
			TS: ts, Kind: event.KindText, Text: text, Source: event.SourceLive, IngestedAt: ts, Raw: raw,
		}
	}
	parentID, replyID = "telegram:user:1:10", "telegram:user:1:11"
	parent := msg(parentID, 10, "question", t0)
	reply := msg(replyID, 11, "thinking", t0.Add(time.Second))
	reply.ReplyTo = parentID
	edit := msg(replyID, 11, "answer", reply.TS)
	edit.ReplyTo = parentID
	edit.Kind = event.KindEdit
	editedAt := t0.Add(2 * time.Second)
	edit.EditedTS = &editedAt
	for _, m := range []event.Message{parent, reply, edit} {
		if _, err := st.Append(context.Background(), m, nil); err != nil {
			t.Fatalf("seed %s: %v", m.ID, err)
		}
	}
	return dbPath, parentID, replyID
}

// runRepair runs the subcommand and returns what it printed.
func runRepair(t *testing.T, args ...string) (store.EditRepairReport, string, error) {
	t.Helper()
	original := os.Stdout
	read, write, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stdout = write
	callErr := cmdRepairTelegramEdits(context.Background(), args)
	_ = write.Close()
	os.Stdout = original
	var out bytes.Buffer
	if _, err := out.ReadFrom(read); err != nil {
		t.Fatal(err)
	}
	_ = read.Close()
	var rep store.EditRepairReport
	if callErr == nil {
		if err := json.Unmarshal(out.Bytes(), &rep); err != nil {
			t.Fatalf("output is not a report: %v\n%s", err, out.String())
		}
	}
	return rep, out.String(), callErr
}

func messageText(t *testing.T, dbPath, id string) string {
	t.Helper()
	st, err := store.OpenReadOnly(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	m, ok, err := st.MessageByID(context.Background(), id)
	if err != nil || !ok {
		t.Fatalf("message %s: ok=%v err=%v", id, ok, err)
	}
	return m.Text
}

func TestRepairTelegramEditsOfflineDryRunThenApply(t *testing.T) {
	dbPath, parentID, replyID := seedRepairDB(t)

	// A dry run is the default, prints counts per chat and samples, and writes nothing.
	rep, out, err := runRepair(t, "--db", dbPath)
	if err != nil {
		t.Fatalf("dry run: %v", err)
	}
	if rep.Applied || rep.MisdirectedEvents != 1 || rep.Changes != 2 || len(rep.Chats) != 1 || len(rep.Samples) != 2 {
		t.Fatalf("dry run report: %+v", rep)
	}
	if !strings.Contains(out, `"text": "question"`) || !strings.Contains(out, `"text": "answer"`) {
		t.Fatalf("dry run output lacks before/after text:\n%s", out)
	}
	if messageText(t, dbPath, parentID) != "answer" || messageText(t, dbPath, replyID) != "thinking" {
		t.Fatal("dry run changed the database")
	}

	// --redact keeps text out of the output.
	_, out, err = runRepair(t, "--db", dbPath, "--redact")
	if err != nil {
		t.Fatalf("redacted dry run: %v", err)
	}
	for _, word := range []string{"question", "answer", "thinking"} {
		if strings.Contains(out, word) {
			t.Fatalf("redacted output contains message text %q:\n%s", word, out)
		}
	}
	if !strings.Contains(out, `"text_len"`) {
		t.Fatalf("redacted output lacks lengths:\n%s", out)
	}

	rep, _, err = runRepair(t, "--db", dbPath, "--apply", "--samples", "0")
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if !rep.Applied || rep.Changes != 2 || len(rep.Samples) != 0 {
		t.Fatalf("apply report: %+v", rep)
	}
	if messageText(t, dbPath, parentID) != "question" || messageText(t, dbPath, replyID) != "answer" {
		t.Fatalf("after apply: parent=%q reply=%q", messageText(t, dbPath, parentID), messageText(t, dbPath, replyID))
	}

	rep, _, err = runRepair(t, "--db", dbPath, "--apply")
	if err != nil || rep.Changes != 0 {
		t.Fatalf("second apply: %+v %v", rep, err)
	}
}

// With the daemon running (it holds the writer lease), a dry run on the file
// still works and --apply is refused before anything is written.
func TestRepairTelegramEditsOfflineNextToARunningDaemon(t *testing.T) {
	dbPath, parentID, _ := seedRepairDB(t)
	writer, err := store.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()

	rep, _, err := runRepair(t, "--db", dbPath, "--chat", "telegram:user:1")
	if err != nil || rep.Changes != 2 {
		t.Fatalf("dry run next to a writer: %+v %v", rep, err)
	}
	_, _, err = runRepair(t, "--db", dbPath, "--apply")
	if err == nil || !strings.Contains(err.Error(), "already open") {
		t.Fatalf("expected the writer lease to refuse --apply, got %v", err)
	}
	m, ok, err := writer.MessageByID(context.Background(), parentID)
	if err != nil || !ok || m.Text != "answer" {
		t.Fatalf("database changed despite the refusal: %+v %v", m, err)
	}
}

func TestRepairTelegramEditsOfflineRejectsBadInput(t *testing.T) {
	if _, _, err := runRepair(t, "--db", filepath.Join(t.TempDir(), "missing.db")); err == nil || !strings.Contains(err.Error(), "existing database required") {
		t.Fatalf("missing database: %v", err)
	}
	dbPath, _, _ := seedRepairDB(t)
	if _, _, err := runRepair(t, "--db", dbPath, "--samples", "-1"); err == nil {
		t.Fatal("negative --samples accepted")
	}
	if _, _, err := runRepair(t, "--db", dbPath, "stray"); err == nil || !strings.Contains(err.Error(), "unexpected argument") {
		t.Fatalf("stray argument: %v", err)
	}
}

package store

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"
)

// The retired bot_inbox table is archived on open, rows and all, once; the
// legacy cursor lookup then reads the archive.
func TestBotInboxIsArchivedOnOpen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "switchboard.db")
	old, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := old.Exec(`CREATE TABLE bot_inbox (
		seq INTEGER PRIMARY KEY AUTOINCREMENT, platform TEXT NOT NULL, event_id TEXT NOT NULL UNIQUE,
		received_at TEXT NOT NULL, item TEXT NOT NULL);
		CREATE INDEX bot_inbox_platform_seq ON bot_inbox(platform, seq);`); err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 12, 11, 9, 0, 0, 0, time.UTC)
	for i, id := range []string{"lark:om_1", "lark:om_2", "lark:om_3"} {
		if _, err := old.Exec(`INSERT INTO bot_inbox(platform, event_id, received_at, item) VALUES ('lark', ?, ?, '{}')`,
			id, at.Add(time.Duration(i)*time.Second).Format(time.RFC3339Nano)); err != nil {
			t.Fatal(err)
		}
	}
	_ = old.Close()

	for round := 0; round < 2; round++ { // a second open changes nothing
		s, err := Open(path)
		if err != nil {
			t.Fatal(err)
		}
		tables := map[string]int{}
		rows, err := s.db.Query(`SELECT name FROM sqlite_master WHERE name LIKE 'bot_inbox%'`)
		if err != nil {
			t.Fatal(err)
		}
		for rows.Next() {
			var name string
			_ = rows.Scan(&name)
			tables[name]++
		}
		_ = rows.Close()
		if tables["bot_inbox"] != 0 || tables["bot_inbox_platform_seq"] != 0 || tables["bot_inbox_archive"] != 1 || tables["bot_inbox_archive_platform_seq"] != 1 {
			t.Fatalf("round %d: tables = %v", round, tables)
		}
		var n int
		if err := s.db.QueryRow(`SELECT COUNT(*) FROM bot_inbox_archive`).Scan(&n); err != nil || n != 3 {
			t.Fatalf("round %d: archived rows = %d, %v", round, n, err)
		}
		refs, err := s.BotInboxAfter(context.Background(), "lark", 1, 10)
		if err != nil || len(refs) != 2 || refs[0].EventID != "lark:om_2" || !refs[0].ReceivedAt.Equal(at.Add(time.Second)) {
			t.Fatalf("round %d: after 1 = %+v, %v", round, refs, err)
		}
		_ = s.Close()
	}
}

// A database that never had the table gets neither table, and the legacy
// cursor lookup finds nothing.
func TestNoBotInboxArchiveOnAFreshDatabase(t *testing.T) {
	s := mustOpen(t)
	var n int
	if err := s.db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE name LIKE 'bot_inbox%'`).Scan(&n); err != nil || n != 0 {
		t.Fatalf("tables = %d, %v", n, err)
	}
	if refs, err := s.BotInboxAfter(context.Background(), "lark", 0, 10); err != nil || len(refs) != 0 {
		t.Fatalf("after 0 = %+v, %v", refs, err)
	}
}

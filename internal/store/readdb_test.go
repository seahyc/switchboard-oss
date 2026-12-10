package store

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
)

// TestReadDBScanDoesNotBlockAppend regresses the ingest stall where a long
// analytical scan held the single writer connection: an open cursor on ReadDB
// must not keep Append from committing.
func TestReadDBScanDoesNotBlockAppend(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "sb.db"))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer s.Close()
	ctx := context.Background()
	if _, err := s.Append(ctx, mkMsg(event.PlatformTelegram, "m1", "telegram:c", "one", time.Now().UTC()), nil); err != nil {
		t.Fatalf("seed append: %v", err)
	}
	if s.ReadDB() == s.DB() {
		t.Fatal("file-backed store must use a separate read pool")
	}

	rows, err := s.ReadDB().QueryContext(ctx, `SELECT id FROM messages`)
	if err != nil {
		t.Fatalf("scan: %v", err)
	}
	defer rows.Close()
	if !rows.Next() {
		t.Fatal("scan returned no rows")
	}

	actx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if _, err := s.Append(actx, mkMsg(event.PlatformTelegram, "m2", "telegram:c", "two", time.Now().UTC()), nil); err != nil {
		t.Fatalf("append blocked behind an open read-pool scan: %v", err)
	}
}

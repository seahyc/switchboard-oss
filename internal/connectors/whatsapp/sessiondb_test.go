package whatsapp

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"go.mau.fi/whatsmeow/store/sqlstore"
	waLog "go.mau.fi/whatsmeow/util/log"
)

func TestSessionStoreUsesWALAndCheckpointsOnShutdown(t *testing.T) {
	path := filepath.Join(t.TempDir(), "whatsapp.db")
	db, err := sql.Open("sqlite", fmt.Sprintf("file:%s?_pragma=foreign_keys(1)&_pragma=journal_mode(WAL)&_pragma=busy_timeout(30000)", path))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := sqlstore.NewWithDB(db, "sqlite", waLog.Noop).Upgrade(context.Background()); err != nil {
		t.Fatal(err)
	}
	var mode string
	if err := db.QueryRow("PRAGMA journal_mode").Scan(&mode); err != nil || mode != "wal" {
		t.Fatalf("journal_mode = %q, %v; want wal", mode, err)
	}
	if info, err := os.Stat(path + "-wal"); err != nil || info.Size() == 0 {
		t.Fatalf("schema writes should be in the WAL before the checkpoint: %v %v", info, err)
	}
	(&Connector{db: db, log: waLog.Noop}).checkpoint()
	if info, err := os.Stat(path + "-wal"); err == nil && info.Size() != 0 {
		t.Fatalf("WAL should be empty after the shutdown checkpoint, size %d", info.Size())
	}
}

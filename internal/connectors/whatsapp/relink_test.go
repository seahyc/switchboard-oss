package whatsapp

import (
	"context"
	"path/filepath"
	"testing"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/store/sqlstore"
	waLog "go.mau.fi/whatsmeow/util/log"
	_ "modernc.org/sqlite"
)

func TestRevokedSessionGetsFreshDevice(t *testing.T) {
	ctx := context.Background()
	dsn := "file:" + filepath.Join(t.TempDir(), "wa.db") + "?_pragma=foreign_keys(1)"
	container, err := sqlstore.New(ctx, "sqlite", dsn, waLog.Noop)
	if err != nil {
		t.Fatalf("sqlstore: %v", err)
	}
	c := &Connector{container: container, log: waLog.Noop, client: whatsmeow.NewClient(container.NewDevice(), waLog.Noop)}

	if c.NeedsRelink() {
		t.Fatal("a never-paired device is not a revoked session")
	}
	// What whatsmeow leaves behind after a remote logout: ID cleared, stores dead.
	c.client.Store.Deleted = true
	if !c.NeedsRelink() {
		t.Fatal("deleted session must request relink")
	}
	c.mu.Lock()
	c.loginRunning = true
	c.mu.Unlock()
	if c.NeedsRelink() {
		t.Fatal("no relink while a QR loop is already running")
	}
	c.mu.Lock()
	c.loginRunning = false
	c.mu.Unlock()

	old := c.client
	c.resetDevice()
	if c.client == old || c.client.Store.Deleted || c.client.Store.ID != nil {
		t.Fatal("resetDevice must install a fresh, unpaired device")
	}
	if c.NeedsRelink() {
		t.Fatal("fresh device must not request relink")
	}
}

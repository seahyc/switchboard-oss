package daemon

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/connectors"
)

// revokedConnector reports a revoked session until Login re-pairs it.
type revokedConnector struct {
	fakeConnector
	logins atomic.Int32
	paired atomic.Bool
}

func (r *revokedConnector) NeedsRelink() bool { return !r.paired.Load() }
func (r *revokedConnector) Login(context.Context) (connectors.LoginStatus, error) {
	r.logins.Add(1)
	r.paired.Store(true)
	return connectors.LoginStatus{Connected: true}, nil
}
func (r *revokedConnector) Status(context.Context) (connectors.LoginStatus, error) {
	return connectors.LoginStatus{Connected: r.paired.Load()}, nil
}

func TestRelinkRevokedDrivesLoginOnce(t *testing.T) {
	d, err := New(Config{DBPath: ":memory:"})
	if err != nil {
		t.Fatalf("new daemon: %v", err)
	}
	rc := &revokedConnector{fakeConnector: fakeConnector{name: "whatsapp"}}
	d.Register(rc)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	d.relinkRevoked(ctx)
	deadline := time.Now().Add(2 * time.Second)
	for rc.logins.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := rc.logins.Load(); got != 1 {
		t.Fatalf("logins = %d, want 1", got)
	}
	d.relinkRevoked(ctx) // now paired: must not log in again
	time.Sleep(50 * time.Millisecond)
	if got := rc.logins.Load(); got != 1 {
		t.Fatalf("logins after re-pair = %d, want 1", got)
	}
}

// troubledConnector reports problems like the WhatsApp connector does.
type troubledConnector struct{ fakeConnector }

func (*troubledConnector) Problems() map[string]connectors.ProblemCount {
	return map[string]connectors.ProblemCount{"undecryptable": {LastHour: 3, LastDay: 7, LastAt: time.Date(2026, 11, 26, 16, 0, 0, 0, time.UTC)}}
}

func TestConnectorHealthReportsProblems(t *testing.T) {
	d, err := New(Config{DBPath: ":memory:"})
	if err != nil {
		t.Fatalf("new daemon: %v", err)
	}
	d.Register(&troubledConnector{fakeConnector{name: "whatsapp"}})
	h, err := d.ConnectorHealth(context.Background(), "whatsapp")
	if err != nil {
		t.Fatal(err)
	}
	got := h.Problems["undecryptable"]
	if got.LastHour != 3 || got.LastDay != 7 || got.LastAt != "2026-11-26T16:00:00Z" {
		t.Fatalf("problems not reported: %+v", h.Problems)
	}
}

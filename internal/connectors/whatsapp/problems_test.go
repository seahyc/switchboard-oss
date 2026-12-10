package whatsapp

import (
	"testing"

	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"

	"github.com/seahyc/switchboard-oss/internal/connectors"
)

func TestNoteProblemCountsTroubleEvents(t *testing.T) {
	c := &Connector{problems: &connectors.ProblemLog{}}
	c.noteProblem(&events.UndecryptableMessage{})
	c.noteProblem(&events.UndecryptableMessage{IsUnavailable: true})
	c.noteProblem(&events.UndecryptableMessage{IsUnavailable: true, UnavailableType: events.UnavailableTypeViewOnce})
	c.noteProblem(&events.AppStateSyncError{})
	c.noteProblem(&events.StreamReplaced{})
	c.noteProblem(&events.Message{})
	got := c.Problems()
	for kind, want := range map[string]int{problemUndecryptable: 1, problemUnavailable: 1, problemAppState: 1, problemStreamReplaced: 1} {
		if got[kind].LastHour != want {
			t.Errorf("%s: want %d, got %+v", kind, want, got[kind])
		}
	}
	if len(got) != 4 {
		t.Errorf("view-once and normal messages are not problems; got %v", got)
	}
}

func TestProblemLoggerCountsMissingAppStateKeys(t *testing.T) {
	p := &connectors.ProblemLog{}
	l := withProblemCounts(waLog.Noop, p).Sub("client")
	l.Errorf("Failed to sync app state after notification: %v", "failed to get key 000000000000 to verify patch v144 MACs: didn't find app state key")
	l.Warnf("Error decrypting message %s from %s: message secret for %s not found", "a", "b@bot", "c")
	l.Infof("Successfully authenticated")
	if got := p.Counts()[problemAppState].LastHour; got != 1 {
		t.Fatalf("want one app-state problem from the log line, got %d", got)
	}
	if len(p.Counts()) != 1 {
		t.Fatalf("other log lines are not counted: %v", p.Counts())
	}
}

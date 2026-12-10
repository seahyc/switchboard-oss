package comprehend

import (
	"os"
	"testing"
	"time"
)

// The fixtures were written for one fixed zone (UTC+8). Pin it for the whole
// package so results do not depend on the machine that runs the tests.
const testZoneName = "Asia/Singapore"

var testZone = func() *time.Location {
	loc, err := time.LoadLocation(testZoneName)
	if err != nil {
		panic(err)
	}
	return loc
}()

func TestMain(m *testing.M) {
	os.Setenv("SWITCHBOARD_TZ", testZoneName)
	os.Exit(m.Run())
}

func TestHomeLocation(t *testing.T) {
	t.Setenv("SWITCHBOARD_TZ", "")
	if got := HomeLocation(); got != time.Local {
		t.Fatalf("without SWITCHBOARD_TZ the local zone is used, got %v", got)
	}

	t.Setenv("SWITCHBOARD_TZ", "Europe/Berlin")
	if got := HomeLocation().String(); got != "Europe/Berlin" {
		t.Fatalf("SWITCHBOARD_TZ must select the zone, got %q", got)
	}

	t.Setenv("SWITCHBOARD_TZ", "Not/AZone")
	if _, err := LoadHomeLocation(); err == nil {
		t.Fatal("an unknown zone name must be reported")
	}
	if got := HomeLocation(); got != time.Local {
		t.Fatalf("an unknown zone falls back to the local zone, got %v", got)
	}
}

// The due date of "tomorrow" depends on which calendar day the message was
// sent in the home zone, not in UTC.
func TestDueDateFollowsHomeZone(t *testing.T) {
	anchor := time.Date(2026, 6, 12, 20, 0, 0, 0, time.UTC) // already the 13th at UTC+8

	t.Setenv("SWITCHBOARD_TZ", testZoneName)
	if got := parseDueFromText("I will send it tomorrow", anchor, nil); got != "2026-06-14" {
		t.Fatalf("UTC+8: got %q, want 2026-06-14", got)
	}
	t.Setenv("SWITCHBOARD_TZ", "America/New_York")
	if got := parseDueFromText("I will send it tomorrow", anchor, nil); got != "2026-06-13" {
		t.Fatalf("New York: got %q, want 2026-06-13", got)
	}
}

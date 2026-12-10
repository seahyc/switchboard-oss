package connectors

import (
	"testing"
	"time"
)

func TestProblemLogCountsHourAndDay(t *testing.T) {
	now := time.Date(2026, 11, 26, 12, 0, 0, 0, time.UTC)
	p := &ProblemLog{now: func() time.Time { return now }}
	at := func(d time.Duration) { now = time.Date(2026, 11, 26, 12, 0, 0, 0, time.UTC).Add(d); p.Add("x") }
	at(-25 * time.Hour) // dropped: older than a day
	at(-3 * time.Hour)
	at(-30 * time.Minute)
	at(-1 * time.Minute)
	now = time.Date(2026, 11, 26, 12, 0, 0, 0, time.UTC)
	c := p.Counts()["x"]
	if c.LastHour != 2 || c.LastDay != 3 {
		t.Fatalf("want 2 in the hour and 3 in the day, got %+v", c)
	}
	now = now.Add(25 * time.Hour)
	if _, ok := p.Counts()["x"]; ok {
		t.Fatal("kinds with nothing in the last day are dropped")
	}
}

func TestProblemLogNilSafe(t *testing.T) {
	var p *ProblemLog
	p.Add("x")
	if p.Counts() != nil {
		t.Fatal("nil log reports nothing")
	}
}

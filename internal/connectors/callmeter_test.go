package connectors

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestCallMeter(t *testing.T) {
	at := time.Date(2026, 12, 11, 10, 0, 30, 0, time.UTC)
	m := &CallMeter{now: func() time.Time { return at }}
	m.Add(5)
	at = at.Add(2 * time.Minute)
	m.Add(3)
	if s := m.Stats(); s.LastMinute != 3 || s.LastHour != 8 || s.PeakMinuteHour != 5 || s.LastDay != 8 {
		t.Fatalf("stats %+v", s)
	}
	at = at.Add(2 * time.Hour)
	if s := m.Stats(); s.LastHour != 0 || s.LastDay != 8 {
		t.Fatalf("after 2h %+v", s)
	}
	at = at.Add(24 * time.Hour)
	m.Add(1)
	if s := m.Stats(); s.LastDay != 1 {
		t.Fatalf("after a day %+v", s)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer srv.Close()
	live := &CallMeter{}
	c := &http.Client{Transport: live.Transport(nil)}
	for i := 0; i < 3; i++ {
		resp, err := c.Get(srv.URL)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
	}
	if s := live.Stats(); s.LastMinute != 3 {
		t.Fatalf("transport counted %+v", s)
	}
}

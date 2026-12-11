package connectors

import (
	"net/http"
	"sync"
	"time"
)

// CallStats is how many API requests a connector made: in the last minute,
// hour and day, and the busiest minute of the last hour (what a per-minute
// quota sees).
type CallStats struct {
	LastMinute     int `json:"last_minute"`
	LastHour       int `json:"last_hour"`
	LastDay        int `json:"last_day"`
	PeakMinuteHour int `json:"peak_minute_last_hour"`
}

// CallReporter is a connector that counts its API requests.
type CallReporter interface {
	APICalls() CallStats
}

// CallMeter counts requests per minute over the last day. The zero value is
// ready to use.
type CallMeter struct {
	mu     sync.Mutex
	counts [1440]int
	minute [1440]int64 // the unix minute each slot holds
	now    func() time.Time
}

func (m *CallMeter) clock() time.Time {
	if m.now != nil {
		return m.now()
	}
	return time.Now()
}

// Add counts n requests now.
func (m *CallMeter) Add(n int) {
	min := m.clock().Unix() / 60
	i := min % 1440
	m.mu.Lock()
	if m.minute[i] != min {
		m.minute[i], m.counts[i] = min, 0
	}
	m.counts[i] += n
	m.mu.Unlock()
}

// Stats reports the counts.
func (m *CallMeter) Stats() CallStats {
	now := m.clock().Unix() / 60
	var s CallStats
	m.mu.Lock()
	defer m.mu.Unlock()
	for back := int64(0); back < 1440; back++ {
		min := now - back
		i := min % 1440
		if m.minute[i] != min {
			continue
		}
		n := m.counts[i]
		s.LastDay += n
		if back < 60 {
			s.LastHour += n
			s.PeakMinuteHour = max(s.PeakMinuteHour, n)
		}
		if back < 1 {
			s.LastMinute += n
		}
	}
	return s
}

// Transport counts every request made through base (http.DefaultTransport
// when nil).
func (m *CallMeter) Transport(base http.RoundTripper) http.RoundTripper {
	if base == nil {
		base = http.DefaultTransport
	}
	return meteredTransport{m: m, base: base}
}

type meteredTransport struct {
	m    *CallMeter
	base http.RoundTripper
}

func (t meteredTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	t.m.Add(1)
	return t.base.RoundTrip(r)
}

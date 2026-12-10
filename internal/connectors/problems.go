package connectors

import (
	"sort"
	"sync"
	"time"
)

// ProblemReporter is implemented by connectors that count their own trouble
// signals (undecryptable messages, failed state syncs, disconnects). A
// connector can report "connected" while silently missing messages; these
// counts are what show that from outside.
type ProblemReporter interface {
	Problems() map[string]ProblemCount
}

// ProblemCount is one kind of problem over the last hour and day.
type ProblemCount struct {
	LastHour int
	LastDay  int
	LastAt   time.Time
}

// problemKeep caps the timestamps kept per kind; a storm still reads as "many".
const problemKeep = 5000

// ProblemLog records problem timestamps by kind for the last 24 hours. Safe
// for concurrent use; the zero value is ready.
type ProblemLog struct {
	mu   sync.Mutex
	now  func() time.Time
	seen map[string][]time.Time
}

func (p *ProblemLog) clock() time.Time {
	if p.now != nil {
		return p.now()
	}
	return time.Now()
}

// Add records one occurrence of kind now.
func (p *ProblemLog) Add(kind string) {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.seen == nil {
		p.seen = map[string][]time.Time{}
	}
	now := p.clock()
	ts := prune(append(p.seen[kind], now), now)
	if len(ts) > problemKeep {
		ts = ts[len(ts)-problemKeep:]
	}
	p.seen[kind] = ts
}

// Counts returns every kind seen in the last 24 hours.
func (p *ProblemLog) Counts() map[string]ProblemCount {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	now := p.clock()
	out := map[string]ProblemCount{}
	for kind, ts := range p.seen {
		ts = prune(ts, now)
		p.seen[kind] = ts
		if len(ts) == 0 {
			delete(p.seen, kind)
			continue
		}
		hour := len(ts) - sort.Search(len(ts), func(i int) bool { return now.Sub(ts[i]) <= time.Hour })
		out[kind] = ProblemCount{LastHour: hour, LastDay: len(ts), LastAt: ts[len(ts)-1]}
	}
	return out
}

// prune drops timestamps older than a day (ts is in ascending order).
func prune(ts []time.Time, now time.Time) []time.Time {
	i := sort.Search(len(ts), func(i int) bool { return now.Sub(ts[i]) <= 24*time.Hour })
	return ts[i:]
}

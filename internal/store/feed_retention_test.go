package store

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
)

func appendN(t *testing.T, s *Store, n int, chats int) {
	t.Helper()
	ts := time.Date(2026, 6, 9, 8, 0, 0, 0, time.UTC)
	for i := 0; i < n; i++ {
		m := mkMsg(event.PlatformTelegram, fmt.Sprintf("m%03d", i), fmt.Sprintf("telegram:c%d", i%chats), "hi", ts.Add(time.Duration(i)*time.Second))
		if _, err := s.Append(context.Background(), m, nil); err != nil {
			t.Fatal(err)
		}
	}
}

// Every row lands in exactly one partition, each partition keeps feed order,
// and a chat never spans two partitions, however small the pages.
func TestFeedPartitionsCoverOnceAndKeepChatOrder(t *testing.T) {
	s := mustOpen(t)
	ctx := context.Background()
	appendN(t, s, 60, 7)
	const n = 3
	seen := map[string]int{}
	chatPart := map[string]int{}
	for k := 0; k < n; k++ {
		var after, last int64
		for guard := 0; guard < 100; guard++ {
			p, err := s.FeedWith(ctx, after, 4, nil, FeedOpts{Partition: k, Partitions: n})
			if err != nil {
				t.Fatal(err)
			}
			for _, e := range p.Entries {
				if e.Seq <= last {
					t.Fatalf("partition %d out of order at %d", k, e.Seq)
				}
				last = e.Seq
				seen[e.ID]++
				if prev, ok := chatPart[e.ChatID]; ok && prev != k {
					t.Fatalf("chat %s in partitions %d and %d", e.ChatID, prev, k)
				}
				chatPart[e.ChatID] = k
			}
			if p.Next == after && len(p.Entries) == 0 {
				break
			}
			after = p.Next
			if after >= p.Head {
				break
			}
		}
	}
	if len(seen) != 60 {
		t.Fatalf("partitions covered %d of 60 rows", len(seen))
	}
	for id, c := range seen {
		if c != 1 {
			t.Fatalf("%s seen %d times", id, c)
		}
	}
	if _, err := s.FeedWith(ctx, 0, 10, nil, FeedOpts{Partition: 3, Partitions: 3}); err == nil {
		t.Fatal("partition k >= n must fail")
	}
}

func TestFeedSeqAtAndRetention(t *testing.T) {
	s := mustOpen(t)
	ctx := context.Background()
	appendN(t, s, 10, 2)
	// Backdate the first six rows' sightings to 500 days ago.
	old := time.Now().Add(-500 * 24 * time.Hour).UTC().Format(time.RFC3339Nano)
	if _, err := s.db.ExecContext(ctx, `UPDATE event_feed SET at=? WHERE seq <= 6`, old); err != nil {
		t.Fatal(err)
	}
	seq, err := s.FeedSeqAt(ctx, time.Now().Add(-24*time.Hour))
	if err != nil || seq != 6 {
		t.Fatalf("FeedSeqAt = %d, %v; want 6", seq, err)
	}
	if head, _ := s.FeedSeqAt(ctx, time.Now().Add(time.Hour)); head != 10 {
		t.Fatalf("FeedSeqAt(future) = %d, want head 10", head)
	}
	// Before pruning, a reader from 0 sees everything and no gap.
	p, _ := s.Feed(ctx, 0, 100, nil)
	if len(p.Entries) != 10 || p.Gap {
		t.Fatalf("before prune: %d entries gap=%v", len(p.Entries), p.Gap)
	}
	var total int64
	for {
		n, err := s.PruneFeed(ctx, time.Now().Add(-FeedRetention), 4)
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			break
		}
		total += n
	}
	if total != 6 {
		t.Fatalf("pruned %d, want 6", total)
	}
	// The archive keeps every event.
	if m, ok, _ := s.MessageByID(ctx, "telegram:m000"); !ok || m.ID == "" {
		t.Fatal("pruning the feed must keep the event")
	}
	p, _ = s.Feed(ctx, 2, 100, nil)
	if !p.Gap || p.Oldest != 7 || len(p.Entries) != 4 || p.Entries[0].Seq != 7 {
		t.Fatalf("after prune from 2: gap=%v oldest=%d entries=%d", p.Gap, p.Oldest, len(p.Entries))
	}
	p, _ = s.Feed(ctx, 6, 100, nil)
	if p.Gap {
		t.Fatal("a reader at the pruned boundary has no gap")
	}
}

// The head row survives pruning even when it is old, so cursors keep meaning.
func TestPruneFeedKeepsHead(t *testing.T) {
	s := mustOpen(t)
	ctx := context.Background()
	appendN(t, s, 3, 1)
	old := time.Now().Add(-500 * 24 * time.Hour).UTC().Format(time.RFC3339Nano)
	s.db.ExecContext(ctx, `UPDATE event_feed SET at=?`, old)
	for {
		n, _ := s.PruneFeed(ctx, time.Now().Add(-FeedRetention), 100)
		if n == 0 {
			break
		}
	}
	if head, _ := s.FeedHead(ctx); head != 3 {
		t.Fatalf("head = %d, want 3", head)
	}
}

func TestFeedSeqAtKeepsTheFirstSecond(t *testing.T) {
	s := mustOpen(t)
	ctx := context.Background()
	appendN(t, s, 4, 2)
	// Rows written within one second: the text of a time with a fraction sorts
	// before the whole second's ("…:05.5Z" < "…:05Z"), which once skipped them.
	for seq, at := range map[int]string{
		1: "2026-06-09T08:00:04.9Z",
		2: "2026-06-09T08:00:05Z",
		3: "2026-06-09T08:00:05.5Z",
		4: "2026-06-09T08:00:06.1Z",
	} {
		if _, err := s.db.ExecContext(ctx, `UPDATE event_feed SET at=? WHERE seq = ?`, at, seq); err != nil {
			t.Fatal(err)
		}
	}
	for since, want := range map[string]int64{
		"2026-06-09T08:00:05Z":   1, // rows 2.. (05Z and 05.5Z)
		"2026-06-09T08:00:05.2Z": 2, // row 3..
		"2026-06-09T08:00:04Z":   0,
		"2026-06-09T08:00:05.6Z": 3,
		"2026-06-09T08:00:06Z":   3,
		"2026-06-09T08:00:06.2Z": 4, // none: the head
	} {
		at, _ := time.Parse(time.RFC3339Nano, since)
		if got, err := s.FeedSeqAt(ctx, at); err != nil || got != want {
			t.Errorf("FeedSeqAt(%s) = %d, %v; want %d", since, got, err, want)
		}
	}
}

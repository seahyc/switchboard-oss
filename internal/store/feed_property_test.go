package store

// Formal-verification companion (see .claude/skills/verify-event-feed): the real Store, generated inputs. While
// writers append events and further sightings concurrently, a reader that pages with Feed from its last Next, under a
// random scope and page size, receives every row its scope admits, in seq order, exactly once, and nothing else.
// verify/tla/Feed.tla covers crash and acknowledgement orderings; this covers the SQL.

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
)

var feedAccounts = []string{"telegram:bot", "telegram:owner", "gmail:a@example.com", "gmail:b@example.com"}

func randomScope(r *rand.Rand) *Scope {
	choices := []string{"telegram:bot", "telegram:owner", "gmail:a@example.com", "gmail:*", "telegram:*", "*"}
	sc := &Scope{}
	for _, a := range choices {
		if r.Intn(3) == 0 {
			sc.Accounts = append(sc.Accounts, a)
		}
	}
	if len(sc.Accounts) == 0 {
		sc.Accounts = []string{choices[r.Intn(len(choices))]}
	}
	if r.Intn(4) == 0 {
		sc.Chats = []string{"telegram:c1", "gmail:t1"}
	}
	if r.Intn(4) == 0 {
		sc.ExcludeChats = []string{"telegram:c2"}
	}
	if r.Intn(5) == 0 {
		sc.Platforms = []string{"gmail"}
	}
	return sc
}

// feedMessage is an event of account acc; ids repeat across accounts, so a repeat is a further sighting.
func feedMessage(r *rand.Rand, acc string, n int) event.Message {
	platform, _, _ := strings.Cut(acc, ":")
	chat := platform + ":c" + strconv.Itoa(1+r.Intn(3))
	if platform == "gmail" {
		chat = "gmail:t" + strconv.Itoa(1+r.Intn(3))
	}
	m := mkMsg(platform, "m"+strconv.Itoa(r.Intn(n)), chat, "hello", time.Date(2026, 12, 11, 8, 0, r.Intn(60), 0, time.UTC))
	m.AccountID = acc
	if platform == "gmail" {
		m.ChatType = event.ChatEmail
	}
	return m
}

func TestFeedPropertyNoLossNoLeakUnderConcurrentWrites(t *testing.T) {
	seed := time.Now().UnixNano()
	if v := os.Getenv("FEED_SEED"); v != "" {
		seed, _ = strconv.ParseInt(v, 10, 64)
	}
	t.Logf("FEED_SEED=%d", seed)
	rounds := 12
	if testing.Short() {
		rounds = 4
	}
	for round := 0; round < rounds; round++ {
		r := rand.New(rand.NewSource(seed + int64(round)))
		t.Run(fmt.Sprintf("round%d", round), func(t *testing.T) { feedRound(t, r) })
	}
}

func feedRound(t *testing.T, r *rand.Rand) {
	ctx := context.Background()
	s, err := Open(filepath.Join(t.TempDir(), "feed.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	scope := randomScope(r)
	limit := 1 + r.Intn(5)
	writes := 40 + r.Intn(60)
	ids := 5 + r.Intn(30)
	plans := make([]event.Message, writes)
	for i := range plans {
		plans[i] = feedMessage(r, feedAccounts[r.Intn(len(feedAccounts))], ids)
	}

	var wg sync.WaitGroup
	defer wg.Wait() // before the store closes, also when the reader fails first
	done := make(chan struct{})
	for w := 0; w < 3; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := w; i < len(plans); i += 3 {
				if _, err := s.Append(ctx, plans[i], nil); err != nil {
					t.Errorf("append: %v", err)
					return
				}
			}
		}(w)
	}
	go func() { wg.Wait(); close(done) }()

	got := map[int64]FeedEntry{}
	var after, last int64
	finished := false
	for {
		select {
		case <-done:
			finished = true
		default:
		}
		page, err := s.Feed(ctx, after, limit, scope)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range page.Entries {
			if e.Seq <= last {
				t.Fatalf("seq %d after %d: out of order or twice", e.Seq, last)
			}
			last = e.Seq
			if !scope.Allows(e.Event.Platform, e.Event.ChatID, e.Event.AccountID) || e.AccountID != e.Event.AccountID {
				t.Fatalf("entry outside scope %+v: %+v", scope, e)
			}
			got[e.Seq] = e
		}
		if page.Next < after {
			t.Fatalf("next %d went back from %d", page.Next, after)
		}
		after = page.Next
		if finished && len(page.Entries) == 0 {
			head, _ := s.FeedHead(ctx)
			if after >= head {
				break
			}
		}
	}

	// Every row the scope admits, read straight from the table, was received.
	rows, err := s.roDB.QueryContext(ctx, `SELECT seq, platform, account_id, chat_id FROM event_feed ORDER BY seq`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	want := 0
	for rows.Next() {
		var seq int64
		var platform, acc, chat string
		if err := rows.Scan(&seq, &platform, &acc, &chat); err != nil {
			t.Fatal(err)
		}
		if !scope.Allows(platform, chat, acc) {
			continue
		}
		want++
		if _, ok := got[seq]; !ok {
			t.Fatalf("row %d (%s %s %s) in scope %+v was never received (limit %d)", seq, platform, acc, chat, scope, limit)
		}
	}
	if want != len(got) {
		t.Fatalf("received %d rows, scope admits %d", len(got), want)
	}
}

package store

import (
	"context"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
)

func feedIDs(p FeedPage) []string {
	out := []string{}
	for _, e := range p.Entries {
		out = append(out, e.AccountID+"|"+e.ID)
	}
	return out
}

func TestFeedOrderCursorAndReplay(t *testing.T) {
	s := mustOpen(t)
	ctx := context.Background()
	ts := time.Date(2026, 6, 9, 8, 0, 0, 0, time.UTC)
	for i, id := range []string{"a", "b", "c"} {
		if _, err := s.Append(ctx, mkMsg(event.PlatformTelegram, id, "telegram:c1", "hi", ts.Add(time.Duration(i)*time.Second)), nil); err != nil {
			t.Fatal(err)
		}
	}
	// Re-appending changes nothing in the feed.
	if _, err := s.Append(ctx, mkMsg(event.PlatformTelegram, "a", "telegram:c1", "hi", ts), nil); err != nil {
		t.Fatal(err)
	}
	p, err := s.Feed(ctx, 0, 2, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Entries) != 2 || p.Entries[0].ID != "telegram:a" || p.Head != 3 || p.Next != p.Entries[1].Seq {
		t.Fatalf("page 1 = %+v", p)
	}
	if p.Entries[0].Event.Raw != nil {
		t.Fatalf("feed must not carry raw payloads")
	}
	p2, err := s.Feed(ctx, p.Next, 2, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(p2.Entries) != 1 || p2.Entries[0].ID != "telegram:c" || p2.Next != 3 {
		t.Fatalf("page 2 = %+v", p2)
	}
	// Replay from the start returns the same order.
	again, _ := s.Feed(ctx, 0, 10, nil)
	if len(again.Entries) != 3 || again.Entries[2].ID != "telegram:c" {
		t.Fatalf("replay = %v", feedIDs(again))
	}
	// Past the head: nothing, cursor stays.
	end, _ := s.Feed(ctx, 3, 10, nil)
	if len(end.Entries) != 0 || end.Next != 3 {
		t.Fatalf("end = %+v", end)
	}
}

func TestFeedScopeSkipsHiddenRows(t *testing.T) {
	s := mustOpen(t)
	ctx := context.Background()
	ts := time.Date(2026, 6, 9, 8, 0, 0, 0, time.UTC)
	mine := mkMsg(event.PlatformTelegram, "m1", "telegram:c1", "mine", ts)
	mine.AccountID = "telegram:bot"
	for i := 0; i < 5; i++ {
		other := mkMsg(event.PlatformTelegram, "o"+string(rune('0'+i)), "telegram:c2", "other", ts)
		other.AccountID = "telegram:owner"
		if _, err := s.Append(ctx, other, nil); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Append(ctx, mine, nil); err != nil {
		t.Fatal(err)
	}
	scope := &Scope{Accounts: []string{"telegram:bot"}}
	p, err := s.Feed(ctx, 0, 10, scope)
	if err != nil {
		t.Fatal(err)
	}
	if got := feedIDs(p); len(got) != 1 || got[0] != "telegram:bot|telegram:m1" || p.Next != 6 {
		t.Fatalf("scoped feed = %v next=%d", got, p.Next)
	}
	// A scope with no matching account sees nothing, but its cursor still advances.
	none, _ := s.Feed(ctx, 0, 10, &Scope{Accounts: []string{"gmail:*"}})
	if len(none.Entries) != 0 || none.Next != 6 {
		t.Fatalf("empty scope = %+v", none)
	}
	// Platform wildcard and chat exclusion.
	wild, _ := s.Feed(ctx, 0, 10, &Scope{Accounts: []string{"telegram:*"}, ExcludeChats: []string{"telegram:c2"}})
	if got := feedIDs(wild); len(got) != 1 {
		t.Fatalf("wildcard+exclude = %v", got)
	}
}

func TestEmailInTwoMailboxesIsStoredOnceAndSeenByBoth(t *testing.T) {
	s := mustOpen(t)
	ctx := context.Background()
	ts := time.Date(2026, 6, 9, 8, 0, 0, 0, time.UTC)
	first := mkMsg(event.PlatformGmail, "msgid@example.com", "gmail:a@example.com:t1", "hello", ts)
	first.ChatType, first.AccountID = event.ChatEmail, "gmail:a@example.com"
	second := first
	second.ChatID, second.AccountID = "gmail:b@example.com:t9", "gmail:b@example.com"

	if r, err := s.Append(ctx, first, nil); err != nil || !r.Inserted {
		t.Fatalf("first: %v %v", r, err)
	}
	if r, err := s.Append(ctx, second, nil); err != nil || r.Inserted {
		t.Fatalf("second must not grow the archive: %v %v", r, err)
	}
	var n int
	s.db.QueryRow(`SELECT COUNT(*) FROM messages`).Scan(&n)
	if n != 1 {
		t.Fatalf("messages = %d, want 1", n)
	}

	b := &Scope{Accounts: []string{"gmail:b@example.com"}}
	p, err := s.Feed(ctx, 0, 10, b)
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Entries) != 1 || p.Entries[0].First || p.Entries[0].Event.ChatID != "gmail:b@example.com:t9" || p.Entries[0].Event.AccountID != "gmail:b@example.com" {
		t.Fatalf("b's feed = %+v", p.Entries)
	}

	// b reads its own thread and finds the email; a's thread stays hidden from b.
	msgs, err := s.ReadScoped(ctx, "gmail:b@example.com:t9", ReadOpts{Limit: 10}, b)
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 1 || msgs[0].ChatID != "gmail:b@example.com:t9" {
		t.Fatalf("b's thread = %+v", msgs)
	}
	hidden, _ := s.ReadScoped(ctx, "gmail:a@example.com:t1", ReadOpts{Limit: 10}, b)
	if len(hidden) != 0 {
		t.Fatalf("b read a's thread: %+v", hidden)
	}
	// Scoped message filter: the stored copy is a's, shown to b as b saw it.
	all, _ := s.ReadWindow(ctx, "gmail:a@example.com:t1", ReadOpts{Limit: 10})
	shown, _ := s.ScopeMessages(ctx, all, b)
	if len(shown) != 1 || shown[0].AccountID != "gmail:b@example.com" {
		t.Fatalf("scope messages = %+v", shown)
	}
	none, _ := s.ScopeMessages(ctx, all, &Scope{Accounts: []string{"gmail:c@example.com"}})
	if len(none) != 0 {
		t.Fatalf("c saw %+v", none)
	}

	accs, _ := s.Accounts(ctx, b)
	if len(accs) != 1 || accs[0].AccountID != "gmail:b@example.com" {
		t.Fatalf("accounts = %+v", accs)
	}
	chats, _ := s.ListChatsScoped(ctx, "", time.Time{}, 10, &Scope{Accounts: []string{"gmail:a@example.com"}})
	if len(chats) != 1 || chats[0].ChatID != "gmail:a@example.com:t1" {
		t.Fatalf("a's chats = %+v", chats)
	}
	bChats, _ := s.ListChatsScoped(ctx, "", time.Time{}, 10, b)
	for _, c := range bChats {
		if c.ChatID == "gmail:a@example.com:t1" {
			t.Fatalf("b listed a's chat")
		}
	}
}

func TestFeedCursorsAndNotify(t *testing.T) {
	s := mustOpen(t)
	ctx := context.Background()
	if _, ok, err := s.FeedCursor(ctx, "bot", "main"); ok || err != nil {
		t.Fatalf("unset cursor: %v %v", ok, err)
	}
	if _, err := s.SetFeedCursor(ctx, "bot", "bad name!", 1, false); err != ErrBadCursor {
		t.Fatalf("bad name: %v", err)
	}
	ch := s.FeedChanged()
	if _, err := s.Append(ctx, mkMsg(event.PlatformTelegram, "x", "telegram:c1", "hi", time.Now()), nil); err != nil {
		t.Fatal(err)
	}
	select {
	case <-ch:
	case <-time.After(time.Second):
		t.Fatal("feed write did not notify")
	}
	if _, err := s.SetFeedCursor(ctx, "bot", "main", 1, false); err != nil {
		t.Fatal(err)
	}
	if seq, ok, _ := s.FeedCursor(ctx, "bot", "main"); !ok || seq != 1 {
		t.Fatalf("cursor = %d %v", seq, ok)
	}
	// A late acknowledgement of an earlier seq never moves it back (verification finding CursorMonotonic).
	if stored, err := s.SetFeedCursor(ctx, "bot", "main", 0, false); err != nil || stored != 1 {
		t.Fatalf("stale ack: stored %d, %v", stored, err)
	}
	if seq, _, _ := s.FeedCursor(ctx, "bot", "main"); seq != 1 {
		t.Fatalf("stale ack moved the cursor back to %d", seq)
	}
	// Rewind for replay is explicit.
	if stored, err := s.SetFeedCursor(ctx, "bot", "main", 0, true); err != nil || stored != 0 {
		t.Fatalf("replay: stored %d, %v", stored, err)
	}
	cs, _ := s.FeedCursors(ctx, "bot")
	if len(cs) != 1 || cs[0].Seq != 0 || cs[0].Lag != 1 || cs[0].OldestUnreadAt == "" {
		t.Fatalf("cursors = %+v", cs)
	}
	// Time behind: the oldest unread row's age.
	if _, err := s.db.ExecContext(ctx, `UPDATE event_feed SET at = ? WHERE seq = 1`, time.Now().Add(-2*time.Hour).UTC().Format(time.RFC3339Nano)); err != nil {
		t.Fatal(err)
	}
	cs, _ = s.FeedCursors(ctx, "bot")
	if cs[0].BehindSeconds < 7100 || cs[0].BehindSeconds > 7300 {
		t.Fatalf("behind = %d", cs[0].BehindSeconds)
	}
	// Caught up: nothing behind.
	if _, err := s.SetFeedCursor(ctx, "bot", "main", 1, false); err != nil {
		t.Fatal(err)
	}
	cs, _ = s.FeedCursors(ctx, "bot")
	if cs[0].BehindSeconds != 0 || cs[0].OldestUnreadAt != "" {
		t.Fatalf("caught up = %+v", cs[0])
	}
}

func TestPurgeRemovesFeedRows(t *testing.T) {
	s := mustOpen(t)
	ctx := context.Background()
	if _, err := s.Append(ctx, mkMsg(event.PlatformTelegram, "x", "telegram:c1", "hi", time.Now()), nil); err != nil {
		t.Fatal(err)
	}
	if _, err := s.PurgeChat(ctx, "telegram:c1"); err != nil {
		t.Fatal(err)
	}
	p, _ := s.Feed(ctx, 0, 10, nil)
	if len(p.Entries) != 0 {
		t.Fatalf("purged chat still in feed: %v", feedIDs(p))
	}
	accs, _ := s.Accounts(ctx, nil)
	if len(accs) != 0 {
		t.Fatalf("purged chat still has accounts: %+v", accs)
	}
}

func TestBackfillChatAccounts(t *testing.T) {
	s := mustOpen(t)
	ctx := context.Background()
	for i, id := range []string{"a", "b", "c"} {
		m := mkMsg(event.PlatformTelegram, id, "telegram:c"+id, "hi", time.Now().Add(time.Duration(i)))
		if _, err := s.Append(ctx, m, nil); err != nil {
			t.Fatal(err)
		}
	}
	// Simulate a database from before chat_accounts.
	s.db.Exec(`DELETE FROM chat_accounts`)
	for i := 0; i < 5; i++ {
		done, err := s.BackfillChatAccounts(ctx, 2)
		if err != nil {
			t.Fatal(err)
		}
		if done {
			break
		}
	}
	accs, _ := s.Accounts(ctx, nil)
	if len(accs) != 1 || accs[0].Chats != 3 {
		t.Fatalf("accounts after backfill = %+v", accs)
	}
}

func TestScopeValidate(t *testing.T) {
	for _, bad := range []Scope{{}, {Accounts: []string{""}}, {Accounts: []string{"tele*"}}, {Accounts: []string{":*"}}} {
		if bad.Validate() == nil {
			t.Errorf("%+v should be invalid", bad)
		}
	}
	for _, good := range []Scope{{Accounts: []string{"*"}}, {Accounts: []string{"gmail:*", "lark:ou_x"}}} {
		if err := good.Validate(); err != nil {
			t.Errorf("%+v: %v", good, err)
		}
	}
	var nilScope *Scope
	if !nilScope.Allows("x", "x:1", "x:me") {
		t.Error("nil scope must allow everything")
	}
}

func TestSharedChatSummaryShowsOnlyWhatTheScopeAdmits(t *testing.T) {
	s := mustOpen(t)
	ctx := context.Background()
	ts := time.Date(2026, 6, 9, 8, 0, 0, 0, time.UTC)
	work := mkMsg(event.PlatformTelegram, "1", "telegram:chat:-100", "seen by work", ts)
	work.AccountID = "telegram:work"
	personal := mkMsg(event.PlatformTelegram, "2", "telegram:chat:-100", "seen by personal only", ts.Add(time.Minute))
	personal.AccountID = "telegram:personal"
	for _, m := range []event.Message{work, personal} {
		if _, err := s.Append(ctx, m, nil); err != nil {
			t.Fatal(err)
		}
	}
	w := &Scope{Accounts: []string{"telegram:work"}}
	chats, err := s.ListChatsScoped(ctx, "", time.Time{}, 10, w)
	if err != nil || len(chats) != 1 {
		t.Fatalf("chats = %+v %v", chats, err)
	}
	if c := chats[0]; c.LastText != "seen by work" || !c.LastTS.Equal(ts) || c.MsgCount != 0 {
		t.Fatalf("work saw the personal account's summary: %+v", c)
	}
	if whole, _ := s.ChatWhollyInScope(ctx, "telegram:chat:-100", w); whole {
		t.Fatal("shared chat reported wholly in scope")
	}
	both := &Scope{Accounts: []string{"telegram:*"}}
	all, _ := s.ListChatsScoped(ctx, "", time.Time{}, 10, both)
	if len(all) != 1 || all[0].LastText != "seen by personal only" || all[0].MsgCount != 2 {
		t.Fatalf("full scope summary = %+v", all)
	}
}

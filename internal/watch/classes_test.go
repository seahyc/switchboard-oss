package watch

import (
	"context"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
	"github.com/seahyc/switchboard-oss/internal/store"
)

// The owner-only marking per kind of data: a spouse's lane reads the owner's
// travel from his mailbox, never his money or the rest of his mail, and
// nothing through an account the class does not re-open.
var testOwnerOnly = store.OwnerOnly{
	Accounts:   []string{"gmail:me@example.com", "openenvelope:*", "wa:*"},
	DMAccounts: []string{"*"},
	Classes: []store.DataClass{
		// Money first: a receipt for a flight is money, and stays the owner's.
		{Name: "money", Platforms: []string{"gmail"}, Match: `((.subject // "") + " " + (.text // "")) | test("(?i)debited|receipt")`},
		{Name: "logistics", Platforms: []string{"gmail"}, Match: `((.subject // "") + " " + (.text // "")) | test("(?i)e-ticket|booking")`,
			Accounts: []string{"gmail:me@example.com"}, DMAccounts: []string{"*"}, Audiences: []string{"spouse"}},
		// A chat of unknown type counts as a DM, so a class that must reach
		// one re-opens the DM exclusion too: its platforms bound it.
		{Name: "location", Platforms: []string{"openenvelope"}, Match: `true`,
			Accounts: []string{"openenvelope:*"}, DMAccounts: []string{"*"}, Audiences: []string{"spouse"}},
		{Name: "dms", Platforms: []string{"wa"}, Match: `.chat_type == "dm"`},
		{Name: "mail", Platforms: []string{"gmail"}, Match: `true`},
	},
}

func mail(id, text string, ts time.Time) event.Message {
	return event.Message{ID: "gmail:" + id, Platform: "gmail", AccountID: "gmail:me@example.com", ChatID: "gmail:me@example.com:t-" + id,
		ChatType: event.ChatEmail, Kind: event.KindText, Text: text, TS: ts, Sender: event.Sender{Email: "a@example.com"}}
}

func spouseScope(t *testing.T, o store.OwnerOnly, audiences ...string) *store.Scope {
	t.Helper()
	hidden, err := o.For(audiences)
	if err != nil {
		t.Fatal(err)
	}
	sc := store.Scope{Accounts: []string{"*"}}.Hidden(hidden)
	sc.Reopen = o.Reopens(audiences)
	return &sc
}

func feedIDs(t *testing.T, st *store.Store, sc *store.Scope) map[string]bool {
	t.Helper()
	p, err := st.Feed(context.Background(), 0, 100, sc)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]bool{}
	for _, e := range p.Entries {
		out[e.ID] = true
	}
	return out
}

func classifiedStore(t *testing.T, o store.OwnerOnly) *store.Store {
	t.Helper()
	st, err := store.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	fn, platforms, err := CompileClasses(o.Classes)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.SetClassifier(context.Background(), store.ClassesHash(o.Classes), platforms, fn); err != nil {
		t.Fatal(err)
	}
	return st
}

func TestDataClassesReopenOnlyTheirClassToTheirAudience(t *testing.T) {
	if err := testOwnerOnly.Validate(); err != nil {
		t.Fatal(err)
	}
	st := classifiedStore(t, testOwnerOnly)
	ctx := context.Background()
	ts := time.Date(2026, 12, 11, 8, 0, 0, 0, time.UTC)
	msgs := []event.Message{
		mail("ticket", "Your e-ticket for SIN-PKX on 16 Dec", ts),
		mail("paid", "Receipt: your card was debited for your e-ticket", ts.Add(time.Minute)),
		mail("note", "Dinner on Friday?", ts.Add(2*time.Minute)),
		{ID: "openenvelope:loc1", Platform: "openenvelope", AccountID: "openenvelope:me", ChatID: "openenvelope:loc", Kind: event.KindText, Text: "at home", TS: ts},
		{ID: "wa:dm1", Platform: "wa", AccountID: "wa:1", ChatID: "wa:dm", ChatType: event.ChatDM, Kind: event.KindText, Text: "my e-ticket", TS: ts},
	}
	for _, m := range msgs {
		if _, err := st.Append(ctx, m, nil); err != nil {
			t.Fatal(err)
		}
	}
	for id, want := range map[string]string{"gmail:ticket": "logistics", "gmail:paid": "money", "gmail:note": "mail", "openenvelope:loc1": "location", "wa:dm1": "dms"} {
		if got := st.EventClass(ctx, id); got != want {
			t.Fatalf("%s: class %q, want %q", id, got, want)
		}
	}

	spouse := spouseScope(t, testOwnerOnly, "spouse")
	got := feedIDs(t, st, spouse)
	if len(got) != 2 || !got["gmail:ticket"] || !got["openenvelope:loc1"] {
		t.Fatalf("spouse feed = %v, want the e-ticket and the location only", got)
	}
	// The same through the per-event checks.
	shown, err := st.ScopeMessages(ctx, msgs, spouse)
	if err != nil || len(shown) != 2 {
		t.Fatalf("scope messages = %d %v", len(shown), err)
	}
	for id, want := range map[string]bool{"gmail:ticket": true, "gmail:paid": false, "gmail:note": false, "wa:dm1": false} {
		if ok, _ := st.EventInScope(ctx, id, spouse); ok != want {
			t.Fatalf("event in scope %s = %v", id, ok)
		}
	}
	// A chat is read whole, so a class never opens one.
	if ok, _ := st.ChatInScope(ctx, "gmail:me@example.com:t-ticket", spouse); ok {
		t.Fatal("a class must not open the chat")
	}
	// Without the audience, the marking stays whole.
	if got := feedIDs(t, st, spouseScope(t, testOwnerOnly)); len(got) != 0 {
		t.Fatalf("no audience feed = %v", got)
	}
	// A class re-opens only its accounts: the same e-ticket through another
	// owner-only mailbox stays hidden.
	narrow := testOwnerOnly
	narrow.Accounts = append(append([]string{}, testOwnerOnly.Accounts...), "gmail:other@example.com")
	other := mail("ticket2", "Your e-ticket for SIN-HKG", ts)
	other.AccountID, other.ChatID = "gmail:other@example.com", "gmail:other@example.com:t"
	if _, err := st.Append(ctx, other, nil); err != nil {
		t.Fatal(err)
	}
	if got := feedIDs(t, st, spouseScope(t, narrow, "spouse")); got["gmail:ticket2"] {
		t.Fatal("a class opened an account it does not name")
	}
}

func TestDataClassesBackfillAndFailClosed(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	ts := time.Date(2026, 12, 11, 8, 0, 0, 0, time.UTC)
	// Stored before any class existed.
	if _, err := st.Append(ctx, mail("old", "Booking confirmed: hotel 20-22 Dec", ts), nil); err != nil {
		t.Fatal(err)
	}
	o := testOwnerOnly
	fn, platforms, err := CompileClasses(o.Classes)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.SetClassifier(ctx, store.ClassesHash(o.Classes), platforms, fn); err != nil {
		t.Fatal(err)
	}
	spouse := spouseScope(t, o, "spouse")
	if got := feedIDs(t, st, spouse); len(got) != 0 {
		t.Fatalf("unclassified events must stay hidden: %v", got)
	}
	if n, err := st.BackfillClasses(ctx, 10); err != nil || n != 1 {
		t.Fatalf("backfill = %d %v", n, err)
	}
	if got := feedIDs(t, st, spouse); !got["gmail:old"] {
		t.Fatalf("after backfill = %v", got)
	}
	// A rule that fails on an event takes it, so it cannot fall through to a
	// shared class after it.
	broken := o
	broken.Classes = append([]store.DataClass{{Name: "broken", Platforms: []string{"gmail"}, Match: `.text | error("no")`}}, o.Classes...)
	fn, platforms, _ = CompileClasses(broken.Classes)
	if err := st.SetClassifier(ctx, store.ClassesHash(broken.Classes), platforms, fn); err != nil {
		t.Fatal(err)
	}
	if st.EventClass(ctx, "gmail:old") != "" {
		t.Fatal("new rules must clear the old classes")
	}
	if _, err := st.BackfillClasses(ctx, 10); err != nil {
		t.Fatal(err)
	}
	if c := st.EventClass(ctx, "gmail:old"); c != ClassFailed {
		t.Fatalf("class = %q", c)
	}
	if got := feedIDs(t, st, spouseScope(t, broken, "spouse")); len(got) != 0 {
		t.Fatalf("a failed rule re-opened %v", got)
	}
	// Same rules again: nothing to redo.
	if err := st.SetClassifier(ctx, store.ClassesHash(broken.Classes), platforms, fn); err != nil {
		t.Fatal(err)
	}
	if n, _ := st.BackfillClasses(ctx, 10); n != 0 || st.EventClass(ctx, "gmail:old") != ClassFailed {
		t.Fatalf("unchanged rules reclassified %d", n)
	}
}

func TestDataClassesValidation(t *testing.T) {
	for name, o := range map[string]store.OwnerOnly{
		"account outside the marking": {Accounts: []string{"gmail:me@example.com"}, Classes: []store.DataClass{
			{Name: "x", Platforms: []string{"gmail"}, Match: "true", Accounts: []string{"gmail:*"}, Audiences: []string{"spouse"}}}},
		"no platforms": {Accounts: []string{"gmail:me@example.com"}, Classes: []store.DataClass{
			{Name: "x", Match: "true"}}},
		"audience with nothing to open": {Accounts: []string{"gmail:me@example.com"}, Classes: []store.DataClass{
			{Name: "x", Platforms: []string{"gmail"}, Match: "true", Audiences: []string{"spouse"}}}},
		"duplicate": {Classes: []store.DataClass{{Name: "x", Platforms: []string{"gmail"}, Match: "true"}, {Name: "x", Platforms: []string{"gmail"}, Match: "true"}}},
	} {
		if err := o.Validate(); err == nil {
			t.Fatalf("%s: accepted", name)
		}
	}
	if _, _, err := CompileClasses([]store.DataClass{{Name: "x", Platforms: []string{"gmail"}, Match: "input"}}); err == nil {
		t.Fatal("a match that is not allowed compiled")
	}
	if _, err := testOwnerOnly.For([]string{"spouse"}); err != nil {
		t.Fatalf("an audience named only by a class is known: %v", err)
	}
}

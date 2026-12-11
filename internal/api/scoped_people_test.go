package api

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
	"github.com/seahyc/switchboard-oss/internal/store"
)

func TestScopedGrepAndMentions(t *testing.T) {
	f := scopedFixture(t)
	ctx := context.Background()
	for _, m := range []event.Message{
		{Platform: "telegram", AccountID: "telegram:owner", ChatID: "telegram:family", ChatType: event.ChatGroup, Text: "@owner dinner", Mentions: []string{"owner"}},
		{Platform: "gmail", AccountID: "gmail:owner@example.com", ChatID: "gmail:owner@example.com:t9", ChatType: event.ChatEmail, Text: "owner only", Mentions: []string{"owner"}},
	} {
		m.TS, m.Kind, m.Source = time.Date(2026, 6, 9, 9, 0, 0, 0, time.UTC), event.KindText, event.SourceLive
		m.SetID(m.Text)
		if _, err := f.st.Append(ctx, m, map[string]bool{"owner": true}); err != nil {
			t.Fatal(err)
		}
	}
	_, body := f.do(http.MethodGet, "/grep?pattern=quarterly", "work-token", "")
	if !strings.Contains(body, "quarterly plan shared") || strings.Contains(body, "private") || strings.Contains(body, "dinner") || strings.Contains(body, "owner@example.com") {
		t.Fatalf("work grep = %s", body)
	}
	_, body = f.do(http.MethodGet, "/grep?pattern=quarterly", "home-token", "")
	if !strings.Contains(body, "quarterly plan dinner") || strings.Contains(body, "secret") || strings.Contains(body, "gmail") {
		t.Fatalf("home grep = %s", body)
	}
	_, body = f.do(http.MethodGet, "/mentions", "home-token", "")
	if !strings.Contains(body, "@owner dinner") || strings.Contains(body, "owner only") {
		t.Fatalf("home mentions = %s", body)
	}
	_, body = f.do(http.MethodGet, "/mentions", "work-token", "")
	if strings.Contains(body, "owner") {
		t.Fatalf("work mentions = %s", body)
	}
	// The read credential is unscoped.
	_, body = f.do(http.MethodGet, "/mentions", "reader", "")
	if !strings.Contains(body, "owner only") {
		t.Fatalf("reader mentions = %s", body)
	}
}

func TestScopedMedia(t *testing.T) {
	f := scopedFixture(t)
	ctx := context.Background()
	if _, err := f.st.EnqueueMedia(ctx, []store.MediaItem{
		{ID: "m-private", EventID: "gmail:private@x", ChatID: "gmail:owner@example.com:t2", Platform: "gmail", Type: "document"},
		{ID: "m-shared", EventID: "gmail:shared@x", ChatID: "gmail:owner@example.com:t1", Platform: "gmail", Type: "document"},
	}); err != nil {
		t.Fatal(err)
	}
	for path, want := range map[string]int{
		"/media/m-private": 404, "/media/m-private/meta": 404, "/media/unknown": 404,
		"/media/m-shared": 200, "/media/m-shared/meta": 200,
	} {
		if code, body := f.do(http.MethodGet, path, "work-token", ""); code != want {
			t.Errorf("work GET %s = %d %s, want %d", path, code, body, want)
		}
	}
	if code, _ := f.do(http.MethodGet, "/media/m-shared", "home-token", ""); code != 404 {
		t.Errorf("home reached the work bot's media: %d", code)
	}
	if code, _ := f.do(http.MethodGet, "/media/m-private", "reader", ""); code != 200 {
		t.Errorf("reader media = %d", code)
	}
}

func TestScopedPeopleResolve(t *testing.T) {
	f := scopedFixture(t)
	ctx := context.Background()
	add := func(id, account, chat, sender string, mentions []string) {
		m := event.Message{Platform: strings.SplitN(account, ":", 2)[0], AccountID: account, ChatID: chat, ChatType: event.ChatGroup,
			Sender: event.Sender{PlatformUserID: sender}, Mentions: mentions,
			TS: time.Now().UTC(), Kind: event.KindText, Text: id, Source: event.SourceLive}
		m.SetID(id)
		if _, err := f.st.Append(ctx, m, nil); err != nil {
			t.Fatal(err)
		}
	}
	add("a1", "telegram:owner", "telegram:family", "tg-alice", nil)
	add("a2", "gmail:owner@example.com", "gmail:owner@example.com:t3", "alice@example.com", nil)
	add("b1", "gmail:bot@example.com", "gmail:bot@example.com:t8", "carol@example.com", []string{"bob@example.com"})
	f.be.resolved = []PersonCard{
		{CanonicalID: "alice", Name: "Alice", Source: "graph", Platforms: []string{"telegram", "gmail"},
			Identities: []CardIdentity{{Platform: "telegram", UserID: "tg-alice"}, {Platform: "gmail", UserID: "alice@example.com"}},
			Emails:     []string{"alice@example.com"}, Phones: []string{"+6500000000"},
			RecentChats: []ChatRef{{ChatID: "telegram:family"}, {ChatID: "gmail:owner@example.com:t3"}}},
		{CanonicalID: "bob", Name: "Bob", Source: "graph", Identities: []CardIdentity{{Platform: "gmail", UserID: "bob@example.com"}}},
		{CanonicalID: "dir", Name: "Dana", Source: "lark", OpenIDs: []string{"ou_dana"}},
	}
	resolve := func(token string) ResolveResult {
		code, body := f.do(http.MethodGet, "/people/resolve?q=x", token, "")
		if code != 200 {
			t.Fatalf("%s resolve = %d %s", token, code, body)
		}
		var r ResolveResult
		json.Unmarshal([]byte(body), &r)
		return r
	}
	names := func(r ResolveResult) string {
		var n []string
		for _, h := range r.Hits {
			n = append(n, h.Name)
		}
		return strings.Join(n, ",")
	}
	// home (Telegram) sees Alice through Telegram only: no email, phone or Gmail chat.
	home := resolve("home-token")
	if names(home) != "Alice" {
		t.Fatalf("home hits = %s", names(home))
	}
	a := home.Hits[0]
	if len(a.Identities) != 1 || a.Identities[0].Platform != "telegram" || len(a.Emails) != 0 || len(a.Phones) != 0 ||
		len(a.RecentChats) != 1 || a.RecentChats[0].ChatID != "telegram:family" {
		t.Fatalf("home alice = %+v", a)
	}
	// work sees Bob (mentioned in its mailbox) and the Lark directory (it holds a Lark account), not Alice.
	if got := names(resolve("work-token")); got != "Bob,Dana" {
		t.Fatalf("work hits = %s", got)
	}
	// The read credential sees everything.
	if got := names(resolve("reader")); got != "Alice,Bob,Dana" {
		t.Fatalf("reader hits = %s", got)
	}
}

func TestScopedCardHidesWhatOtherAccountsSaw(t *testing.T) {
	f := scopedFixture(t)
	ctx := context.Background()
	for _, m := range []event.Message{
		{AccountID: "lark:bot", ChatID: "lark:oc_shared", Sender: event.Sender{PlatformUserID: "ou_erin"}, Text: "work hello"},
		{AccountID: "lark:owner", ChatID: "lark:oc_shared", Sender: event.Sender{PlatformUserID: "ou_erin"}, Text: "owner-only reply"},
		{AccountID: "lark:bot", ChatID: "lark:oc_bot", Sender: event.Sender{PlatformUserID: "ou_erin"}, Text: "bot dm"},
	} {
		m.Platform, m.ChatType, m.TS, m.Kind, m.Source = "lark", event.ChatGroup, time.Now().UTC(), event.KindText, event.SourceLive
		m.SetID(m.Text)
		if _, err := f.st.Append(ctx, m, nil); err != nil {
			t.Fatal(err)
		}
	}
	f.be.resolved = []PersonCard{{CanonicalID: "erin", Name: "Erin", Source: "graph",
		Identities:    []CardIdentity{{Platform: "lark", UserID: "ou_erin"}},
		SalienceScore: 0.9, SalienceTier: "inner", LastInteraction: 1700000000,
		RecentChats: []ChatRef{{ChatID: "lark:oc_shared", LastTS: 1700000000, Snippet: "owner-only reply"},
			{ChatID: "lark:oc_bot", LastTS: 1700000000, Snippet: "bot dm"}}}}
	code, body := f.do(http.MethodGet, "/people/resolve?q=erin", "work-token", "")
	if code != 200 {
		t.Fatalf("resolve = %d %s", code, body)
	}
	if strings.Contains(body, "owner-only") || strings.Contains(body, "inner") {
		t.Fatalf("work saw what the owner's account saw: %s", body)
	}
	var r ResolveResult
	json.Unmarshal([]byte(body), &r)
	if len(r.Hits) != 1 || len(r.Hits[0].RecentChats) != 2 || r.Hits[0].RecentChats[1].Snippet != "bot dm" ||
		r.Hits[0].SalienceScore != 0 || r.Hits[0].LastInteraction != 0 {
		t.Fatalf("work card = %+v", r.Hits)
	}
	_, body = f.do(http.MethodGet, "/chats", "work-token", "")
	if strings.Contains(body, "owner-only") || !strings.Contains(body, "work hello") {
		t.Fatalf("work chats = %s", body)
	}
}

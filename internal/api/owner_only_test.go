package api

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
	"github.com/seahyc/switchboard-oss/internal/store"
	"github.com/seahyc/switchboard-oss/internal/watch"
)

// The owner's location feed, personal mailbox and DMs are owner-only: a
// credential that is not the owner's never sees them through any scoped read,
// even with every account in its scope.
func ownerOnlyFixture(t *testing.T) *feedServer {
	t.Helper()
	return ownerOnlyFixtureWith(t, fmt.Sprintf(`{
	  "owner_only": {"accounts": ["openenvelope:*", "gmail:owner@example.com"], "dm_accounts": ["*"]},
	  "subscribers": [
	    {"name": "owner-bot", "owner": true, "token_sha256": %q, "scope": {"accounts": ["*"]}},
	    {"name": "guest-lane", "watch": false, "token_sha256": %q, "scope": {"accounts": ["*"]}}
	  ]}`, hashOf("owner-token"), hashOf("guest-token")))
}

// ownerOnlyFixtureWith: the same events, with this subscribers file.
func ownerOnlyFixtureWith(t *testing.T, file string) *feedServer {
	t.Helper()
	subs, err := ParseSubscribers([]byte(file))
	if err != nil {
		t.Fatal(err)
	}
	f := newFeedServer(t, Policy{AdminToken: "admin", ReadToken: "reader", Subscribers: subs})
	ctx := context.Background()
	add := func(platform, id, account, chat, chatType, text string) {
		m := event.Message{Platform: platform, AccountID: account, ChatID: chat, ChatType: chatType,
			TS: time.Date(2026, 6, 9, 8, 0, 0, 0, time.UTC), Kind: event.KindText, Text: text, Source: event.SourceLive}
		m.SetID(id)
		if _, err := f.st.Append(ctx, m, nil); err != nil {
			t.Fatal(err)
		}
	}
	add("openenvelope", "loc1", "openenvelope:owner", "openenvelope:owner:location", event.ChatGroup, "zebra arrived at the clinic")
	add("gmail", "p1@x", "gmail:owner@example.com", "gmail:owner@example.com:t1", event.ChatEmail, "zebra personal bank statement")
	add("telegram", "u1:1", "telegram:owner", "telegram:dm-sis", event.ChatDM, "zebra see you at home")
	add("whatsapp", "w1", "whatsapp:owner", "whatsapp:dm-friend", event.ChatDM, "zebra dinner tonight")
	add("telegram", "u1:2", "telegram:owner", "telegram:team", event.ChatGroup, "zebra team standup")
	add("whatsapp", "w2", "whatsapp:owner", "whatsapp:untyped", "", "zebra untyped chat whisper")
	add("gmail", "b1@x", "gmail:bot@example.com", "gmail:bot@example.com:t9", event.ChatEmail, "zebra bot mailbox")
	return f
}

var ownerOnlyTexts = []string{"clinic", "bank statement", "see you at home", "dinner tonight", "untyped chat whisper"}

func TestOwnerOnlyIsHiddenFromEveryNonOwnerRead(t *testing.T) {
	f := ownerOnlyFixture(t)
	leak := func(where, body string) {
		t.Helper()
		for _, s := range ownerOnlyTexts {
			if strings.Contains(body, s) {
				t.Fatalf("%s leaks %q: %s", where, s, body)
			}
		}
	}
	_, body := f.do(http.MethodGet, "/search?q=zebra", "guest-token", "")
	leak("search", body)
	if !strings.Contains(body, "team standup") || !strings.Contains(body, "bot mailbox") {
		t.Fatalf("guest search lost what it may see: %s", body)
	}
	_, body = f.do(http.MethodGet, "/grep?pattern=zebra", "guest-token", "")
	leak("grep", body)
	p := f.page("/feed?after=0", "guest-token")
	for _, e := range p.Entries {
		leak("feed", e.Event.Text)
	}
	if len(p.Entries) != 2 || p.Next != p.Head {
		t.Fatalf("guest feed = %d entries, next %d head %d", len(p.Entries), p.Next, p.Head)
	}
	_, body = f.do(http.MethodGet, "/chats", "guest-token", "")
	leak("chats", body)
	if strings.Contains(body, "openenvelope") || strings.Contains(body, "dm-sis") || strings.Contains(body, "owner@example.com") {
		t.Fatalf("guest chats = %s", body)
	}
	for _, chat := range []string{"openenvelope:owner:location", "gmail:owner@example.com:t1", "telegram:dm-sis", "whatsapp:dm-friend"} {
		_, body = f.do(http.MethodGet, "/read?chat_id="+chat, "guest-token", "")
		leak("read "+chat, body)
	}
	for _, id := range []string{"openenvelope:loc1", "gmail:p1@x", "telegram:u1:1", "whatsapp:w1"} {
		if code, body := f.do(http.MethodGet, "/message?id="+id, "guest-token", ""); code != http.StatusNotFound {
			t.Fatalf("guest message %s = %d %s", id, code, body)
		}
	}
	_, body = f.do(http.MethodGet, "/accounts", "guest-token", "")
	if strings.Contains(body, "openenvelope") || strings.Contains(body, "owner@example.com") {
		t.Fatalf("guest accounts = %s", body)
	}
	// The guest is told that owner-only data is hidden, not which accounts.
	_, body = f.do(http.MethodGet, "/capabilities", "guest-token", "")
	if !strings.Contains(body, `"owner_only_hidden":true`) || strings.Contains(body, "openenvelope") || strings.Contains(body, "owner@example.com") {
		t.Fatalf("guest capabilities = %s", body)
	}

	// A lane credential neither edits watchers nor gets a model budget.
	if code, _ := f.do(http.MethodGet, "/watchers", "guest-token", ""); code != http.StatusForbidden {
		t.Fatalf("guest lane reached the watch endpoints: %d", code)
	}
	subs, _ := ParseSubscribers([]byte(fmt.Sprintf(`{"subscribers": [{"name": "lane", "watch": false, "token_sha256": %q, "scope": {"accounts": ["*"]}}]}`, hashOf("x"))))
	if _, ok := WatchGrants(subs)["lane"]; ok {
		t.Fatal("a watch:false credential must have no broker grant")
	}

	// The owner's credential and the read credential see everything.
	for _, tok := range []string{"owner-token", "reader"} {
		_, body = f.do(http.MethodGet, "/search?q=zebra", tok, "")
		for _, s := range ownerOnlyTexts {
			if !strings.Contains(body, s) {
				t.Fatalf("%s lost %q: %s", tok, s, body)
			}
		}
	}
}

func TestOwnerOnlyPatternsAreChecked(t *testing.T) {
	bad := fmt.Sprintf(`{"owner_only": {"accounts": ["open*envelope"]}, "subscribers": [{"name": "x", "token_sha256": %q, "scope": {"accounts": ["*"]}}]}`, hashOf("t"))
	if _, err := ParseSubscribers([]byte(bad)); err == nil {
		t.Fatal("a bad owner_only pattern must be refused")
	}
}

// An audience opens exactly its grant: the spouse lane reads the owner's
// personal mailbox, never the location feed or a DM; the owner-only marking
// still holds for every other non-owner credential.
func TestOwnerOnlyAudienceReadsItsGrantOnly(t *testing.T) {
	file := fmt.Sprintf(`{
	  "owner_only": {"accounts": ["openenvelope:*", "gmail:owner@example.com"], "dm_accounts": ["*"],
	                 "audiences": {"spouse": {"accounts": ["gmail:owner@example.com"]}}},
	  "subscribers": [
	    {"name": "spouse-lane", "watch": false, "audiences": ["spouse"], "token_sha256": %q, "scope": {"accounts": ["gmail:owner@example.com", "telegram:owner"]}},
	    {"name": "guest-lane", "watch": false, "token_sha256": %q, "scope": {"accounts": ["*"]}}
	  ]}`, hashOf("spouse-token"), hashOf("guest-token"))
	f := ownerOnlyFixtureWith(t, file)
	_, body := f.do(http.MethodGet, "/search?q=zebra", "spouse-token", "")
	if !strings.Contains(body, "bank statement") {
		t.Fatalf("spouse lost the granted mailbox: %s", body)
	}
	for _, s := range []string{"clinic", "see you at home", "dinner tonight", "bot mailbox"} {
		if strings.Contains(body, s) {
			t.Fatalf("spouse search leaks %q: %s", s, body)
		}
	}
	if !strings.Contains(body, "team standup") {
		t.Fatalf("spouse lost an in-scope group: %s", body)
	}
	_, body = f.do(http.MethodGet, "/capabilities", "spouse-token", "")
	if !strings.Contains(body, `"audiences":["spouse"]`) || !strings.Contains(body, `"owner_only_hidden":true`) {
		t.Fatalf("spouse capabilities = %s", body)
	}
	_, body = f.do(http.MethodGet, "/search?q=zebra", "guest-token", "")
	if strings.Contains(body, "bank statement") {
		t.Fatalf("a credential without the audience reads its grant: %s", body)
	}
}

func TestAudiencesAreChecked(t *testing.T) {
	for _, file := range []string{
		// an audience the file does not define
		fmt.Sprintf(`{"owner_only": {"accounts": ["gmail:a"]}, "subscribers": [{"name": "x", "audiences": ["spouse"], "token_sha256": %q, "scope": {"accounts": ["*"]}}]}`, hashOf("t")),
		// on the owner's credential: meaningless, so refused
		fmt.Sprintf(`{"owner_only": {"accounts": ["gmail:a"], "audiences": {"spouse": {"accounts": ["gmail:a"]}}}, "subscribers": [{"name": "x", "owner": true, "audiences": ["spouse"], "token_sha256": %q, "scope": {"accounts": ["*"]}}]}`, hashOf("t")),
		// a grant wider than the marking
		fmt.Sprintf(`{"owner_only": {"accounts": ["gmail:a"], "audiences": {"spouse": {"accounts": ["*"]}}}, "subscribers": [{"name": "x", "token_sha256": %q, "scope": {"accounts": ["*"]}}]}`, hashOf("t")),
	} {
		if _, err := ParseSubscribers([]byte(file)); err == nil {
			t.Fatalf("must be refused: %s", file)
		}
	}
}

// A class opens one kind of the owner's data to an audience: the spouse's
// lane reads his location (and bookings), not his bank statement, though both
// come through owner-only accounts; every scoped read agrees.
func TestOwnerOnlyClassReadsItsClassOnly(t *testing.T) {
	file := fmt.Sprintf(`{
	  "owner_only": {"accounts": ["openenvelope:*", "gmail:owner@example.com"], "dm_accounts": ["*"],
	    "classes": [
	      {"name": "money", "platforms": ["gmail"], "match": "(.subject + \" \" + .text) | test(\"(?i)bank|statement\")"},
	      {"name": "whereabouts", "platforms": ["openenvelope"], "match": "true",
	       "accounts": ["openenvelope:*"], "dm_accounts": ["*"], "audiences": ["spouse"]}
	    ]},
	  "subscribers": [
	    {"name": "spouse-lane", "watch": false, "audiences": ["spouse"], "token_sha256": %q, "scope": {"accounts": ["*"]}},
	    {"name": "guest-lane", "watch": false, "token_sha256": %q, "scope": {"accounts": ["*"]}}
	  ]}`, hashOf("spouse-token"), hashOf("guest-token"))
	sf, err := ParseSubscribersFile([]byte(file))
	if err != nil {
		t.Fatal(err)
	}
	if r := sf.Subscribers[0].Scope.Reopen; len(r) != 1 || r[0].Class != "whereabouts" {
		t.Fatalf("spouse re-opens %+v", r)
	}
	f := ownerOnlyFixtureWith(t, file)
	ctx := context.Background()
	fn, platforms, err := watch.CompileClasses(sf.OwnerOnly.Classes)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.st.SetClassifier(ctx, store.ClassesHash(sf.OwnerOnly.Classes), platforms, fn); err != nil {
		t.Fatal(err)
	}
	if _, err := f.st.BackfillClasses(ctx, 100); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"/search?q=zebra", "/feed?after=0"} {
		_, body := f.do(http.MethodGet, path, "spouse-token", "")
		if !strings.Contains(body, "clinic") {
			t.Fatalf("spouse %s lost the location: %s", path, body)
		}
		for _, s := range []string{"bank statement", "see you at home", "dinner tonight", "untyped chat whisper"} {
			if strings.Contains(body, s) {
				t.Fatalf("spouse %s leaks %q: %s", path, s, body)
			}
		}
		_, body = f.do(http.MethodGet, path, "guest-token", "")
		if strings.Contains(body, "clinic") {
			t.Fatalf("a credential without the audience reads the class: %s", body)
		}
	}
	if code, _ := f.do(http.MethodGet, "/message?id=openenvelope:loc1", "spouse-token", ""); code != http.StatusOK {
		t.Fatalf("spouse /message = %d", code)
	}
	if code, _ := f.do(http.MethodGet, "/message?id=gmail:p1@x", "spouse-token", ""); code != http.StatusNotFound {
		t.Fatalf("spouse read the statement: %d", code)
	}
	// A chat is read whole: a class never opens one.
	if _, body := f.do(http.MethodGet, "/read?chat_id=openenvelope:owner:location", "reader", ""); !strings.Contains(body, "clinic") {
		t.Fatalf("control: the reader reads the chat: %s", body)
	}
	if _, body := f.do(http.MethodGet, "/read?chat_id=openenvelope:owner:location", "spouse-token", ""); strings.Contains(body, "clinic") {
		t.Fatalf("a class opened a chat: %s", body)
	}
}

func TestOwnerOnlyClassesAreChecked(t *testing.T) {
	for _, oo := range []string{
		// a match that is not jq
		`{"accounts": ["gmail:a"], "classes": [{"name": "x", "platforms": ["gmail"], "match": "(("}]}`,
		// a class re-opening beyond the marking
		`{"accounts": ["gmail:a"], "classes": [{"name": "x", "platforms": ["gmail"], "match": "true", "accounts": ["gmail:*"], "audiences": ["s"]}]}`,
	} {
		file := fmt.Sprintf(`{"owner_only": %s, "subscribers": [{"name": "x", "token_sha256": %q, "scope": {"accounts": ["*"]}}]}`, oo, hashOf("t"))
		if _, err := ParseSubscribers([]byte(file)); err == nil {
			t.Fatalf("must be refused: %s", oo)
		}
	}
}

// A cursor nothing reads any more is retired by the administrator only; then
// it no longer counts as lag.
func TestRetireFeedCursor(t *testing.T) {
	f := ownerOnlyFixture(t)
	if code, body := f.do(http.MethodPost, "/feed/ack", "guest-token", `{"cursor": "inbox", "seq": 1}`); code != http.StatusOK {
		t.Fatalf("ack = %d %s", code, body)
	}
	for _, tok := range []string{"guest-token", "owner-token", "reader"} {
		if code, _ := f.do(http.MethodDelete, "/feed/cursors?subscriber=guest-lane&name=inbox", tok, ""); code != http.StatusForbidden {
			t.Fatalf("%s retired a cursor: %d", tok, code)
		}
	}
	if code, body := f.do(http.MethodDelete, "/feed/cursors?subscriber=guest-lane&name=inbox", "admin", ""); code != http.StatusOK {
		t.Fatalf("admin delete = %d %s", code, body)
	}
	if _, body := f.do(http.MethodGet, "/feed/cursors?subscriber=guest-lane", "admin", ""); strings.Contains(body, `"inbox"`) {
		t.Fatalf("cursor still listed: %s", body)
	}
	if code, _ := f.do(http.MethodDelete, "/feed/cursors?subscriber=guest-lane&name=inbox", "admin", ""); code != http.StatusNotFound {
		t.Fatalf("second delete = %d", code)
	}
}

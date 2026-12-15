package api

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
	"github.com/seahyc/switchboard-oss/internal/store"
)

func hashOf(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

func TestParseSubscribers(t *testing.T) {
	good := `{"subscribers":[{"name":"work-bot","token_sha256":"` + hashOf("x") + `","scope":{"accounts":["gmail:*"]}}]}`
	subs, err := ParseSubscribers([]byte(good))
	if err != nil || len(subs) != 1 || subs[0].Scope.Accounts[0] != "gmail:*" {
		t.Fatalf("good = %+v %v", subs, err)
	}
	for name, bad := range map[string]string{
		"reserved name": `{"subscribers":[{"name":"admin","token_sha256":"` + hashOf("x") + `","scope":{"accounts":["*"]}}]}`,
		"bad hash":      `{"subscribers":[{"name":"a","token_sha256":"abc","scope":{"accounts":["*"]}}]}`,
		"no accounts":   `{"subscribers":[{"name":"a","token_sha256":"` + hashOf("x") + `","scope":{}}]}`,
		"unknown field": `{"subscribers":[{"name":"a","token":"x","token_sha256":"` + hashOf("x") + `","scope":{"accounts":["*"]}}]}`,
		"duplicate":     `{"subscribers":[{"name":"a","token_sha256":"` + hashOf("x") + `","scope":{"accounts":["*"]}},{"name":"b","token_sha256":"` + hashOf("x") + `","scope":{"accounts":["*"]}}]}`,
		"bad wildcard":  `{"subscribers":[{"name":"a","token_sha256":"` + hashOf("x") + `","scope":{"accounts":["gm*"]}}]}`,
	} {
		if _, err := ParseSubscribers([]byte(bad)); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

// Two bots share one daemon: "work" may see only its own mailbox and Lark bot,
// "home" only Telegram. Neither sees the owner's other accounts or the other bot's.
func scopedFixture(t *testing.T) *feedServer {
	t.Helper()
	f := newFeedServer(t, Policy{AdminToken: "admin", ReadToken: "reader", Subscribers: []Subscriber{
		{Name: "work", TokenSHA256: hashOf("work-token"), Scope: store.Scope{Accounts: []string{"gmail:bot@example.com", "lark:bot"}}},
		{Name: "home", TokenSHA256: hashOf("home-token"), Scope: store.Scope{Accounts: []string{"telegram:*"}, ExcludeChats: []string{"telegram:private"}}},
	}})
	ctx := context.Background()
	add := func(platform, id, account, chat, chatType, text string) {
		m := event.Message{Platform: platform, AccountID: account, ChatID: chat, ChatType: chatType,
			TS: time.Date(2026, 6, 9, 8, 0, 0, 0, time.UTC), Kind: event.KindText, Text: text, Source: event.SourceLive}
		m.SetID(id)
		if _, err := f.st.Append(ctx, m, nil); err != nil {
			t.Fatal(err)
		}
	}
	add("gmail", "shared@x", "gmail:owner@example.com", "gmail:owner@example.com:t1", event.ChatEmail, "quarterly plan shared")
	add("gmail", "shared@x", "gmail:bot@example.com", "gmail:bot@example.com:t7", event.ChatEmail, "quarterly plan shared")
	add("gmail", "private@x", "gmail:owner@example.com", "gmail:owner@example.com:t2", event.ChatEmail, "quarterly plan private")
	add("telegram", "u1:1", "telegram:owner", "telegram:family", event.ChatGroup, "quarterly plan dinner")
	add("telegram", "u1:2", "telegram:owner", "telegram:private", event.ChatDM, "quarterly plan secret")
	add("lark", "om_1", "lark:owner", "lark:oc_team", event.ChatGroup, "quarterly plan lark")
	return f
}

func TestScopedCredentialReachesOnlyScopedEndpoints(t *testing.T) {
	f := scopedFixture(t)
	code, body := f.do(http.MethodGet, "/capabilities", "work-token", "")
	if code != 200 || !strings.Contains(body, `"role":"scoped"`) || !strings.Contains(body, `"subscriber":"work"`) {
		t.Fatalf("capabilities = %d %s", code, body)
	}
	for _, path := range []string{"/people/core_network", "/media/1/other", "/coverage", "/social/activity", "/accounts/lark:bot/inbox", "/auth/status"} {
		if code, _ := f.do(http.MethodGet, path, "work-token", ""); code != http.StatusForbidden {
			t.Errorf("GET %s = %d, want 403", path, code)
		}
	}
	for _, path := range []string{"/query-sql", "/send", "/accounts/lark:bot/send", "/backfill", "/people/merge"} {
		if code, _ := f.do(http.MethodPost, path, "work-token", `{}`); code != http.StatusForbidden {
			t.Errorf("POST %s = %d, want 403", path, code)
		}
	}
	if code, _ := f.do(http.MethodGet, "/feed?after=0", "wrong-token", ""); code != http.StatusUnauthorized {
		t.Errorf("unknown credential = %d", code)
	}
}

func TestScopedReadsSeeOnlyTheirAccounts(t *testing.T) {
	f := scopedFixture(t)

	// Feed: work sees the shared email as its own mailbox saw it, nothing else.
	p := f.page("/feed?after=0", "work-token")
	if len(p.Entries) != 1 || p.Entries[0].Event.ChatID != "gmail:bot@example.com:t7" || p.Entries[0].Event.AccountID != "gmail:bot@example.com" {
		t.Fatalf("work feed = %+v", p.Entries)
	}
	if p.Next != p.Head {
		t.Fatalf("work cursor must advance past hidden rows: %+v", p)
	}
	home := f.page("/feed?after=0", "home-token")
	if len(home.Entries) != 1 || home.Entries[0].Event.ChatID != "telegram:family" {
		t.Fatalf("home feed = %+v", home.Entries)
	}

	// Chats.
	_, body := f.do(http.MethodGet, "/chats", "work-token", "")
	if strings.Contains(body, "owner@example.com") || strings.Contains(body, "telegram:") || strings.Contains(body, "oc_team") {
		t.Fatalf("work chats leak: %s", body)
	}
	_, body = f.do(http.MethodGet, "/chats", "home-token", "")
	if !strings.Contains(body, "telegram:family") || strings.Contains(body, "telegram:private") || strings.Contains(body, "gmail") {
		t.Fatalf("home chats = %s", body)
	}

	// Read: own thread yes, the owner's threads and excluded chats no.
	_, body = f.do(http.MethodGet, "/read?chat_id=gmail:bot@example.com:t7", "work-token", "")
	if !strings.Contains(body, "quarterly plan shared") || strings.Contains(body, "owner@example.com") {
		t.Fatalf("work read own = %s", body)
	}
	for tok, chat := range map[string]string{"work-token": "gmail:owner@example.com:t2", "home-token": "telegram:private"} {
		_, body = f.do(http.MethodGet, "/read?chat_id="+chat, tok, "")
		if strings.Contains(body, "quarterly") {
			t.Fatalf("%s read %s: %s", tok, chat, body)
		}
	}

	// Message: out of scope is 404, in scope is shown through the subscriber's account.
	if code, _ := f.do(http.MethodGet, "/message?id=gmail:private@x", "work-token", ""); code != 404 {
		t.Fatalf("work got the owner's private email: %d", code)
	}
	code, body := f.do(http.MethodGet, "/message?id=gmail:shared@x", "work-token", "")
	if code != 200 || !strings.Contains(body, "gmail:bot@example.com:t7") {
		t.Fatalf("work shared message = %d %s", code, body)
	}

	// Search.
	_, body = f.do(http.MethodGet, "/search?q=quarterly", "work-token", "")
	var hits []map[string]any
	json.Unmarshal([]byte(body), &hits)
	if len(hits) != 1 || !strings.Contains(body, "quarterly plan shared") {
		t.Fatalf("work search = %s", body)
	}
	_, body = f.do(http.MethodGet, "/search?q=quarterly", "home-token", "")
	if !strings.Contains(body, "dinner") || strings.Contains(body, "secret") || strings.Contains(body, "lark") || strings.Contains(body, "gmail") {
		t.Fatalf("home search = %s", body)
	}
	// The unscoped read credential still sees everything.
	_, body = f.do(http.MethodGet, "/search?q=quarterly", "reader", "")
	if !strings.Contains(body, "secret") {
		t.Fatalf("reader search lost results: %s", body)
	}

	// Accounts and cursors are the subscriber's own.
	_, body = f.do(http.MethodGet, "/accounts", "work-token", "")
	if strings.Contains(body, "owner") {
		t.Fatalf("work accounts = %s", body)
	}
	if code, _ := f.do(http.MethodPost, "/feed/ack", "work-token", `{"cursor":"main","seq":1}`); code != 200 {
		t.Fatalf("work ack = %d", code)
	}
	_, body = f.do(http.MethodGet, "/feed/cursors?subscriber=home", "work-token", "")
	if !strings.Contains(body, `"subscriber":"work"`) || strings.Contains(body, `"subscriber":"home"`) {
		t.Fatalf("work cursors = %s", body)
	}
}

func TestScopedLiveStreamFilters(t *testing.T) {
	f := scopedFixture(t)
	// The live stream applies the scope per event.
	req, _ := http.NewRequest(http.MethodGet, f.url+"/events", nil)
	req.Header.Set("Authorization", "Bearer home-token")
	req.Host = "127.0.0.1"
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req = req.WithContext(ctx)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("events = %d", resp.StatusCode)
	}
	srvHub := f.hub
	go func() {
		time.Sleep(100 * time.Millisecond)
		srvHub.OnIngest(event.Message{ID: "gmail:x", Platform: "gmail", AccountID: "gmail:owner@example.com", ChatID: "gmail:owner@example.com:t9"})
		srvHub.OnIngest(event.Message{ID: "telegram:y", Platform: "telegram", AccountID: "telegram:owner", ChatID: "telegram:family"})
	}()
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		line := sc.Text()
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		if !strings.Contains(line, "telegram:y") {
			t.Fatalf("home received an out-of-scope event: %s", line)
		}
		return
	}
	t.Fatal("no event received")
}

func TestNamedReaderReadsAsTheReadCredential(t *testing.T) {
	no := false
	all := store.Scope{Accounts: []string{"*"}}
	f := newFeedServer(t, Policy{AdminToken: "admin", ReadToken: "reader", Subscribers: []Subscriber{
		{Name: "bot-read", TokenSHA256: hashOf("bot-read-token"), Owner: true, Watch: &no, Reader: true, Scope: all},
	}})
	code, body := f.do(http.MethodGet, "/capabilities", "bot-read-token", "")
	if code != 200 || !strings.Contains(body, `"role":"read"`) || !strings.Contains(body, `"subscriber":"bot-read"`) {
		t.Fatalf("capabilities = %d %s", code, body)
	}
	// Every read answers as it does for the read credential, query-sql included.
	for _, req := range [][2]string{{http.MethodGet, "/chats"}, {http.MethodGet, "/coverage"}, {http.MethodGet, "/people/core_network"},
		{http.MethodGet, "/search?q=plan"}, {http.MethodPost, "/query-sql"}} {
		want, _ := f.do(req[0], req[1], "reader", `{"sql":"select 1"}`)
		if got, _ := f.do(req[0], req[1], "bot-read-token", `{"sql":"select 1"}`); got != want || got == http.StatusForbidden || got == http.StatusUnauthorized {
			t.Errorf("%s %s = %d, read credential %d", req[0], req[1], got, want)
		}
	}
	// It never acts, and a bot account's endpoints are not its.
	for _, path := range []string{"/send", "/react", "/backfill", "/accounts/lark:bot/send", "/watch/watchers"} {
		if code, _ := f.do(http.MethodPost, path, "bot-read-token", `{}`); code != http.StatusForbidden {
			t.Errorf("POST %s = %d, want 403", path, code)
		}
	}
	if code, _ := f.do(http.MethodGet, "/auth/status", "bot-read-token", ""); code != http.StatusForbidden {
		t.Errorf("GET /auth/status = %d, want 403", code)
	}
	if code, _ := f.do(http.MethodGet, "/accounts/lark:bot/inbox", "bot-read-token", ""); code == http.StatusOK {
		t.Errorf("GET a bot account's inbox = %d", code)
	}
}

func TestParseReaderSubscribers(t *testing.T) {
	h := hashOf("r")
	good := `{"subscribers":[{"name":"bot-read","owner":true,"reader":true,"watch":false,"token_sha256":"` + h + `","scope":{"accounts":["*"]}}]}`
	if subs, err := ParseSubscribers([]byte(good)); err != nil || !subs[0].Reader {
		t.Fatalf("good = %+v %v", subs, err)
	}
	for name, bad := range map[string]string{
		"not the owner's": `{"subscribers":[{"name":"r","reader":true,"watch":false,"token_sha256":"` + h + `","scope":{"accounts":["*"]}}]}`,
		"narrow scope":    `{"subscribers":[{"name":"r","owner":true,"reader":true,"watch":false,"token_sha256":"` + h + `","scope":{"accounts":["gmail:*"]}}]}`,
		"excludes":        `{"subscribers":[{"name":"r","owner":true,"reader":true,"watch":false,"token_sha256":"` + h + `","scope":{"accounts":["*"],"exclude_chats":["x:y"]}}]}`,
		"watches":         `{"subscribers":[{"name":"r","owner":true,"reader":true,"token_sha256":"` + h + `","scope":{"accounts":["*"]}}]}`,
		"sends":           `{"subscribers":[{"name":"r","owner":true,"reader":true,"watch":false,"send_as":["lark:ou_1"],"token_sha256":"` + h + `","scope":{"accounts":["*"]}}]}`,
	} {
		if _, err := ParseSubscribers([]byte(bad)); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

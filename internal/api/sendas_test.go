package api

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/store"
)

type sendAsBackend struct {
	*fakeBackend
	sentAs []string
}

func (b *sendAsBackend) SendAs(_ context.Context, account string, _ connectors.BotSendRequest) (connectors.BotSent, error) {
	b.sentAs = append(b.sentAs, account)
	return connectors.BotSent{SentID: "lark:om_1", Format: "markdown"}, nil
}
func (b *sendAsBackend) EditAs(context.Context, string, connectors.BotEditRequest) error { return nil }
func (b *sendAsBackend) ReactAs(_ context.Context, account, _, _, _ string) error {
	b.sentAs = append(b.sentAs, account)
	return nil
}
func (b *sendAsBackend) SendFileAs(context.Context, string, connectors.BotFileRequest) (connectors.BotSent, error) {
	return connectors.BotSent{}, nil
}

// A scoped caller sends only as the accounts its send_as lists.
func TestSendAsNeedsSendAs(t *testing.T) {
	st, err := store.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	be := &sendAsBackend{fakeBackend: &fakeBackend{st: st}}
	h := SecureHandler(NewServer(be, NewHub()).Handler(), Policy{AdminToken: "admin", ReadToken: "reader",
		Subscribers: []Subscriber{
			{Name: "chris", TokenSHA256: hashOf("chris"), Scope: store.Scope{Accounts: []string{"lark:*"}}, SendAs: []string{"lark:ou_bot"}},
			{Name: "mamba", TokenSHA256: hashOf("mamba"), Scope: store.Scope{Accounts: []string{"telegram:*"}}},
		}})
	srv := httptest.NewServer(h)
	defer srv.Close()
	do := func(path, token string) int {
		req, _ := http.NewRequest(http.MethodPost, srv.URL+path, strings.NewReader(`{"chat_id":"lark:oc_1","text":"hi","message_id":"lark:om_1","emoji":"OK"}`))
		req.Host = "127.0.0.1"
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		return resp.StatusCode
	}
	for _, c := range []struct {
		path, token string
		want        int
	}{
		{"/accounts/lark:ou_bot/send", "chris", 200},
		{"/accounts/lark:ou_bot/react", "chris", 200},
		{"/accounts/lark:ou_me/doc?url=x&chat=lark:oc_1", "chris", 403}, // not in send_as
		{"/accounts/lark:ou_me/send", "chris", 403},                     // not in send_as
		{"/accounts/lark:ou_bot/send", "mamba", 403},                    // no send_as
		{"/accounts/lark:ou_bot/send", "reader", 403},
		{"/accounts/lark:ou_bot/send", "bot", 401}, // no bot credential any more
		{"/accounts/lark:ou_bot/send", "admin", 200},
		{"/accounts/lark:ou_bot/delete", "chris", 403},
		{"/send", "chris", 403}, // a subscriber never sends as the user
	} {
		if got := do(c.path, c.token); got != c.want {
			t.Errorf("%s as %s: %d, want %d", c.path, c.token, got, c.want)
		}
	}
	if len(be.sentAs) != 3 {
		t.Fatalf("sends reached the backend: %v", be.sentAs)
	}
	if _, err := ParseSubscribers([]byte(`{"subscribers":[{"name":"a","token_sha256":"` + hashOf("x") + `","scope":{"accounts":["*"]},"send_as":["lark:*"]}]}`)); err == nil {
		t.Fatal("a wildcard send_as was accepted")
	}
}

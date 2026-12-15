package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/api"
	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/event"
	"github.com/seahyc/switchboard-oss/internal/store"
)

func requestDaemon(t *testing.T, req BotRequests) (*Daemon, *itemBotConnector) {
	t.Helper()
	d, err := New(Config{DBPath: ":memory:", BotAllow: []string{"lark:ou_me", "lark:ou_colleague"}, BotGroupWindow: 24 * time.Hour, BotRequests: req})
	if err != nil {
		t.Fatal(err)
	}
	fc := newItemBot()
	d.Register(fc)
	return d, fc
}

func mention(id, chat, sender string) connectors.BotInboxItem {
	return connectors.BotInboxItem{ID: id, Platform: event.PlatformLark, ChatID: chat, ChatType: event.ChatGroup, ThreadID: "omt_" + id, SenderID: sender, SenderName: "Someone", ChatName: "Team", Text: "check a table"}
}

func ack(id, chat string) connectors.BotSendRequest {
	return connectors.BotSendRequest{ChatID: chat, Text: "Got your request; it is in the queue for review.", ReplyTo: id, InThread: true, AckFor: id}
}

func TestBotRequestsOffByDefault(t *testing.T) {
	d, fc := requestDaemon(t, BotRequests{})
	ctx := context.Background()
	fileItem(t, d, fc, mention("lark:om_s1", "lark:oc_team", "ou_stranger"))
	res, err := d.InboxAs(ctx, botAccount, fromStart, 10)
	if err != nil || len(res.Items) != 0 {
		t.Fatalf("without -bot-request-window a stranger's mention stays hidden: %+v err=%v", res, err)
	}
	if _, err := d.SendAs(ctx, botAccount, ack("lark:om_s1", "lark:oc_team")); !errors.Is(err, connectors.ErrBotNotAllowed) {
		t.Fatalf("no acknowledgement without requests: %v", err)
	}
	if _, err := d.DecideAs(ctx, botAccount, "lark:om_s1", store.BotRequestApproved, api.BotDecisionProof{}); !errors.Is(err, connectors.ErrBotNotAllowed) {
		t.Fatalf("no decision without requests: %v", err)
	}
	if len(fc.sent) != 0 {
		t.Fatalf("nothing sent: %+v", fc.sent)
	}
}

func TestBotRequestsInTheInbox(t *testing.T) {
	d, fc := requestDaemon(t, BotRequests{Window: 2 * time.Hour})
	ctx := context.Background()
	fileItem(t, d, fc, mention("lark:om_c1", "lark:oc_team", "ou_colleague"))
	fileItem(t, d, fc, mention("lark:om_s1", "lark:oc_team", "ou_stranger"))
	fileItem(t, d, fc, connectors.BotInboxItem{ID: "lark:om_s2", Platform: event.PlatformLark, ChatID: "lark:oc_dm", ChatType: event.ChatDM, SenderID: "ou_stranger", Text: "hi"})
	res, err := d.InboxAs(ctx, botAccount, fromStart, 10)
	if err != nil || len(res.Items) != 3 {
		t.Fatalf("inbox: %+v err=%v", res, err)
	}
	classes := map[string]string{}
	for _, e := range res.Items {
		var item connectors.BotInboxItem
		if err := json.Unmarshal(e.Item, &item); err != nil {
			t.Fatal(err)
		}
		classes[item.ID] = e.Class
	}
	want := map[string]string{"lark:om_c1": "", "lark:om_s1": store.ClassNeedsApproval, "lark:om_s2": store.ClassNeedsApproval}
	for id, c := range want {
		if classes[id] != c {
			t.Fatalf("class of %s = %q, want %q", id, classes[id], c)
		}
	}
	// The colleague is served as before.
	if _, err := d.SendAs(ctx, botAccount, connectors.BotSendRequest{ChatID: "lark:oc_team", Text: "answer", ReplyTo: "lark:om_c1", InThread: true}); err != nil {
		t.Fatalf("colleague answered directly: %v", err)
	}
}

func TestBotRequestAcknowledgedOnce(t *testing.T) {
	d, fc := requestDaemon(t, BotRequests{Window: 2 * time.Hour})
	ctx := context.Background()
	fileItem(t, d, fc, mention("lark:om_s1", "lark:oc_other", "ou_stranger"))
	fileItem(t, d, fc, mention("lark:om_c1", "lark:oc_team", "ou_colleague"))

	bad := []connectors.BotSendRequest{
		{ChatID: "lark:oc_other", Text: "hi", ReplyTo: "lark:om_other", AckFor: "lark:om_s1"},                  // not a reply to it
		{ChatID: "lark:oc_elsewhere", Text: "hi", ReplyTo: "lark:om_s1", AckFor: "lark:om_s1"},                 // another chat
		{ChatID: "lark:oc_other", Text: "hi", ReplyTo: "lark:om_s1", AckFor: "lark:om_s1", Card: true},         // a card
		{ChatID: "lark:oc_other", Text: strings.Repeat("a", 600), ReplyTo: "lark:om_s1", AckFor: "lark:om_s1"}, // an answer
		ack("lark:om_c1", "lark:oc_other"),      // a colleague's message is no request
		ack("lark:om_unknown", "lark:oc_other"), // nothing filed
	}
	for i, req := range bad {
		if _, err := d.SendAs(ctx, botAccount, req); !errors.Is(err, connectors.ErrBotNotAllowed) {
			t.Fatalf("bad ack %d: %v", i, err)
		}
	}
	if _, err := d.SendAs(ctx, botAccount, ack("lark:om_s1", "lark:oc_other")); err != nil {
		t.Fatalf("first ack: %v", err)
	}
	if _, err := d.SendAs(ctx, botAccount, ack("lark:om_s1", "lark:oc_other")); !errors.Is(err, connectors.ErrBotRateLimited) {
		t.Fatalf("second ack: %v", err)
	}
	// Before a decision nothing else reaches the chat.
	if _, err := d.SendAs(ctx, botAccount, connectors.BotSendRequest{ChatID: "lark:oc_other", Text: "the answer", ReplyTo: "lark:om_s1", InThread: true}); !errors.Is(err, connectors.ErrBotNotAllowed) {
		t.Fatalf("answer before approval: %v", err)
	}
	if err := d.ReactAs(ctx, botAccount, "", "lark:om_s1", "Get"); !errors.Is(err, connectors.ErrBotNotAllowed) {
		t.Fatalf("react before approval: %v", err)
	}
	if len(fc.sent) != 1 {
		t.Fatalf("only the ack was sent: %+v", fc.sent)
	}
}

func TestBotRequestAckCaps(t *testing.T) {
	d, fc := requestDaemon(t, BotRequests{Window: time.Hour, PerChat: 2, PerDay: 3})
	ctx := context.Background()
	for _, id := range []string{"a1", "a2", "a3", "b1", "b2"} {
		chat := "lark:oc_a"
		if id[0] == 'b' {
			chat = "lark:oc_b"
		}
		fileItem(t, d, fc, mention("lark:om_"+id, chat, "ou_s_"+id))
	}
	steps := []struct {
		id, chat string
		ok       bool
	}{
		{"a1", "lark:oc_a", true},
		{"a2", "lark:oc_a", true},
		{"a3", "lark:oc_a", false}, // per chat
		{"b1", "lark:oc_b", true},
		{"b2", "lark:oc_b", false}, // per day
	}
	for _, s := range steps {
		_, err := d.SendAs(ctx, botAccount, ack("lark:om_"+s.id, s.chat))
		if s.ok != (err == nil) || (!s.ok && !errors.Is(err, connectors.ErrBotRateLimited)) {
			t.Fatalf("ack %s: %v", s.id, err)
		}
	}
}

func TestBotRequestApproved(t *testing.T) {
	d, fc := requestDaemon(t, BotRequests{Window: 2 * time.Hour})
	ctx := context.Background()
	fileItem(t, d, fc, mention("lark:om_s1", "lark:oc_other", "ou_stranger"))
	fileItem(t, d, fc, mention("lark:om_s2", "lark:oc_other", "ou_stranger"))
	until, err := d.DecideAs(ctx, botAccount, "lark:om_s1", store.BotRequestApproved, api.BotDecisionProof{})
	if err != nil || time.Until(until) < time.Hour {
		t.Fatalf("approve: until=%v err=%v", until, err)
	}
	if _, err := d.DecideAs(ctx, botAccount, "lark:om_s1", store.BotRequestRejected, api.BotDecisionProof{}); !errors.Is(err, connectors.ErrBotNotAllowed) {
		t.Fatalf("a decision is made once: %v", err)
	}
	if _, err := d.SendAs(ctx, botAccount, connectors.BotSendRequest{ChatID: "lark:oc_other", Text: "the answer", ReplyTo: "lark:om_s1", InThread: true}); err != nil {
		t.Fatalf("answer the approved request: %v", err)
	}
	if _, err := d.SendFileAs(ctx, botAccount, connectors.BotFileRequest{ChatID: "lark:oc_other", ReplyTo: "lark:om_s1", InThread: true, Name: "a.csv", Data: []byte("a")}); err != nil {
		t.Fatalf("file to the approved request: %v", err)
	}
	if err := d.ReactAs(ctx, botAccount, "", "lark:om_s1", "Get"); err != nil {
		t.Fatalf("react in its chat: %v", err)
	}
	// Only that request: not the chat at large, nor another request there.
	for _, req := range []connectors.BotSendRequest{
		{ChatID: "lark:oc_other", Text: "x"},
		{ChatID: "lark:oc_other", Text: "x", ReplyTo: "lark:om_s2"},
		{ChatID: "lark:oc_elsewhere", Text: "x", ReplyTo: "lark:om_s1"},
	} {
		if _, err := d.SendAs(ctx, botAccount, req); !errors.Is(err, connectors.ErrBotNotAllowed) {
			t.Fatalf("send %+v: %v", req, err)
		}
	}
	if _, err := d.SendAs(ctx, botAccount, ack("lark:om_s1", "lark:oc_other")); !errors.Is(err, connectors.ErrBotNotAllowed) {
		t.Fatalf("no ack after approval: %v", err)
	}
}

func TestBotRequestApprovalExpires(t *testing.T) {
	d, fc := requestDaemon(t, BotRequests{Window: 2 * time.Hour})
	ctx := context.Background()
	fileItem(t, d, fc, mention("lark:om_s1", "lark:oc_other", "ou_stranger"))
	past := time.Now().Add(-3 * time.Hour)
	if err := d.store.DecideBotRequest(ctx, event.PlatformLark, "lark:om_s1", "lark:oc_other", store.BotRequestApproved, past, past.Add(2*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if _, err := d.SendAs(ctx, botAccount, connectors.BotSendRequest{ChatID: "lark:oc_other", Text: "late", ReplyTo: "lark:om_s1"}); !errors.Is(err, connectors.ErrBotNotAllowed) {
		t.Fatalf("an approval past its window lets nothing through: %v", err)
	}
	if err := d.ReactAs(ctx, botAccount, "", "lark:om_s1", "Get"); !errors.Is(err, connectors.ErrBotNotAllowed) {
		t.Fatalf("react after the window: %v", err)
	}
}

func TestBotRequestRejectedClosesOnce(t *testing.T) {
	d, fc := requestDaemon(t, BotRequests{Window: 2 * time.Hour})
	ctx := context.Background()
	fileItem(t, d, fc, mention("lark:om_s1", "lark:oc_other", "ou_stranger"))
	if _, err := d.SendAs(ctx, botAccount, ack("lark:om_s1", "lark:oc_other")); err != nil {
		t.Fatal(err)
	}
	if until, err := d.DecideAs(ctx, botAccount, "lark:om_s1", store.BotRequestRejected, api.BotDecisionProof{}); err != nil || !until.IsZero() {
		t.Fatalf("reject: %v %v", until, err)
	}
	if _, err := d.SendAs(ctx, botAccount, connectors.BotSendRequest{ChatID: "lark:oc_other", Text: "answer anyway", ReplyTo: "lark:om_s1"}); !errors.Is(err, connectors.ErrBotNotAllowed) {
		t.Fatalf("no answer after a rejection: %v", err)
	}
	if _, err := d.SendAs(ctx, botAccount, ack("lark:om_s1", "lark:oc_other")); err != nil {
		t.Fatalf("one closing note: %v", err)
	}
	if _, err := d.SendAs(ctx, botAccount, ack("lark:om_s1", "lark:oc_other")); !errors.Is(err, connectors.ErrBotNotAllowed) {
		t.Fatalf("a second closing note: %v", err)
	}
	if _, err := d.DecideAs(ctx, botAccount, "lark:om_s1", store.BotRequestApproved, api.BotDecisionProof{}); !errors.Is(err, connectors.ErrBotNotAllowed) {
		t.Fatalf("approve after reject: %v", err)
	}
	if len(fc.sent) != 2 {
		t.Fatalf("the ack and the closing note: %+v", fc.sent)
	}
}

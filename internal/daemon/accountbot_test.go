package daemon

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/api"
	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/event"
	"github.com/seahyc/switchboard-oss/internal/store"
)

func accountBotDaemon(t *testing.T) (*Daemon, *viewBotConnector) {
	t.Helper()
	d, err := New(Config{DBPath: ":memory:", BotAllow: []string{"lark:ou_ann"}, BotGroupWindow: time.Hour,
		BotRequests: BotRequests{Window: 2 * time.Hour}})
	if err != nil {
		t.Fatal(err)
	}
	fc := &viewBotConnector{fakeBotConnector{fakeConnector: fakeConnector{name: event.PlatformLark}}}
	d.Register(fc)
	return d, fc
}

// The bot account's inbox is its feed filtered to what addresses the bot, with
// the same seqs as the old /bot/inbox view, so a reader's cursor carries over.
func TestInboxAsTheBotAccount(t *testing.T) {
	d, _ := accountBotDaemon(t)
	ctx := context.Background()
	ingestLark(t, d, "om_old", "lark:ou_bot", event.ChatDM, "ou_ann", "before")
	start, err := d.InboxAs(ctx, "lark:ou_bot", -1, 10)
	if err != nil || len(start.Items) != 0 || start.LastSeq < botViewBase {
		t.Fatalf("start = %+v, %v", start, err)
	}
	old, _ := d.BotInbox(ctx, event.PlatformLark, -1, 1)
	if old.LastSeq != start.LastSeq {
		t.Fatalf("seqs differ from /bot/inbox: %d vs %d", old.LastSeq, start.LastSeq)
	}
	ingestLark(t, d, "om_dm", "lark:ou_bot", event.ChatDM, "ou_ann", "hello")
	ingestLark(t, d, "om_chat", "lark:ou_bot", event.ChatGroup, "ou_ann", "chatter")
	ingestLark(t, d, "om_new", "lark:ou_bot", event.ChatDM, "ou_zed", "who are you")
	res, err := d.InboxAs(ctx, "lark:ou_bot", start.LastSeq, 10)
	if err != nil {
		t.Fatal(err)
	}
	got := itemIDs(t, res.Items)
	if len(got) != 2 || got[0] != "lark:om_dm/" || got[1] != "lark:om_new/"+store.ClassNeedsApproval {
		t.Fatalf("items = %v", got)
	}
	// A cursor below the view's base is not this inbox's: refused, never read against an old table.
	if _, err := d.InboxAs(ctx, "lark:ou_bot", 5, 10); !errors.Is(err, connectors.ErrBotNotAllowed) {
		t.Fatalf("old cursor: %v", err)
	}
	// The user's own account has no inbox: it is never sent or read as.
	if _, err := d.InboxAs(ctx, "lark:ou_me", -1, 10); err == nil {
		t.Fatal("the user's account read as a bot")
	}
	if id, err := d.IdentityAs(ctx, "lark:ou_bot"); err != nil || id.ID == "" {
		t.Fatalf("identity = %+v, %v", id, err)
	}
}

// Approve-to-serve from the archive alone: a stranger's message the bot account
// sighted is a request; it is acknowledged once, decided once, and an approval
// opens replies to it (and only it) for the window.
func TestRequestsAsTheBotAccount(t *testing.T) {
	d, fc := accountBotDaemon(t)
	ctx := context.Background()
	ingestLark(t, d, "om_s1", "lark:ou_bot", event.ChatDM, "ou_zed", "please check")
	ingestLark(t, d, "om_s2", "lark:ou_bot", event.ChatDM, "ou_zed", "and this")
	ingestLark(t, d, "om_u1", "lark:ou_me", event.ChatDM, "ou_zed", "to the user")
	ackReq := connectors.BotSendRequest{ChatID: "lark:oc_dm", Text: "Got it; it waits for review.", ReplyTo: "lark:om_s1", AckFor: "lark:om_s1"}

	// Not yet decided: the chat is closed, one acknowledgement is allowed.
	if _, err := d.SendAs(ctx, "lark:ou_bot", connectors.BotSendRequest{ChatID: "lark:oc_dm", Text: "x", ReplyTo: "lark:om_s1"}); !errors.Is(err, connectors.ErrBotNotAllowed) {
		t.Fatalf("reply before approval: %v", err)
	}
	if _, err := d.SendAs(ctx, "lark:ou_bot", ackReq); err != nil {
		t.Fatalf("ack: %v", err)
	}
	if _, err := d.SendAs(ctx, "lark:ou_bot", ackReq); !errors.Is(err, connectors.ErrBotRateLimited) {
		t.Fatalf("second ack: %v", err)
	}
	// A message only the user's account saw is no request of the bot's.
	if _, err := d.DecideAs(ctx, "lark:ou_bot", "lark:om_u1", store.BotRequestApproved, api.BotDecisionProof{}); !errors.Is(err, connectors.ErrBotNotAllowed) {
		t.Fatalf("user's message: %v", err)
	}
	until, err := d.DecideAs(ctx, "lark:ou_bot", "lark:om_s1", store.BotRequestApproved, api.BotDecisionProof{})
	if err != nil || time.Until(until) < time.Hour {
		t.Fatalf("approve: %v %v", until, err)
	}
	if _, err := d.DecideAs(ctx, "lark:ou_bot", "lark:om_s1", store.BotRequestRejected, api.BotDecisionProof{}); !errors.Is(err, connectors.ErrBotNotAllowed) {
		t.Fatalf("decided twice: %v", err)
	}
	if _, err := d.SendAs(ctx, "lark:ou_bot", connectors.BotSendRequest{ChatID: "lark:oc_dm", Text: "the answer", ReplyTo: "lark:om_s1"}); err != nil {
		t.Fatalf("answer the approved request: %v", err)
	}
	for _, req := range []connectors.BotSendRequest{
		{ChatID: "lark:oc_dm", Text: "x"},
		{ChatID: "lark:oc_dm", Text: "x", ReplyTo: "lark:om_s2"},
		{ChatID: "lark:oc_group", Text: "x", ReplyTo: "lark:om_s1"}, // a reply lands in its message's chat
	} {
		if _, err := d.SendAs(ctx, "lark:ou_bot", req); !errors.Is(err, connectors.ErrBotNotAllowed) {
			t.Fatalf("send %+v: %v", req, err)
		}
	}
	if err := d.ReactAs(ctx, "lark:ou_bot", "", "lark:om_s1", "OK"); err != nil {
		t.Fatalf("react in the approved request's chat: %v", err)
	}
	if n := len(fc.sent); n != 2 {
		t.Fatalf("sent %d messages, want the ack and the answer", n)
	}
	// Someone the bot serves needs no approval.
	ingestLark(t, d, "om_a1", "lark:ou_bot", event.ChatDM, "ou_ann", "hi")
	if _, err := d.DecideAs(ctx, "lark:ou_bot", "lark:om_a1", store.BotRequestApproved, api.BotDecisionProof{}); !errors.Is(err, connectors.ErrBotNotAllowed) {
		t.Fatalf("served sender: %v", err)
	}
}

// Without -bot-request-window a bot account takes no requests.
func TestRequestsAsTheBotAccountOff(t *testing.T) {
	d, err := New(Config{DBPath: ":memory:", BotAllow: []string{"lark:ou_ann"}})
	if err != nil {
		t.Fatal(err)
	}
	d.Register(&viewBotConnector{fakeBotConnector{fakeConnector: fakeConnector{name: event.PlatformLark}}})
	ctx := context.Background()
	ingestLark(t, d, "om_s1", "lark:ou_bot", event.ChatDM, "ou_zed", "please")
	if _, err := d.DecideAs(ctx, "lark:ou_bot", "lark:om_s1", store.BotRequestApproved, api.BotDecisionProof{}); !errors.Is(err, connectors.ErrBotNotAllowed) {
		t.Fatalf("decide without requests: %v", err)
	}
	if _, err := d.SendAs(ctx, "lark:ou_bot", connectors.BotSendRequest{ChatID: "lark:oc_dm", Text: "x", ReplyTo: "lark:om_s1", AckFor: "lark:om_s1"}); !errors.Is(err, connectors.ErrBotNotAllowed) {
		t.Fatalf("ack without requests: %v", err)
	}
}

type taskBot struct {
	viewBotConnector
	got []connectors.BotTaskRequest
	ask func(string) bool
}

func (b *taskBot) BotTask(_ context.Context, req connectors.BotTaskRequest, mayAsk func(string) bool) (connectors.BotTaskResult, error) {
	b.got, b.ask = append(b.got, req), mayAsk
	return connectors.BotTaskResult{}, nil
}

// A write on a task goes to the bot account's instance, with the people the bot
// serves deciding whose tasks it takes.
func TestTaskAsTheBotAccount(t *testing.T) {
	d, err := New(Config{DBPath: ":memory:", BotAllow: []string{"lark:ou_ann"}})
	if err != nil {
		t.Fatal(err)
	}
	b := &taskBot{viewBotConnector: viewBotConnector{fakeBotConnector{fakeConnector: fakeConnector{name: event.PlatformLark}}}}
	d.Register(b)
	ctx := context.Background()
	if _, err := d.TaskAs(ctx, "lark:ou_bot", connectors.BotTaskRequest{TaskGUID: "g1", Op: "comment", Text: "on it"}); err != nil {
		t.Fatal(err)
	}
	if len(b.got) != 1 || b.got[0].Platform != event.PlatformLark || b.ask == nil || !b.ask("ou_ann") || b.ask("ou_zed") {
		t.Fatalf("task write = %+v", b.got)
	}
	if _, err := d.TaskAs(ctx, "lark:ou_bot", connectors.BotTaskRequest{Platform: "telegram", TaskGUID: "g1", Op: "comment"}); !errors.Is(err, connectors.ErrBotNotAllowed) {
		t.Fatalf("other platform: %v", err)
	}
	if _, err := d.TaskAs(ctx, "lark:ou_me", connectors.BotTaskRequest{TaskGUID: "g1", Op: "comment"}); err == nil {
		t.Fatal("the user's account wrote a task")
	}
}

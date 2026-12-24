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

const convBot = "lark:ou_bot"

// say files a message in the group as account saw it.
func say(t *testing.T, d *Daemon, id, account, sender, text, replyTo, thread string) {
	t.Helper()
	m := event.Message{Platform: event.PlatformLark, AccountID: account, ChatID: "lark:oc_group", ChatType: event.ChatGroup,
		Sender: event.Sender{PlatformUserID: sender}, TS: time.Now(), Kind: event.KindText, Text: text, ThreadID: thread,
		Source: event.SourceLive, Raw: json.RawMessage(`{}`)}
	if replyTo != "" {
		m.ReplyTo = "lark:" + replyTo
	}
	m.SetID(id)
	if _, err := d.pipe.Ingest(context.Background(), m); err != nil {
		t.Fatal(err)
	}
}

func hold(t *testing.T, d *Daemon, root, session string) store.ConversationHold {
	t.Helper()
	if root != "" {
		root = "lark:" + root
	}
	got, err := d.ConversationHold(context.Background(), store.ConversationHold{Account: convBot, ChatID: "lark:oc_group", RootID: root,
		Target: "desk", Session: session, Topic: "the report", Approval: json.RawMessage(`{"text":"yes"}`), AnswerSeconds: 900}, "",
		time.Now().Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	return got.Hold
}

func wakesOf(t *testing.T, d *Daemon) []api.ConversationWake {
	t.Helper()
	if err := d.routeConversations(context.Background(), time.Now()); err != nil {
		t.Fatal(err)
	}
	page, err := d.store.Wakes(context.Background(), "desk", 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	var out []api.ConversationWake
	for _, w := range page.Wakes {
		var c api.ConversationWake
		if err := json.Unmarshal(w.Event, &c); err != nil {
			t.Fatal(err)
		}
		out = append(out, c)
	}
	return out
}

func route(t *testing.T, d *Daemon, id string) api.ConversationRoute {
	t.Helper()
	r, err := d.ConversationRoute(context.Background(), convBot, "lark:"+id)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// A held thread's replies go to the holder once each; the rest of the chat,
// the bot's own messages and what the bot account never saw do not.
func TestHeldThreadGoesToItsHolder(t *testing.T) {
	d, _ := accountBotDaemon(t)
	say(t, d, "om_root", "lark:ou_me", "ou_bot", "the report is ready", "", "")
	hold(t, d, "om_root", "s1")
	say(t, d, "om_a", convBot, "ou_ann", "which week?", "om_root", "omt_1")
	say(t, d, "om_b", convBot, "ou_ann", "and a second thing", "om_a", "omt_1") // in the thread, not a reply to its root
	say(t, d, "om_c", convBot, "ou_ann", "lunch?", "", "")
	say(t, d, "om_d", convBot, "ou_bot", "last week", "om_root", "omt_1")
	say(t, d, "om_e", "lark:ou_me", "ou_cat", "only the user saw this", "om_root", "omt_1")
	got := wakesOf(t, d)
	if len(got) != 2 || got[0].Message.ID != "lark:om_a" || got[1].Message.ID != "lark:om_b" {
		t.Fatalf("wakes = %+v", got)
	}
	if got[0].Kind != api.ConversationWakeKind || got[0].Hold.Session != "s1" {
		t.Fatalf("wake = %+v", got[0])
	}
	var texts []string
	for _, m := range got[0].Conversation {
		texts = append(texts, m.Text)
	}
	if all := strings.Join(texts, "|"); !strings.HasPrefix(all, "the report is ready|which week?") || strings.Contains(all, "only the user") || strings.Contains(all, "lunch") {
		t.Fatalf("conversation = %q", all)
	}
	if again := wakesOf(t, d); len(again) != 2 {
		t.Fatalf("handed over again: %d", len(again))
	}
	if r := route(t, d, "om_c"); r.Held != nil {
		t.Fatalf("another message is held: %+v", r)
	}
}

// The route says what the bot and its owner said since in the message's thread,
// and nobody else's words.
func TestRouteSaysWhatWasSaidSince(t *testing.T) {
	d, _ := accountBotDaemon(t)
	say(t, d, "om_root", convBot, "ou_bot", "the report is ready", "", "omt_1")
	say(t, d, "om_a", convBot, "ou_ann", "which week?", "om_root", "omt_1")
	if r := route(t, d, "om_a"); len(r.Later) != 0 {
		t.Fatalf("nothing was said yet: %+v", r)
	}
	say(t, d, "om_b", convBot, "ou_cat", "also curious", "om_root", "omt_1")
	say(t, d, "om_c", "lark:ou_me", "ou_bot", "last week", "om_root", "omt_1")
	say(t, d, "om_d", convBot, "ou_bot", "elsewhere", "", "omt_2")
	if r := route(t, d, "om_a"); len(r.Later) != 1 || r.Later[0].ID != "lark:om_c" || r.Later[0].By != "bot" {
		t.Fatalf("later = %+v", r.Later)
	}
	m := event.Message{Platform: event.PlatformLark, AccountID: "lark:ou_me", ChatID: "lark:oc_group", ChatType: event.ChatGroup,
		Sender: event.Sender{PlatformUserID: "ou_me", IsSelf: true}, TS: time.Now(), Kind: event.KindText, Text: "I'll look",
		ThreadID: "omt_1", Source: event.SourceLive, Raw: json.RawMessage(`{}`)}
	m.SetID("om_e")
	if _, err := d.pipe.Ingest(context.Background(), m); err != nil {
		t.Fatal(err)
	}
	if r := route(t, d, "om_a"); len(r.Later) != 2 || r.Later[1].By != "owner" {
		t.Fatalf("later = %+v", r.Later)
	}
}

// startedThreadBot also knows the thread a message has started since.
type startedThreadBot struct{ *threadBot }

func (c startedThreadBot) FetchMessages(_ context.Context, _ string, ids []string) ([]event.Message, error) {
	m := c.thread[0]
	m.SetID(strings.TrimPrefix(ids[0], "lark:"))
	return []event.Message{m}, nil
}

// An answer another program posted as the bot reaches no live event: the route
// reads the thread from the platform, once in a while.
func TestRouteReadsTheThreadThePlatformHas(t *testing.T) {
	d, _ := accountBotDaemon(t)
	tb := &threadBot{itemBotConnector: newItemBot()}
	d.connectors[event.PlatformLark] = startedThreadBot{tb}
	say(t, d, "om_q", convBot, "ou_ann", "who owns this?", "", "")
	say(t, d, "om_bot", convBot, "ou_bot", "hello", "", "") // how the bot's own id is known
	answer := event.Message{Platform: event.PlatformLark, AccountID: convBot, ChatID: "lark:oc_group", ChatType: event.ChatGroup,
		Sender: event.Sender{PlatformUserID: "ou_bot"}, TS: time.Now(), Kind: event.KindText, Text: "Rizky does",
		ThreadID: "omt_9", ReplyTo: "lark:om_q", Source: event.SourceBackfill, Raw: json.RawMessage(`{}`)}
	answer.SetID("om_ans")
	tb.thread = []event.Message{answer}
	for range 2 {
		if r := route(t, d, "om_q"); len(r.Later) != 1 || r.Later[0].ID != "lark:om_ans" || r.Later[0].By != "bot" {
			t.Fatalf("later = %+v", r.Later)
		}
	}
	if tb.reads != 1 {
		t.Fatalf("%d reads of the platform", tb.reads)
	}
}

// While a session holds a message the runtime cannot answer it; once it is
// passed, only the runtime's turn comes, and the holder keeps what follows.
func TestOneAnswerPerMessage(t *testing.T) {
	d, _ := accountBotDaemon(t)
	d.botGroupWindow = time.Hour
	ctx := context.Background()
	h := hold(t, d, "", "s1")
	say(t, d, "om_a", convBot, "ou_ann", "@bot hi", "", "")
	reply := connectors.BotSendRequest{ChatID: "lark:oc_group", Text: "hello", ReplyTo: "lark:om_a", By: "runtime"}
	// Before the router read it, and after.
	if _, err := d.SendAs(ctx, convBot, reply); !errors.Is(err, connectors.ErrBotNotAllowed) {
		t.Fatalf("answered over the holder: %v", err)
	}
	wakesOf(t, d)
	if _, err := d.SendAs(ctx, convBot, reply); !errors.Is(err, connectors.ErrBotNotAllowed) {
		t.Fatalf("answered over the holder: %v", err)
	}
	if err := d.routeConversations(ctx, time.Now().Add(16*time.Minute)); err != nil {
		t.Fatal(err)
	}
	if r := route(t, d, "om_a"); r.Held != nil || r.State != store.TurnPassed {
		t.Fatalf("still held after the time to answer: %+v", r)
	}
	if _, err := d.SendAs(ctx, convBot, reply); err != nil {
		t.Fatalf("the runtime may answer a passed message: %v", err)
	}
	say(t, d, "om_b", convBot, "ou_ann", "@bot hi", "", "")
	if r := route(t, d, "om_b"); r.Held == nil || r.Held.Hold != h.ID {
		t.Fatalf("the next message is not the holder's: %+v", r)
	}
}

// The holder's post answers what waited; another session's does not.
func TestAPostAnswers(t *testing.T) {
	d, _ := accountBotDaemon(t)
	ctx := context.Background()
	h := hold(t, d, "om_root", "s1")
	say(t, d, "om_a", convBot, "ou_ann", "which week?", "om_root", "omt_1")
	wakesOf(t, d)
	post := store.ConversationPost{Account: convBot, ChatID: "lark:oc_group", RootID: "lark:om_root", MessageID: "lark:om_x", Target: "desk", Session: "s2"}
	if err := d.ConversationPost(ctx, post); err != nil {
		t.Fatal(err)
	}
	if r := route(t, d, "om_a"); r.State != store.TurnWaiting {
		t.Fatalf("another session's post answered it: %+v", r)
	}
	post.MessageID, post.Session = "lark:om_y", "s1"
	if err := d.ConversationPost(ctx, post); err != nil {
		t.Fatal(err)
	}
	_ = d.routeConversations(ctx, time.Now().Add(time.Hour/2))
	if r := route(t, d, "om_a"); r.State != store.TurnAnswered {
		t.Fatalf("route = %+v", r)
	}
	if err := d.ConversationRelease(ctx, h.ID, ""); err != nil {
		t.Fatal(err)
	}
	if r := route(t, d, "om_a"); r.State != store.TurnAnswered {
		t.Fatalf("the runtime would answer it again after the release: %+v", r)
	}
}

// Releasing hands waiting messages to the runtime; a later hold takes the
// conversation back and starts from new messages.
func TestReleaseAndTakeBack(t *testing.T) {
	d, _ := accountBotDaemon(t)
	ctx := context.Background()
	h := hold(t, d, "om_root", "s1")
	say(t, d, "om_a", convBot, "ou_ann", "which week?", "om_root", "omt_1")
	wakesOf(t, d)
	if err := d.ConversationRelease(ctx, h.ID, "over to you"); err != nil {
		t.Fatal(err)
	}
	if r := route(t, d, "om_a"); r.Held != nil {
		t.Fatalf("held after release: %+v", r)
	}
	if err := d.ConversationRelease(ctx, h.ID, ""); !errors.Is(err, store.ErrNoHold) {
		t.Fatalf("released twice: %v", err)
	}
	hold(t, d, "om_root", "s2")
	if r := route(t, d, "om_a"); r.Held != nil {
		t.Fatalf("an old message moved to the new holder: %+v", r)
	}
	say(t, d, "om_b", convBot, "ou_ann", "still there?", "om_root", "omt_1")
	hold(t, d, "om_root", "s3")
	say(t, d, "om_c", convBot, "ou_ann", "hello?", "om_root", "omt_1")
	got := wakesOf(t, d)
	if last := got[len(got)-1]; last.Message.ID != "lark:om_c" || last.Hold.Session != "s3" {
		t.Fatalf("last wake = %+v", last)
	}
}

// The runtime's inbox says who holds a message and who posted what it answers.
func TestInboxNamesHolderAndPoster(t *testing.T) {
	d, _ := accountBotDaemon(t)
	ctx := context.Background()
	start, _ := d.InboxAs(ctx, convBot, -1, 10)
	if err := d.ConversationPost(ctx, store.ConversationPost{Account: convBot, ChatID: "lark:oc_group", MessageID: "lark:om_root",
		Target: "desk", Session: "s1", Title: "Weekly report", About: "sent the report"}); err != nil {
		t.Fatal(err)
	}
	say(t, d, "om_a", convBot, "ou_ann", "@bot hi", "om_root", "omt_1")
	item := func() connectors.BotInboxItem {
		res, err := d.InboxAs(ctx, convBot, start.LastSeq, 10)
		if err != nil || len(res.Items) != 1 {
			t.Fatalf("inbox = %+v, %v", res, err)
		}
		var it connectors.BotInboxItem
		if err := json.Unmarshal(res.Items[0].Item, &it); err != nil {
			t.Fatal(err)
		}
		return it
	}
	if it := item(); it.PostedBy == nil || it.PostedBy.Session != "s1" || it.PostedBy.Title != "Weekly report" || it.Held != nil {
		t.Fatalf("item = %+v", it)
	}
	hold(t, d, "om_root", "s1")
	start.LastSeq, _ = func() (int64, error) { r, err := d.InboxAs(ctx, convBot, -1, 10); return r.LastSeq, err }()
	say(t, d, "om_b", convBot, "ou_ann", "@bot hi", "om_root", "omt_1")
	if it := item(); it.Held == nil || it.Held.Session != "s1" {
		t.Fatalf("item = %+v", it)
	}
}

// Inside a held chat a thread may have its own holder; replies chained without
// a platform thread belong to the root they lead to.
func TestAThreadsHoldComesBeforeItsChats(t *testing.T) {
	d, _ := accountBotDaemon(t)
	ctx := context.Background()
	hold(t, d, "", "chat")
	thread := hold(t, d, "om_root", "thread")
	say(t, d, "om_root", "lark:ou_me", "ou_bot", "the report", "", "")
	say(t, d, "om_a", convBot, "ou_ann", "which week?", "om_root", "")
	say(t, d, "om_b", convBot, "ou_bot", "the last", "om_a", "")
	say(t, d, "om_c", convBot, "ou_ann", "thanks", "om_b", "")
	say(t, d, "om_d", convBot, "ou_ann", "lunch?", "", "")
	got := map[string]string{}
	for _, w := range wakesOf(t, d) {
		got[w.Message.ID] += w.Hold.Session
	}
	if len(got) != 3 || got["lark:om_a"] != "thread" || got["lark:om_c"] != "thread" || got["lark:om_d"] != "chat" {
		t.Fatalf("wakes = %v", got)
	}
	// Released, what waited is the runtime's, not stuck with the chat's holder.
	if err := d.ConversationRelease(ctx, thread.ID, ""); err != nil {
		t.Fatal(err)
	}
	if r := route(t, d, "om_c"); r.Held != nil {
		t.Fatalf("route = %+v", r)
	}
}

// A late holder may take the message that is already there: the runtime's
// answer, if it is still writing one, is refused.
func TestTakeOverAWaitingMessage(t *testing.T) {
	d, _ := accountBotDaemon(t)
	ctx := context.Background()
	say(t, d, "om_a", convBot, "ou_ann", "@bot which week?", "", "")
	h := store.ConversationHold{Account: convBot, ChatID: "lark:oc_group", RootID: "lark:om_a", Target: "desk", Session: "s1",
		Topic: "t", Approval: json.RawMessage(`{}`), AnswerSeconds: 900}
	if _, err := d.ConversationHold(ctx, h, "lark:om_none", time.Now().Add(time.Hour)); err == nil {
		t.Fatal("took a message that is not there")
	}
	if _, err := d.ConversationHold(ctx, h, "lark:om_a", time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	_, err := d.SendAs(ctx, convBot, connectors.BotSendRequest{ChatID: "lark:oc_group", Text: "hello", ReplyTo: "lark:om_a", By: "runtime"})
	if !errors.Is(err, connectors.ErrBotNotAllowed) {
		t.Fatalf("the runtime answered too: %v", err)
	}
	if got := wakesOf(t, d); len(got) != 0 {
		t.Fatalf("handed what it already has: %+v", got)
	}
}

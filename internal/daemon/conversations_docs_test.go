package daemon

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/api"
	"github.com/seahyc/switchboard-oss/internal/event"
	"github.com/seahyc/switchboard-oss/internal/store"
)

// companionBot is the Lark bot whose app also follows documents (larkdocs:cli_app).
type companionBot struct{ viewBotConnector }

func (c *companionBot) CompanionAccounts(context.Context) []string {
	return []string{"larkdocs:cli_app"}
}

// docThreads stands in for the larkdocs connector: comment threads read from Lark, never pushed.
type docThreads struct {
	fakeConnector
	mu      sync.Mutex
	replies map[string][]event.Message // by comment id
	reads   int
}

func (p *docThreads) PollThread(root string) (string, time.Duration, bool) {
	rest, ok := strings.CutPrefix(root, "larkdocs:comment:tok:")
	return rest, time.Nanosecond, ok
}

func (p *docThreads) FetchThread(_ context.Context, chat, thread string) ([]event.Message, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.reads++
	return append([]event.Message(nil), p.replies[thread]...), nil
}

func (p *docThreads) add(comment, reply, sender, text string, at time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.replies == nil {
		p.replies = map[string][]event.Message{}
	}
	p.replies[comment] = append(p.replies[comment], event.Message{ID: "larkdocs:reply:tok:" + reply, Platform: event.PlatformLarkDocs,
		AccountID: "larkdocs:cli_app", ChatID: "larkdocs:tok", ChatType: event.ChatDoc, Sender: event.Sender{PlatformUserID: sender},
		TS: at, Kind: event.KindText, Text: text, ReplyTo: "larkdocs:comment:tok:" + comment, ThreadID: comment,
		Source: event.SourceBackfill, Raw: json.RawMessage(`{"type":"comment"}`)})
}

func docsDaemon(t *testing.T) (*Daemon, *docThreads) {
	t.Helper()
	d, err := New(Config{DBPath: ":memory:", BotAllow: []string{"lark:ou_ann"}, BotGroupWindow: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	d.Register(&companionBot{viewBotConnector{fakeBotConnector{fakeConnector: fakeConnector{name: event.PlatformLark}}}})
	docs := &docThreads{fakeConnector: fakeConnector{name: event.PlatformLarkDocs}}
	d.Register(docs)
	d.store.SetCompanions(func(a string) []string { return d.holdSeen(context.Background(), a) })
	return d, docs
}

// A comment thread the bot posted in is read from the platform; once a
// session holds it, a colleague's reply goes to the holder and the bot's own
// comment does not.
func TestHeldDocCommentThread(t *testing.T) {
	d, docs := docsDaemon(t)
	ctx := context.Background()
	root := "larkdocs:comment:tok:c1"
	docs.add("c1", "r1", "ou_bot", "Is the 4th driver confirmed?", time.Now().Add(-time.Minute))
	if err := d.ConversationPost(ctx, store.ConversationPost{Account: convBot, ChatID: "larkdocs:tok",
		MessageID: "larkdocs:reply:tok:r1", RootID: root, Target: "desk", Session: "s1"}); err != nil {
		t.Fatal(err)
	}
	if _, err := d.ConversationHold(ctx, store.ConversationHold{Account: convBot, ChatID: "larkdocs:tok", RootID: root,
		Target: "desk", Session: "s1", Topic: "drivers", Approval: json.RawMessage(`{"text":"yes"}`), AnswerSeconds: 900}, "",
		time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	docs.add("c1", "r2", "ou_ann", "Yes, Budi starts Monday", time.Now().Add(time.Second))
	got := wakesOf(t, d)
	if len(got) != 1 || got[0].Message.ID != "larkdocs:reply:tok:r2" || got[0].Kind != api.ConversationWakeKind {
		t.Fatalf("wakes = %+v", got)
	}
	if docs.reads == 0 {
		t.Fatal("the thread was never read")
	}
	if r, err := d.ConversationRoute(ctx, convBot, "larkdocs:reply:tok:r2"); err != nil || r.Held == nil || r.State != "waiting" {
		t.Fatalf("route = %+v, %v", r, err)
	}
	m, _, _ := d.store.MessageByID(ctx, "larkdocs:reply:tok:r2")
	if s := d.holderOf(ctx, m); s != "waiting" {
		t.Fatalf("holder = %q", s)
	}
	if _, err := d.ConversationTurn(ctx, convBot, m.ID, store.TurnPassed); err != nil {
		t.Fatal(err)
	}
	if s := d.holderOf(ctx, m); s != "" {
		t.Fatalf("passed, holder = %q", s)
	}
}

// A hold on a document needs the bot account whose app follows it.
func TestDocHoldNeedsTheCompanion(t *testing.T) {
	d, _ := accountBotDaemon(t)
	_, err := d.ConversationHold(context.Background(), store.ConversationHold{Account: convBot, ChatID: "larkdocs:tok",
		RootID: "larkdocs:comment:tok:c1", Target: "desk", Session: "s1", Topic: "x", Approval: json.RawMessage(`{"text":"yes"}`)},
		"", time.Now().Add(time.Hour))
	if err == nil {
		t.Fatal("a bot without documents held one")
	}
}

// A reaction to the holder's post reaches it, even without a chat, and waits for nobody.
func TestReactionToAHeldPost(t *testing.T) {
	d, _ := accountBotDaemon(t)
	ctx := context.Background()
	if err := d.ConversationPost(ctx, store.ConversationPost{Account: convBot, ChatID: "lark:oc_group",
		MessageID: "lark:om_post", Target: "desk", Session: "s1"}); err != nil {
		t.Fatal(err)
	}
	hold(t, d, "", "s1")
	m := event.Message{Platform: event.PlatformLark, AccountID: convBot, Sender: event.Sender{PlatformUserID: "ou_ann"},
		TS: time.Now(), Kind: event.KindReaction, ReplyTo: "lark:om_post", Reactions: []event.Reaction{{Emoji: "THUMBSUP", By: "ou_ann"}},
		Source: event.SourceLive, Raw: json.RawMessage(`{}`)}
	m.SetID("om_post:rx:ou_ann:THUMBSUP:1")
	if _, err := d.pipe.Ingest(ctx, m); err != nil {
		t.Fatal(err)
	}
	got := wakesOf(t, d)
	if len(got) != 1 || got[0].Kind != api.ConversationReactionKind || got[0].Message.ReplyTo != "lark:om_post" || got[0].Message.Emoji != "THUMBSUP" {
		t.Fatalf("wakes = %+v", got)
	}
	if r := route(t, d, "om_post:rx:ou_ann:THUMBSUP:1"); r.State != "" {
		t.Fatalf("a reaction waits: %+v", r)
	}
}

// react ingests by's emoji on lark:om_post, as seen by the bot, at ts.
func react(t *testing.T, d *Daemon, by, emoji string, ts time.Time) {
	t.Helper()
	m := event.Message{Platform: event.PlatformLark, AccountID: convBot, Sender: event.Sender{PlatformUserID: by},
		TS: ts, Kind: event.KindReaction, ReplyTo: "lark:om_post", Reactions: []event.Reaction{{Emoji: emoji, By: by}},
		Source: event.SourceLive, Raw: json.RawMessage(`{}`)}
	m.SetID(fmt.Sprintf("om_post:rx:%s:%s:%d", by, emoji, ts.UnixNano()))
	if _, err := d.pipe.Ingest(context.Background(), m); err != nil {
		t.Fatal(err)
	}
}

// A reaction to a post nobody holds goes to the session that posted: once, and no backlog.
func TestReactionToAPostWithoutAHold(t *testing.T) {
	d, _ := accountBotDaemon(t)
	if err := d.ConversationPost(context.Background(), store.ConversationPost{Account: convBot, ChatID: "lark:oc_group",
		MessageID: "lark:om_post", Target: "desk", Session: "s1", Title: "the thread"}); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	react(t, d, "ou_ann", "SMILE", now)
	if got := wakesOf(t, d); len(got) != 0 {
		t.Fatalf("the backlog was told: %+v", got)
	}
	react(t, d, "ou_ann", "OK", now)
	react(t, d, "", "OK", now)                             // the bot's own carries no sender
	react(t, d, "ou_old", "OK", now.Add(-2*reactionFresh)) // arrived too late
	react(t, d, "ou_ann", "OK", now.Add(2*time.Second))    // taken off and put back
	got := wakesOf(t, d)
	if len(got) != 1 || got[0].Kind != api.ConversationReactionKind || got[0].Hold.ID != 0 || got[0].Message.SenderID != "ou_ann" ||
		got[0].Post == nil || got[0].Post.Session != "s1" || got[0].Post.MessageID != "lark:om_post" {
		t.Fatalf("wakes = %+v", got)
	}
	react(t, d, "ou_ann", "OK", now.Add(3*time.Second))
	react(t, d, "ou_bob", "THUMBSDOWN", now.Add(3*time.Second))
	if got = wakesOf(t, d); len(got) != 2 || got[1].Message.Emoji != "THUMBSDOWN" {
		t.Fatalf("wakes = %+v", got)
	}
	// Once held, by another session, the holder hears of it and the poster does not.
	hold(t, d, "", "s2")
	react(t, d, "ou_eve", "OK", time.Now())
	if got = wakesOf(t, d); len(got) != 3 || got[2].Hold.Session != "s2" || got[2].Post == nil || got[2].Post.Session != "s1" {
		t.Fatalf("wakes = %+v", got)
	}
}

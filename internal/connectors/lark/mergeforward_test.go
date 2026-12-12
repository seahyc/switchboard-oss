package lark

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"

	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/event"
)

func sp(s string) *string { return &s }

// fwdItem builds one item of a GET message response.
func fwdItem(id, upper, sender, senderType, msgType, content, createMillis string, mentions ...*larkim.Mention) *larkim.Message {
	m := &larkim.Message{
		MessageId:  sp(id),
		MsgType:    sp(msgType),
		CreateTime: sp(createMillis),
		ChatId:     sp("oc_testchat"),
		Sender:     &larkim.Sender{Id: sp(sender), IdType: sp("open_id"), SenderType: sp(senderType)},
		Body:       &larkim.MessageBody{Content: sp(content)},
		Mentions:   mentions,
	}
	if upper != "" {
		m.UpperMessageId = sp(upper)
	}
	return m
}

// mergeForwardItems is a made-up merge_forward of three messages: two from
// people and one from a bot, out of order, one with an attachment.
func mergeForwardItems() []*larkim.Message {
	return []*larkim.Message{
		fwdItem("om_root", "", "ou_forwarder", "user", "merge_forward", "Merged and Forwarded Message", "1797000300000"),
		fwdItem("om_sub2", "om_root", "ou_bob", "user", "text", `{"text":"@_user_1 the table is empty since Monday"}`, "1797000120000",
			&larkim.Mention{Key: sp("@_user_1"), Id: sp("ou_alice"), Name: sp("Alice Example")}),
		fwdItem("om_sub1", "om_root", "ou_alice", "user", "text", `{"text":"somehow billing is wrong"}`, "1797000060000"),
		fwdItem("om_sub3", "om_root", "cli_somebot", "app", "file", `{"file_key":"file_v3_x","file_name":"report.csv"}`, "1797000180000"),
	}
}

func TestRenderMergeForward(t *testing.T) {
	names := map[string]string{"ou_alice": "Alice Example", "ou_bob": "Bob Example"}
	got := renderMergeForward("om_root", mergeForwardItems(), names)
	want := strings.Join([]string{
		"Merged and forwarded messages (3):",
		"[2026-12-11 14:41 UTC] Alice Example: somehow billing is wrong",
		"[2026-12-11 14:42 UTC] Bob Example: @Alice Example the table is empty since Monday",
		"[2026-12-11 14:43 UTC] a bot: [file: report.csv]",
	}, "\n")
	if got != want {
		t.Fatalf("transcript:\n%s\nwant:\n%s", got, want)
	}
}

func TestRenderMergeForwardNestedAndUnknownSender(t *testing.T) {
	items := []*larkim.Message{
		fwdItem("om_root", "", "ou_forwarder", "user", "merge_forward", "Merged and Forwarded Message", "1797000300000"),
		fwdItem("om_inner", "om_root", "ou_carol", "user", "merge_forward", "Merged and Forwarded Message", "1797000100000"),
		fwdItem("om_deep", "om_inner", "ou_dan", "user", "post", `{"title":"Notes","content":[[{"tag":"text","text":"line one"}]]}`, "1797000050000"),
	}
	got := renderMergeForward("om_root", items, map[string]string{"ou_dan": "Dan Example"})
	if !strings.Contains(got, "someone: "+mergeForwardPlaceholder) {
		t.Fatalf("unknown sender / nested placeholder missing:\n%s", got)
	}
	if !strings.Contains(got, "\n  [2026-12-11 14:40 UTC] Dan Example: Notes\n    line one") {
		t.Fatalf("nested message not indented below its forward:\n%s", got)
	}
}

func TestRenderMergeForwardNoItems(t *testing.T) {
	items := []*larkim.Message{fwdItem("om_root", "", "ou_forwarder", "user", "merge_forward", "Merged and Forwarded Message", "1")}
	if got := renderMergeForward("om_root", items, nil); got != mergeForwardPlaceholder {
		t.Fatalf("got %q", got)
	}
}

func TestParseContentMergeForward(t *testing.T) {
	p := parseContent("merge_forward", "Merged and Forwarded Message")
	if p.Text != mergeForwardPlaceholder {
		t.Fatalf("text %q", p.Text)
	}
	if kindForMsgType("merge_forward") != event.KindText {
		t.Fatal("merge_forward should be text")
	}
}

func testFwdConnector(get func(ctx context.Context, rawID string) ([]*larkim.Message, error)) *Connector {
	return &Connector{
		tokens:     &tokenStore{},
		now:        func() time.Time { return time.UnixMilli(1797000400000) },
		log:        slog.New(slog.NewTextHandler(io.Discard, nil)),
		chatTypes:  map[string]string{"oc_testchat": event.ChatDM},
		discovered: map[string]chatRef{},
		getMessage: get,
		enricher: newEnricherWithFetch(func(_ context.Context, ids []string) ([]Profile, error) {
			var out []Profile
			for _, id := range ids {
				if id == "ou_bob" {
					out = append(out, Profile{OpenID: id, DisplayName: "Bob Example"})
				}
			}
			return out, nil
		}),
	}
}

func TestExpandMergeForwardReadsOnceAndNamesSenders(t *testing.T) {
	calls := 0
	c := testFwdConnector(func(_ context.Context, rawID string) ([]*larkim.Message, error) {
		calls++
		if rawID != "om_root" {
			t.Fatalf("read %s", rawID)
		}
		return mergeForwardItems(), nil
	})
	for i := 0; i < 2; i++ {
		m := event.Message{ID: canonMsgID("om_root"), Text: mergeForwardPlaceholder}
		c.expandMergeForward(context.Background(), &m, "merge_forward")
		// Alice is named by the mention in Bob's message, Bob by the directory.
		if !strings.Contains(m.Text, "Alice Example: somehow billing is wrong") || !strings.Contains(m.Text, "Bob Example: @Alice Example") {
			t.Fatalf("text:\n%s", m.Text)
		}
	}
	if calls != 1 {
		t.Fatalf("read %d times, want 1 (cached)", calls)
	}

	other := event.Message{ID: canonMsgID("om_text"), Text: "hi"}
	c.expandMergeForward(context.Background(), &other, "text")
	if other.Text != "hi" || calls != 1 {
		t.Fatal("a text message was expanded")
	}
}

func TestExpandMergeForwardUnreadableKeepsPlaceholder(t *testing.T) {
	c := testFwdConnector(func(context.Context, string) ([]*larkim.Message, error) { return nil, errors.New("no access") })
	m := event.Message{ID: canonMsgID("om_root"), Text: mergeForwardPlaceholder}
	c.expandMergeForward(context.Background(), &m, "merge_forward")
	if m.Text != mergeForwardPlaceholder {
		t.Fatalf("text %q", m.Text)
	}
}

func TestFetchMessagesMergeForward(t *testing.T) {
	c := testFwdConnector(func(_ context.Context, rawID string) ([]*larkim.Message, error) {
		switch rawID {
		case "om_root":
			return mergeForwardItems(), nil
		case "om_plain":
			return []*larkim.Message{fwdItem("om_plain", "", "ou_alice", "user", "text", `{"text":"hello"}`, "1797000000000")}, nil
		}
		return nil, errors.New("not found")
	})
	got, err := c.FetchMessages(context.Background(), canonChatID("oc_testchat"), []string{canonMsgID("om_root"), "lark:om_plain", "lark:om_gone"})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("got %d messages", len(got))
	}
	root := got[0]
	if root.ID != canonMsgID("om_root") || root.ChatID != canonChatID("oc_testchat") || root.ChatType != event.ChatDM || root.Kind != event.KindText {
		t.Fatalf("root mapped wrong: %+v", root)
	}
	if !strings.HasPrefix(root.Text, "Merged and forwarded messages (3):") {
		t.Fatalf("root text %q", root.Text)
	}
	if got[1].Text != "hello" || got[1].Source != event.SourceBackfill {
		t.Fatalf("plain %+v", got[1])
	}
}

func TestUseForwardedText(t *testing.T) {
	item := connectors.BotInboxItem{MsgType: "merge_forward", Text: mergeForwardPlaceholder}
	useForwardedText(&item, "Merged and forwarded messages (1):\n[..] A: x")
	if !strings.HasPrefix(item.Text, "Merged and forwarded") {
		t.Fatalf("text %q", item.Text)
	}
	text := connectors.BotInboxItem{MsgType: "text", Text: "hi"}
	useForwardedText(&text, "other")
	if text.Text != "hi" {
		t.Fatal("text item changed")
	}
}

func TestMergeForwardReadsNestedForward(t *testing.T) {
	reads := map[string]int{}
	c := testFwdConnector(func(_ context.Context, rawID string) ([]*larkim.Message, error) {
		reads[rawID]++
		switch rawID {
		case "om_root":
			return []*larkim.Message{
				fwdItem("om_root", "", "ou_forwarder", "user", "merge_forward", "Merged and Forwarded Message", "1797000300000"),
				fwdItem("om_inner", "om_root", "ou_alice", "user", "merge_forward", "Merged and Forwarded Message", "1797000100000"),
				fwdItem("om_after", "om_root", "ou_alice", "user", "text", `{"text":"see above"}`, "1797000200000"),
			}, nil
		case "om_inner":
			return []*larkim.Message{
				fwdItem("om_inner", "", "ou_alice", "user", "merge_forward", "Merged and Forwarded Message", "1797000100000"),
				fwdItem("om_deep", "om_inner", "ou_bob", "user", "text", `{"text":"the original report"}`, "1797000000000"),
			}, nil
		}
		return nil, errors.New("not found")
	})
	m := event.Message{ID: canonMsgID("om_root")}
	c.expandMergeForward(context.Background(), &m, "merge_forward")
	if !strings.Contains(m.Text, "\n  [2026-12-11 14:40 UTC] Bob Example: the original report") {
		t.Fatalf("nested forward not expanded:\n%s", m.Text)
	}
	if !strings.Contains(m.Text, "Alice Example") && !strings.Contains(m.Text, "someone: see above") {
		t.Fatalf("text:\n%s", m.Text)
	}
	if reads["om_root"] != 1 || reads["om_inner"] != 1 {
		t.Fatalf("reads %v", reads)
	}
}

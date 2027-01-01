package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/seahyc/switchboard-oss/internal/api"
	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/event"
	"github.com/seahyc/switchboard-oss/internal/store"
)

// Routing a bot account's conversations between its runtime and the sessions
// that post as it (docs/CONVERSATIONS.md, store/conversations.go). Nothing
// here knows a platform beyond the bot's own sender ids.

// holdTick is how often held conversations are read for new messages.
const holdTick = 2 * time.Second

// conversationContext is how many messages of the conversation go with one.
const conversationContext = 20

// conversationTextMax bounds each message's text in a wake, in bytes.
const conversationTextMax = 8000

// botSenderIDs are the ids the account's own messages carry.
func (d *Daemon) botSenderIDs(ctx context.Context, account string) ([]string, error) {
	_, bm, err := d.botAccount(account)
	if err != nil {
		return nil, err
	}
	id, err := bm.BotIdentity(ctx)
	if err != nil {
		return nil, err
	}
	var ids []string
	for _, v := range []string{id.ID, id.AppID} {
		if v != "" {
			ids = append(ids, v)
		}
	}
	return ids, nil
}

func conversationMessage(m event.Message, bots []string) api.ConversationMessage {
	text := messageText(m)
	if len(text) > conversationTextMax {
		text = strings.ToValidUTF8(text[:conversationTextMax], "") + " […]"
	}
	out := api.ConversationMessage{ID: m.ID, SenderID: m.Sender.PlatformUserID, SenderName: m.Sender.DisplayName, Text: text,
		TS: m.TS.UTC().Format(time.RFC3339), ReplyTo: m.ReplyTo, ThreadID: m.ThreadID}
	for _, b := range bots {
		out.FromBot = out.FromBot || b == m.Sender.PlatformUserID
	}
	if m.Kind == event.KindReaction && len(m.Reactions) > 0 {
		out.Emoji = m.Reactions[0].Emoji
	}
	for _, a := range m.Attachments {
		out.Attachments = append(out.Attachments, connectors.BotAttachment{Type: a.Type, Name: a.Name})
	}
	return out
}

// runConversations hands new messages of held conversations to their holders,
// and passes back those left too long.
func (d *Daemon) runConversations(ctx context.Context) {
	t := time.NewTicker(holdTick)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		if err := d.routeConversations(ctx, time.Now()); err != nil && ctx.Err() == nil {
			d.log.Warn("conversations: routing failed", "err", err)
		}
	}
}

// holdSeen are the accounts besides a bot account whose events are its own
// (connectors.CompanionAccounts): a Lark bot's documents.
func (d *Daemon) holdSeen(ctx context.Context, account string) []string {
	t, _, err := d.botAccount(account)
	if err != nil {
		return nil
	}
	if c, ok := t.inst.(connectors.CompanionAccounts); ok {
		return c.CompanionAccounts(ctx)
	}
	return nil
}

// pollTimeout bounds one read of a thread whose replies are not pushed.
const pollTimeout = 15 * time.Second

// pollThread stores the replies the archive lacks of a thread the platform
// does not push (connectors.ThreadPoller), at most as often as it asks.
func (d *Daemon) pollThread(ctx context.Context, chatID, rootID string) {
	platform := platformOf(chatID)
	p, ok := d.connectors[platform].(connectors.ThreadPoller)
	if !ok || rootID == "" {
		return
	}
	thread, every, ok := p.PollThread(rootID)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, pollTimeout)
	defer cancel()
	d.fillThread(ctx, connectors.BotInboxItem{Platform: platform, ChatID: chatID, ThreadID: thread}, every)
}

// pollPostDays is how long after a post its thread is read for replies.
const pollPostDays = 14

func (d *Daemon) routeConversations(ctx context.Context, now time.Time) error {
	// Threads whose replies are not pushed: those a session posted in, so the
	// runtime hears the replies as it would in a chat, and those held.
	if roots, err := d.store.PostRoots(ctx, now.AddDate(0, 0, -pollPostDays)); err == nil {
		for _, r := range roots {
			d.pollThread(ctx, r[0], r[1])
		}
	}
	d.convMu.Lock()
	defer d.convMu.Unlock()
	if err := d.wakePromises(ctx, now); err != nil {
		d.log.Warn("promises: waking failed", "err", err)
	}
	holds, err := d.store.Holds(ctx, "", false, now)
	if err != nil {
		return err
	}
	var errs []error
	for _, h := range holds {
		if err := d.routeHold(ctx, h, now); err != nil {
			errs = append(errs, fmt.Errorf("hold %d: %w", h.ID, err))
		}
	}
	if err := d.routePostReactions(ctx, now); err != nil {
		errs = append(errs, fmt.Errorf("reactions to posts: %w", err))
	}
	return errors.Join(errs...)
}

func (d *Daemon) routeHold(ctx context.Context, h store.ConversationHold, now time.Time) error {
	bots, err := d.botSenderIDs(ctx, h.Account)
	if err != nil {
		return err
	}
	msgs, reactions, err := d.store.NewHeldMessages(ctx, h, bots, now)
	if err != nil {
		return err
	}
	for _, m := range reactions {
		post, ok, err := d.store.PostUnder(ctx, h.Account, event.Message{ChatID: h.ChatID, ReplyTo: m.ReplyTo})
		if err != nil {
			return err
		}
		if !ok {
			continue
		}
		if err := d.handReaction(ctx, h, post, m, bots, now); err != nil {
			return err
		}
	}
	for _, m := range msgs {
		if err := d.handOver(ctx, h, m, bots, "", now); err != nil {
			return err
		}
		d.log.Info("conversation: handed to its holder", "hold", h.ID, "target", h.Target, "message", m.ID)
	}
	passed, err := d.store.PassLateTurns(ctx, h, now)
	if passed > 0 {
		d.log.Info("conversation: no answer in time, passed to the runtime", "hold", h.ID, "messages", passed)
	}
	return err
}

// reactionFresh is how late a reaction may arrive and still be news.
const reactionFresh = 24 * time.Hour

// routePostReactions hands the reactions no hold covers to the sessions that
// posted: a thumbs-up is often the whole answer to what a post asked.
func (d *Daemon) routePostReactions(ctx context.Context, now time.Time) error {
	found, seq, err := d.store.NewPostReactions(ctx, now.AddDate(0, 0, -pollPostDays), now)
	if err != nil {
		return err
	}
	for _, f := range found {
		bots, err := d.botSenderIDs(ctx, f.Post.Account)
		if err != nil {
			return err
		}
		if slices.Contains(bots, f.Reaction.Sender.PlatformUserID) || f.Reaction.TS.Before(now.Add(-reactionFresh)) {
			continue
		}
		if err := d.handReaction(ctx, store.ConversationHold{}, f.Post, f.Reaction, bots, now); err != nil {
			return err
		}
	}
	return d.store.SeenPostReactions(ctx, seq)
}

// handReaction wakes h's holder, or the poster without one (a zero h). Its
// wake is named for who reacted how to what, so taking an emoji off and
// putting it back is not told twice.
func (d *Daemon) handReaction(ctx context.Context, h store.ConversationHold, post store.ConversationPost, m event.Message, bots []string, now time.Time) error {
	said := conversationMessage(m, bots)
	target := h.Target
	if h.ID == 0 {
		target = post.Target
	}
	id := "reaction-" + wakeSafe(m.ReplyTo+":"+said.SenderID+":"+said.Emoji)
	if known, err := d.store.WakeKnown(ctx, target, id); err != nil || known {
		return err
	}
	on := &api.ReactedPost{ConversationPost: post}
	if sent, ok, err := d.store.MessageByID(ctx, m.ReplyTo); err != nil {
		return err
	} else if ok {
		on.Text = conversationMessage(sent, bots).Text
	}
	body, err := json.Marshal(api.ConversationWake{ID: id, Kind: api.ConversationReactionKind, Hold: h, Message: said, Post: on})
	if err != nil {
		return err
	}
	if _, err := d.store.AppendWake(ctx, target, id, "switchboard", body, now); err != nil {
		return err
	}
	d.log.Info("conversation: reaction handed over", "hold", h.ID, "target", target, "on", m.ReplyTo)
	return nil
}

// handOver wakes h's holder with a message that waits for its answer. again
// marks a second hand-over (after a move), so its wake id differs from the first.
func (d *Daemon) handOver(ctx context.Context, h store.ConversationHold, m event.Message, bots []string, again string, now time.Time) error {
	before, err := d.conversationText(ctx, h, bots)
	if err != nil {
		return err
	}
	id := fmt.Sprintf("conversation-%d-%s%s", h.ID, wakeSafe(m.ID), again)
	body, err := json.Marshal(api.ConversationWake{ID: id,
		Kind: api.ConversationWakeKind, Hold: h, Message: conversationMessage(m, bots), Conversation: before})
	if err != nil {
		return err
	}
	_, err = d.store.AppendWake(ctx, h.Target, id, "switchboard", body, now)
	return err
}

// wakePromises is the safety net under each owner's own scheduler: it wakes
// the owner of a promise still open store.PromiseGrace after the due time and,
// store.PromiseAgain after that first wake, wakes it again with the fallback
// target (the account's runtime), for an owner whose machine is off. The wake id names the promise
// and the time it is for, so a retry after a crash is the same wake.
func (d *Daemon) wakePromises(ctx context.Context, now time.Time) error {
	due, err := d.store.DuePromises(ctx, now)
	if err != nil {
		return err
	}
	for _, p := range due {
		id := fmt.Sprintf("promise-%d-%d", p.ID, p.Reminded+1)
		again := p.Reminded > 0
		body, err := json.Marshal(api.PromiseWake{ID: id, Kind: api.PromiseWakeKind, Promise: p, Again: again,
			Text: api.PromiseText(p, again)})
		if err != nil {
			return err
		}
		targets := []string{p.Target}
		// A promise made outside the account's chats (no message) may be private: only its owner hears of it.
		if fb := d.promiseFallback; again && fb != "" && fb != p.Target && p.MessageID != "" {
			targets = append(targets, fb)
		}
		for _, target := range targets {
			b := body
			if target == d.promiseFallback {
				if b, err = d.asRuntimeEvent(body, id); err != nil {
					return err
				}
			}
			if _, err := d.store.AppendWake(ctx, target, id, "switchboard", b, now); err != nil {
				return err
			}
		}
		if err := d.store.PromiseWoken(ctx, p, now); err != nil {
			return err
		}
		d.log.Info("promise: still open, owner woken", "promise", p.ID, "targets", targets, "again", again)
	}
	return nil
}

// asRuntimeEvent makes a promise wake one of the fallback runtime's events: it
// reads its wakes as events, so the configured fields (who it is for) go in.
func (d *Daemon) asRuntimeEvent(body []byte, id string) ([]byte, error) {
	var event map[string]any
	if err := json.Unmarshal(body, &event); err != nil {
		return nil, err
	}
	for k, v := range d.promiseFallbackFields {
		event[k] = v
	}
	event["id"], event["source"] = id, "promises"
	return json.Marshal(event)
}

// wakeSafe makes a message id fit a wake's id.
func wakeSafe(id string) string {
	id = strings.Map(func(r rune) rune {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || strings.ContainsRune("_.:-", r) {
			return r
		}
		return '_'
	}, id)
	return id[max(0, len(id)-100):]
}

func (d *Daemon) conversationText(ctx context.Context, h store.ConversationHold, bots []string) ([]api.ConversationMessage, error) {
	msgs, err := d.store.ConversationText(ctx, h, bots, conversationContext)
	if err != nil {
		return nil, err
	}
	out := make([]api.ConversationMessage, 0, len(msgs))
	for _, m := range msgs {
		out = append(out, conversationMessage(m, bots))
	}
	return out, nil
}

// heldBy returns the hold m is waiting under, if its holder still has it.
func (d *Daemon) heldBy(ctx context.Context, account string, m event.Message, now time.Time) (store.ConversationHold, bool, error) {
	h, ok, err := d.store.HoldOver(ctx, account, m, now)
	if err != nil || !ok {
		return h, false, err
	}
	state, err := d.store.TurnState(ctx, h.ID, m.ID)
	if err != nil {
		return h, false, err
	}
	switch state {
	case store.TurnPassed:
		return h, false, nil
	case "":
		// Not read yet, or not handed over: that one is the runtime's.
		unread, err := d.store.Unread(ctx, h, m.ID)
		return h, unread, err
	}
	return h, true, nil
}

// holderOf implements watch.Config.Holder: "waiting" while a session holds
// m's conversation and has not answered or passed m, "answered" once it
// answered it, else "" (the runtime's).
func (d *Daemon) holderOf(ctx context.Context, m event.Message) string {
	accounts, err := d.store.HoldAccountsOn(ctx, m.ChatID)
	if err != nil {
		return ""
	}
	now := time.Now()
	for _, a := range accounts {
		if _, held, err := d.heldBy(ctx, a, m, now); err == nil && held {
			if done, err := d.store.Answered(ctx, a, m.ID); err == nil && done {
				return "answered"
			}
			return "waiting"
		}
		if done, err := d.store.Answered(ctx, a, m.ID); err == nil && done {
			return "answered"
		}
	}
	return ""
}

// withConversations adds to each inbox item who holds its conversation and
// who posted what it answers.
func (d *Daemon) withConversations(ctx context.Context, account string, entries []store.BotInboxEntry) []store.BotInboxEntry {
	for i, e := range entries {
		var item connectors.BotInboxItem
		if json.Unmarshal(e.Item, &item) != nil {
			continue
		}
		m := event.Message{ID: item.ID, ChatID: item.ChatID, ThreadID: item.ThreadID, ReplyTo: item.ParentID, ChatType: item.ChatType}
		m.TS, _ = time.Parse(time.RFC3339, item.TS)
		if stored, ok, err := d.store.MessageByID(ctx, item.ID); err == nil && ok {
			m = stored
		}
		changed := false
		if h, held, err := d.heldBy(ctx, account, m, time.Now()); err != nil {
			d.log.Warn("conversation: hold lookup failed", "id", item.ID, "err", err)
		} else if held {
			item.Held, changed = &connectors.BotHeld{Hold: h.ID, Target: h.Target, Session: h.Session, Topic: h.Topic}, true
		}
		if p, ok, err := d.store.PostUnder(ctx, account, m); err == nil && ok {
			item.PostedBy, changed = &connectors.BotPostedBy{MessageID: p.MessageID, Session: p.Session, Title: p.Title, About: p.About}, true
		}
		if changed {
			if b, err := json.Marshal(item); err == nil {
				entries[i].Item = b
			}
		}
	}
	return entries
}

// notHeldByOther refuses a reply to a message another target holds: one
// message, one answer, whoever started writing first.
func (d *Daemon) notHeldByOther(ctx context.Context, account, replyTo, by string) error {
	if replyTo == "" {
		return nil
	}
	m, ok, err := d.store.MessageByID(ctx, replyTo)
	if err != nil || !ok {
		return err
	}
	h, held, err := d.heldBy(ctx, account, m, time.Now())
	if err != nil || !held || h.Target == by {
		return err
	}
	return fmt.Errorf("%w: %s has this conversation (hold %d: %s)", connectors.ErrBotNotAllowed, h.Session, h.ID, h.Topic)
}

// ConversationPost implements api.ConversationBackend.
func (d *Daemon) ConversationPost(ctx context.Context, p store.ConversationPost) error {
	if _, _, err := d.botAccount(p.Account); err != nil {
		return err
	}
	now := time.Now()
	if err := d.store.RecordPost(ctx, p, now); err != nil {
		return err
	}
	// The holder's own post answers what waited.
	m := event.Message{ID: p.MessageID, ChatID: p.ChatID, ReplyTo: p.RootID}
	if root, ok, err := d.store.MessageByID(ctx, p.RootID); err == nil && ok {
		m.ThreadID = root.ThreadID
	}
	h, ok, err := d.store.HoldOver(ctx, p.Account, m, now)
	if err != nil || !ok || h.Target != p.Target || h.Session != p.Session {
		return err
	}
	return d.store.AnswerTurns(ctx, h, now)
}

// ConversationHold implements api.ConversationBackend.
func (d *Daemon) ConversationHold(ctx context.Context, h store.ConversationHold, take string, until time.Time) (api.ConversationHeld, error) {
	var out api.ConversationHeld
	t, _, err := d.botAccount(h.Account)
	if err != nil {
		return out, err
	}
	if p := platformOf(h.ChatID); p != t.inst.Name() && !slices.ContainsFunc(d.holdSeen(ctx, h.Account),
		func(a string) bool { return platformOf(a) == p }) {
		return out, fmt.Errorf("%w: %s is not a %s chat", connectors.ErrBotNotAllowed, h.ChatID, t.inst.Name())
	}
	bots, err := d.botSenderIDs(ctx, h.Account)
	if err != nil {
		return out, err
	}
	if take != "" {
		if m, ok, err := d.store.MessageByID(ctx, take); err != nil {
			return out, err
		} else if !ok || m.ChatID != h.ChatID {
			return out, fmt.Errorf("%w: %s is not a message of %s", connectors.ErrBotNotAllowed, take, h.ChatID)
		}
	}
	// Its replies are read from now (a thread the platform does not push).
	d.pollThread(ctx, h.ChatID, h.RootID)
	d.convMu.Lock()
	defer d.convMu.Unlock()
	if out.Hold, err = d.store.OpenHold(ctx, h, take, time.Now(), until); err != nil {
		return out, err
	}
	out.Conversation, err = d.conversationText(ctx, out.Hold, bots)
	d.log.Info("conversation: held", "hold", out.Hold.ID, "target", h.Target, "chat", h.ChatID)
	return out, err
}

// ConversationRelease implements api.ConversationBackend.
func (d *Daemon) ConversationRelease(ctx context.Context, id int64, note string) error {
	return d.store.ReleaseHold(ctx, id, note, time.Now())
}

// ConversationTurn implements api.ConversationBackend.
func (d *Daemon) ConversationTurn(ctx context.Context, account, messageID, state string) (bool, error) {
	return d.store.SetTurn(ctx, account, messageID, state)
}

// ConversationRoute implements api.ConversationBackend: who answers a message.
func (d *Daemon) ConversationRoute(ctx context.Context, account, messageID string) (api.ConversationRoute, error) {
	var out api.ConversationRoute
	m, ok, err := d.store.MessageByID(ctx, messageID)
	if err != nil || !ok {
		return out, err
	}
	// The archive misses what other programs post as the bot: ask the platform.
	d.fillThreadOf(ctx, m)
	if out.Later, err = d.saidLater(ctx, account, m); err != nil {
		return out, err
	}
	// Answered stays answered when the hold ends: the runtime must not answer it again.
	if done, err := d.store.Answered(ctx, account, m.ID); err != nil {
		return out, err
	} else if done {
		out.State = store.TurnAnswered
		return out, nil
	}
	h, held, err := d.heldBy(ctx, account, m, time.Now())
	if err != nil {
		return out, err
	}
	if !held {
		if h.ID != 0 {
			state, err := d.store.TurnState(ctx, h.ID, m.ID)
			if state == store.TurnPassed {
				out.State = state
			}
			return out, err
		}
		return out, nil
	}
	out.Held = &connectors.BotHeld{Hold: h.ID, Target: h.Target, Session: h.Session, Topic: h.Topic}
	out.State = store.TurnWaiting
	return out, nil
}

// MessageLinkAs implements api.ConversationBackend: where a message of an
// archived chat opens in the platform's app; empty when the platform has none.
func (d *Daemon) MessageLinkAs(ctx context.Context, account, messageID string) (string, error) {
	if _, _, ok, err := d.store.MessageRef(ctx, messageID); err != nil || !ok {
		return "", err
	}
	t, _, err := d.botAccount(account)
	if err != nil {
		return "", err
	}
	linker, ok := t.inst.(connectors.BotLinker)
	if !ok {
		return "", nil
	}
	return linker.MessageLink(ctx, messageID)
}

// saidLater lists what the bot of account and its owner said after m in m's
// thread, latest 50, oldest first.
func (d *Daemon) saidLater(ctx context.Context, account string, m event.Message) ([]api.ConversationLater, error) {
	bots, err := d.botSenderIDs(ctx, account)
	if err != nil {
		return nil, err
	}
	msgs, err := d.store.ThreadBefore(ctx, m.ChatID, m.ThreadID, m.ID, m.TS, time.Now().Add(time.Minute), 200)
	if err != nil {
		return nil, err
	}
	var out []api.ConversationLater
	for _, l := range msgs {
		by := ""
		switch {
		case l.ID == m.ID:
		case slices.Contains(bots, l.Sender.PlatformUserID):
			by = "bot"
		case l.Sender.IsSelf:
			by = "owner"
		}
		if by != "" {
			out = append(out, api.ConversationLater{ID: l.ID, By: by, TS: l.TS.UTC().Format(time.RFC3339)})
		}
	}
	return out[max(0, len(out)-50):], nil
}

var _ api.ConversationBackend = (*Daemon)(nil)

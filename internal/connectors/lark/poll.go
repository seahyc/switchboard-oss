package lark

import (
	"context"
	"fmt"
	"time"

	larkcore "github.com/larksuite/oapi-sdk-go/v3/core"
	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"

	"github.com/seahyc/switchboard-oss/internal/event"
)

// The websocket only delivers events for chats the bot is in, so the user's own
// chats are covered by polling with the user token. Listing every chat's messages
// on every tick costs one API call per chat; at a few thousand chats that is a
// non-stop sweep of hundreds of thousands of calls a day.
//
// Lark can list chats ordered by last activity (sort_type=ByActiveTimeDesc). A
// chat that receives a message moves to the top, and chats with no activity keep
// their relative order below it. Comparing the first page of that list with the
// previous tick's tells which chats changed, so each tick costs two list calls
// (groups and p2p) plus one message-list call per changed chat.
//
// One case is invisible to the comparison: a chat that was already at the top and
// stays there. The first hotHeadCount chats after the changed prefix are therefore
// polled every tick. A slow reconcile sweep over every chat catches anything the
// comparison misses.
const (
	// pollInterval is how often the change check runs.
	pollInterval = 30 * time.Second
	// headPageSize is how many of the most recently active chats of each type the
	// change check compares. More chats than this changing in one tick is caught by
	// the reconcile sweep.
	headPageSize = 50
	// hotHeadCount is how many chats directly after the detected changed prefix are
	// polled anyway, because activity there doesn't change the order.
	hotHeadCount = 2
	// sweepInterval is how often every chat is polled, as a safety net.
	sweepInterval = 6 * time.Hour
	// sweepChatDelay paces the reconcile sweep so it doesn't burst the API.
	sweepChatDelay = 500 * time.Millisecond
)

// headChatTypes are the Lark chat types the change check lists. Listing p2p chats
// needs the user access token, which the poller always uses.
var headChatTypes = []string{"group", "p2p"}

// changedChats returns the chats in cur (the newest-first activity order of one
// page) that need polling, given prev (the same page on the previous tick).
//
// Chats with new activity all sit above every chat without it, and chats without
// activity keep their previous relative order. The changed prefix is the shortest
// cur[:k] such that cur[k:] is consistent with prev once the chats in cur[:k] are
// removed from it. The hot chats directly after the prefix are added, because a
// chat already at the top that gets more messages doesn't move. With no previous
// page every chat in cur is returned.
func changedChats(prev, cur []string, hot int) []string {
	if prev == nil {
		return append([]string(nil), cur...)
	}
	k := len(cur)
	for i := 0; i <= len(cur); i++ {
		if unchangedTail(prev, cur, i) {
			k = i
			break
		}
	}
	end := k + hot
	if end > len(cur) {
		end = len(cur)
	}
	return append([]string(nil), cur[:end]...)
}

// unchangedTail reports whether cur[k:] is what the page would look like if only
// the chats in cur[:k] had new activity since prev.
func unchangedTail(prev, cur []string, k int) bool {
	moved := make(map[string]bool, k)
	for _, id := range cur[:k] {
		moved[id] = true
	}
	inPrev := make(map[string]bool, len(prev))
	rest := make([]string, 0, len(prev))
	for _, id := range prev {
		inPrev[id] = true
		if !moved[id] {
			rest = append(rest, id)
		}
	}
	for j, id := range cur[k:] {
		if j < len(rest) {
			if rest[j] != id {
				return false
			}
			continue
		}
		// Past the end of the previous page: a chat that was below the old page
		// can follow, but a chat from the old page cannot reappear out of order.
		if inPrev[id] {
			return false
		}
	}
	return true
}

// pollLoop runs the change check every pollInterval, and the reconcile sweep
// every sweepInterval in its own goroutine.
func (c *Connector) pollLoop(ctx context.Context, out chan<- event.Message) {
	go c.sweepLoop(ctx, out)
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := c.pollChanged(ctx, out); err != nil {
				c.log.Warn("lark: change poll failed; will retry", "err", err)
			}
		}
	}
}

// pollChanged lists the most recently active chats of each type, works out which
// changed since the last tick, and lists new messages in those chats only.
func (c *Connector) pollChanged(ctx context.Context, out chan<- event.Message) error {
	opt, err := c.userOpt(ctx)
	if err != nil {
		return err
	}
	self := c.tokens.selfOpenID()

	var todo []chatRef
	queued := map[string]bool{}
	c.mu.Lock()
	for id, ch := range c.pending {
		todo = append(todo, ch)
		queued[id] = true
	}
	c.mu.Unlock()

	for _, typ := range headChatTypes {
		head, err := c.listHead(ctx, opt, typ)
		if err != nil {
			return err
		}
		ids := make([]string, len(head))
		byID := make(map[string]chatRef, len(head))
		for i, ch := range head {
			ids[i] = ch.id
			byID[ch.id] = ch
		}
		c.mu.Lock()
		prev := c.heads[typ]
		c.heads[typ] = ids
		c.mu.Unlock()
		for _, id := range changedChats(prev, ids, hotHeadCount) {
			if !queued[id] {
				todo = append(todo, byID[id])
				queued[id] = true
			}
		}
	}

	emitted, failed := 0, 0
	for _, ch := range todo {
		n, err := c.pollChat(ctx, opt, ch, self, out)
		emitted += n
		c.mu.Lock()
		if err != nil {
			// The order won't show this chat as changed again, so retry it next tick.
			c.pending[ch.id] = ch
			failed++
		} else {
			delete(c.pending, ch.id)
		}
		c.mu.Unlock()
		if err != nil && ctx.Err() != nil {
			return ctx.Err()
		}
	}
	if failed > 0 {
		c.log.Warn("lark: change poll had chat failures", "polled", len(todo), "failed", failed, "listed", emitted)
	} else if emitted > 0 {
		c.log.Debug("lark: change poll", "polled", len(todo), "listed", emitted)
	}
	return nil
}

// listHead returns the first headPageSize chats of one type, most recently active
// first. It also records each chat's type for chatTypeForChat.
func (c *Connector) listHead(ctx context.Context, opt larkcore.RequestOptionFunc, chatType string) ([]chatRef, error) {
	req := larkim.NewListChatReqBuilder().
		SortType(larkim.ListChatSortTypeByActiveTimeDesc).
		Types(chatType).
		PageSize(headPageSize).
		Build()
	resp, err := c.client.Im.Chat.List(ctx, req, opt)
	if err != nil {
		return nil, err
	}
	if !resp.Success() {
		return nil, fmt.Errorf("lark list %s chats by activity: code=%d msg=%s", chatType, resp.Code, resp.Msg)
	}
	head := make([]chatRef, 0, len(resp.Data.Items))
	for _, ch := range resp.Data.Items {
		head = append(head, chatRefFrom(ch))
	}
	c.rememberChatTypes(head)
	return head, nil
}

// pollChat lists a chat's messages since its watermark, emits them as live events
// and advances the watermark. A chat never polled before starts at pollFloor, the
// time the poller started, so nothing sent while it was running is skipped.
func (c *Connector) pollChat(ctx context.Context, opt larkcore.RequestOptionFunc, ch chatRef, self string, out chan<- event.Message) (int, error) {
	c.mu.Lock()
	since := c.watermarks[ch.id]
	if since.IsZero() {
		since = c.pollFloor
	}
	c.mu.Unlock()
	if since.IsZero() {
		since = c.now().Add(-pollInterval)
	}
	latest := since
	n := 0
	emitFn := func(m event.Message) {
		c.emit(ctx, out, m)
		n++
		if m.TS.After(latest) {
			latest = m.TS
		}
	}
	if err := c.listMessages(ctx, opt, ch.id, ch.chatType, since, event.SourceLive, self, emitFn); err != nil {
		return n, err
	}
	c.mu.Lock()
	if latest.After(c.watermarks[ch.id]) {
		c.watermarks[ch.id] = latest
	}
	c.mu.Unlock()
	return n, nil
}

// sweepLoop polls every chat once per sweepInterval.
func (c *Connector) sweepLoop(ctx context.Context, out chan<- event.Message) {
	ticker := time.NewTicker(sweepInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.sweepOnce(ctx, out)
		}
	}
}

// sweepOnce polls every known chat, paced by sweepChatDelay.
func (c *Connector) sweepOnce(ctx context.Context, out chan<- event.Message) {
	start := c.now()
	opt, err := c.userOpt(ctx)
	if err != nil {
		c.log.Warn("lark: reconcile sweep skipped", "err", err)
		return
	}
	chats, err := c.allChats(ctx, opt)
	if err != nil {
		c.log.Warn("lark: reconcile sweep could not list chats", "err", err)
		return
	}
	self := c.tokens.selfOpenID()
	emitted, failed := 0, 0
	for i, ch := range chats {
		if i > 0 {
			select {
			case <-ctx.Done():
				return
			case <-time.After(sweepChatDelay):
			}
		}
		n, err := c.pollChat(ctx, opt, ch, self, out)
		emitted += n
		if err != nil {
			failed++
		}
	}
	c.log.Info("lark: reconcile sweep done", "chats", len(chats), "failed", failed,
		"listed", emitted, "duration", c.now().Sub(start).Round(time.Second).String())
}

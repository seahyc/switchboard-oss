package lark

import (
	"context"
	"fmt"

	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"

	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/event"
)

// threadFetchPage is how many of a thread's latest messages FetchThread reads.
const threadFetchPage = 50

// FetchThread implements connectors.ThreadFetcher: the latest messages of a
// Lark thread (up to threadFetchPage), mapped like a backfill, oldest first.
// It reads as the bot first and falls back to the user token. Live events miss
// some thread replies (another app's replies in a group, say), so a reader of
// the thread asks Lark for it rather than trust the archive alone.
func (c *Connector) FetchThread(ctx context.Context, chatID, threadID string) ([]event.Message, error) {
	req := larkim.NewListMessageReqBuilder().
		ContainerIdType("thread").
		ContainerId(threadID).
		SortType("ByCreateTimeDesc").
		PageSize(threadFetchPage).
		Build()
	resp, err := c.client.Im.Message.List(ctx, req)
	if err != nil || resp == nil || !resp.Success() || resp.Data == nil {
		botErr := err
		if botErr == nil && resp != nil {
			botErr = fmt.Errorf("code=%d msg=%s", resp.Code, resp.Msg)
		}
		opt, uerr := c.userOpt(ctx)
		if uerr != nil {
			return nil, fmt.Errorf("lark list thread %s: as bot: %v; no user token: %w", threadID, botErr, uerr)
		}
		resp, err = c.client.Im.Message.List(ctx, req, opt)
		if err != nil {
			return nil, fmt.Errorf("lark list thread %s: %w", threadID, err)
		}
		if !resp.Success() || resp.Data == nil {
			return nil, fmt.Errorf("lark list thread %s: as bot: %v; as user: code=%d msg=%s", threadID, botErr, resp.Code, resp.Msg)
		}
	}
	chatType := event.ChatGroup
	c.mu.Lock()
	if t, ok := c.chatTypes[stripPrefix(chatID)]; ok {
		chatType = t
	}
	c.mu.Unlock()
	self := c.tokens.selfOpenID()
	out := make([]event.Message, 0, len(resp.Data.Items))
	for i := len(resp.Data.Items) - 1; i >= 0; i-- {
		m, ok := mapListedMessage(resp.Data.Items[i], chatType, self, c.now().UTC())
		if !ok || (m.ChatID != "" && m.ChatID != chatID) {
			continue
		}
		m.Source = event.SourceBackfill
		out = append(out, m)
	}
	return out, nil
}

var _ connectors.ThreadFetcher = (*Connector)(nil)

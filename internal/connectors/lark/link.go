package lark

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"regexp"

	larkcore "github.com/larksuite/oapi-sdk-go/v3/core"
)

var position = regexp.MustCompile(`^-?\d+$`)

// MessageLink implements connectors.BotLinker: an applink that opens the
// message in its thread, or in its chat when it is in none.
func (c *Connector) MessageLink(ctx context.Context, msgID string) (string, error) {
	resp, err := c.client.Get(ctx, "/open-apis/im/v1/messages/"+url.PathEscape(stripPrefix(msgID)), nil, larkcore.AccessTokenTypeTenant)
	if err != nil {
		return "", fmt.Errorf("lark message link: %w", err)
	}
	return messageLink(resp.RawBody)
}

func messageLink(body []byte) (string, error) {
	var out struct {
		Code int    `json:"code"`
		Msg  string `json:"msg"`
		Data struct {
			Items []struct {
				ChatID         string `json:"chat_id"`
				ThreadID       string `json:"thread_id"`
				Position       string `json:"message_position"`
				ThreadPosition string `json:"thread_message_position"`
			} `json:"items"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		return "", fmt.Errorf("lark message link: %w", err)
	}
	if out.Code != 0 || len(out.Data.Items) == 0 {
		return "", fmt.Errorf("lark message link: %w", &larkRefused{out.Code, out.Msg})
	}
	m := out.Data.Items[0]
	q := url.Values{}
	path := "/client/chat/open"
	switch {
	case m.ChatID == "":
		return "", nil
	case m.ThreadID != "" && position.MatchString(m.ThreadPosition):
		// Both spellings: the desktop and the phone app read different ones.
		path = "/client/thread/open"
		for _, k := range []string{"openthreadid", "open_thread_id"} {
			q.Set(k, m.ThreadID)
		}
		for _, k := range []string{"openchatid", "open_chat_id"} {
			q.Set(k, m.ChatID)
		}
		q.Set("thread_position", m.ThreadPosition)
	default:
		q.Set("openChatId", m.ChatID)
		if position.MatchString(m.Position) {
			q.Set("position", m.Position)
		}
	}
	return "https://applink.larksuite.com" + path + "?" + q.Encode(), nil
}

package lark

// Documents and Bases the app's bot follows (internal/connectors/larkdocs). The
// app's connection carries their drive events; this file hands those on, hands
// on the text of messages addressed to the bot (a share notice carries the
// file's link), and makes the Open API calls the larkdocs connector needs, as
// the app or as the user.

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	larkcore "github.com/larksuite/oapi-sdk-go/v3/core"
	larkevent "github.com/larksuite/oapi-sdk-go/v3/event"
	"github.com/larksuite/oapi-sdk-go/v3/event/dispatcher"
)

// SetDocEvents registers where drive events of the given types go, and where the
// text of messages addressed to the bot goes (to follow linked files). Call
// before Connect.
func (c *Connector) SetDocEvents(types []string, fn func(eventType string, body []byte), links func(text, senderID string)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.docEvents = map[string]func([]byte){}
	for _, t := range types {
		t := t
		c.docEvents[t] = func(b []byte) { fn(t, b) }
	}
	c.docLinks = links
}

func (c *Connector) registerDocEvents(d *dispatcher.EventDispatcher) {
	c.mu.Lock()
	handlers := c.docEvents
	c.mu.Unlock()
	for t, fn := range handlers {
		fn := fn
		t := t
		d.OnCustomizedEvent(t, func(_ context.Context, req *larkevent.EventReq) error {
			c.log.Info("lark doc event", "type", t)
			fn(req.Body)
			return nil
		})
	}
}

func (c *Connector) followDocLinks(text, senderID string) {
	c.mu.Lock()
	fn := c.docLinks
	c.mu.Unlock()
	if fn != nil && text != "" {
		fn(text, senderID)
	}
}

// DocsCall makes one Open API call for the larkdocs connector and returns the
// answer's data. A non-zero Lark code is returned as RefusedError.
func (c *Connector) DocsCall(ctx context.Context, method, path string, query map[string]string, body any, asUser bool) (json.RawMessage, error) {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	qp := larkcore.QueryParams{}
	for k, v := range query {
		qp[k] = []string{v}
	}
	req := &larkcore.ApiReq{HttpMethod: method, ApiPath: path, Body: body, QueryParams: qp,
		SupportedAccessTokenTypes: []larkcore.AccessTokenType{larkcore.AccessTokenTypeTenant}}
	var opts []larkcore.RequestOptionFunc
	if asUser {
		opt, err := c.userOpt(ctx)
		if err != nil {
			return nil, fmt.Errorf("lark docs: user token: %w", err)
		}
		req.SupportedAccessTokenTypes = []larkcore.AccessTokenType{larkcore.AccessTokenTypeUser}
		opts = append(opts, opt)
	}
	resp, err := c.client.Do(ctx, req, opts...)
	if err != nil {
		return nil, fmt.Errorf("lark docs: %w", err)
	}
	var answer struct {
		Code int             `json:"code"`
		Msg  string          `json:"msg"`
		Data json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(resp.RawBody, &answer); err != nil {
		return nil, fmt.Errorf("lark docs: HTTP %d, no JSON answer", resp.StatusCode)
	}
	if answer.Code != 0 {
		return nil, &RefusedError{Code: answer.Code, Msg: answer.Msg}
	}
	return answer.Data, nil
}

// RefusedError is Lark's refusal of a call (a non-zero code).
type RefusedError struct {
	Code int
	Msg  string
}

func (e *RefusedError) Error() string {
	return fmt.Sprintf("lark refused: code=%d msg=%s", e.Code, e.Msg)
}

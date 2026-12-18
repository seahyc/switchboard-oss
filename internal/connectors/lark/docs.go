package lark

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"regexp"

	larkcore "github.com/larksuite/oapi-sdk-go/v3/core"
)

// Reading the text of Lark documents that messages link to, with the user's
// token, so the text is searchable with the message (internal/extract).

// ErrDocNoAccess means the user cannot read the document, or it is a kind
// with no text export here (sheets, bitables, old docs).
var ErrDocNoAccess = errors.New("lark: document not readable")

// docLink matches Lark and Feishu links to new documents and wiki pages.
var docLink = regexp.MustCompile(`https://[A-Za-z0-9.-]+\.(?:larksuite\.com|feishu\.cn|larkoffice\.com)/(docx|wiki)/([A-Za-z0-9]{20,})`)

// DocLinks returns the document links in text as "docx:<token>" or
// "wiki:<token>", in order, without repeats.
func DocLinks(text string, max int) []string {
	var out []string
	seen := map[string]bool{}
	for _, m := range docLink.FindAllStringSubmatch(text, -1) {
		k := m[1] + ":" + m[2]
		if !seen[k] {
			seen[k] = true
			out = append(out, k)
			if len(out) >= max {
				break
			}
		}
	}
	return out
}

// DocText returns a document's title and plain text. kind is "docx" or "wiki".
func (c *Connector) DocText(ctx context.Context, kind, token string) (title, text string, err error) {
	opt, err := c.userOpt(ctx)
	if err != nil {
		return "", "", fmt.Errorf("lark doc: token: %w", err)
	}
	return c.docText(ctx, larkcore.AccessTokenTypeUser, opt, kind, token)
}

// BotDocText implements connectors.BotDocReader: a document read as the
// connector's bot (the Lark app). It only sees documents the app can open:
// shared with the bot, or with a chat it is in. The same "docx" and "wiki"
// kinds as DocText.
func (c *Connector) BotDocText(ctx context.Context, kind, token string) (title, text string, err error) {
	return c.docText(ctx, larkcore.AccessTokenTypeTenant, nil, kind, token)
}

func (c *Connector) docText(ctx context.Context, tokenType larkcore.AccessTokenType, opt larkcore.RequestOptionFunc, kind, token string) (title, text string, err error) {
	if kind == "wiki" {
		var node struct {
			Node struct {
				ObjType  string `json:"obj_type"`
				ObjToken string `json:"obj_token"`
				Title    string `json:"title"`
			} `json:"node"`
		}
		if err := c.getJSON(ctx, "/open-apis/wiki/v2/spaces/get_node?token="+url.QueryEscape(token), tokenType, opt, &node); err != nil {
			return "", "", err
		}
		if node.Node.ObjType != "docx" {
			return node.Node.Title, "", ErrDocNoAccess
		}
		title, token = node.Node.Title, node.Node.ObjToken
	} else if kind != "docx" {
		return "", "", ErrDocNoAccess
	}
	if title == "" {
		var doc struct {
			Document struct {
				Title string `json:"title"`
			} `json:"document"`
		}
		if err := c.getJSON(ctx, "/open-apis/docx/v1/documents/"+url.PathEscape(token), tokenType, opt, &doc); err != nil {
			return "", "", err
		}
		title = doc.Document.Title
	}
	var raw struct {
		Content string `json:"content"`
	}
	if err := c.getJSON(ctx, "/open-apis/docx/v1/documents/"+url.PathEscape(token)+"/raw_content", tokenType, opt, &raw); err != nil {
		return title, "", err
	}
	return title, raw.Content, nil
}

func (c *Connector) getJSON(ctx context.Context, path string, tokenType larkcore.AccessTokenType, opt larkcore.RequestOptionFunc, data any) error {
	var opts []larkcore.RequestOptionFunc
	if opt != nil {
		opts = append(opts, opt)
	}
	resp, err := c.client.Get(ctx, path, nil, tokenType, opts...)
	if err != nil {
		return fmt.Errorf("lark doc request: %w", err)
	}
	var out struct {
		Code int             `json:"code"`
		Msg  string          `json:"msg"`
		Data json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(resp.RawBody, &out); err != nil {
		return fmt.Errorf("lark doc decode (status=%d): %w", resp.StatusCode, err)
	}
	switch {
	case out.Code == 0:
		return json.Unmarshal(out.Data, data)
	case resp.StatusCode == 403 || resp.StatusCode == 404 || out.Code == 1770032 || out.Code == 1770002 || out.Code == 131006 || out.Code == 99991679 || out.Code == 99991672:
		// forbidden, not found, or the token lacks the document scope
		return fmt.Errorf("%w (code=%d %s)", ErrDocNoAccess, out.Code, out.Msg)
	}
	return fmt.Errorf("lark doc: code=%d msg=%q", out.Code, out.Msg)
}

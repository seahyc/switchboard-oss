package lark

import (
	"encoding/json"
	"strings"

	"github.com/seahyc/switchboard-oss/internal/event"
)

// parsedContent is the normalized result of decoding a Lark message `content`
// JSON blob for a given msg_type. It is the bridge between Lark's many
// per-type content shapes and the canonical event fields.
type parsedContent struct {
	Text        string
	Attachments []event.Attachment
	Card        json.RawMessage // set only for interactive (card) messages
}

// kindForMsgType maps a Lark message type to the canonical event.Kind.
// Lark msg_type values: text, post, image, file, audio, media, sticker,
// interactive, share_chat, share_user, system, location, todo, calendar ...
func kindForMsgType(msgType string) string {
	switch msgType {
	case "text", "post", msgTypeMergeForward:
		return event.KindText
	case "image", "file", "audio", "media", "video":
		return event.KindMedia
	case "sticker":
		return event.KindSticker
	case "interactive":
		return event.KindCard
	case "system":
		return event.KindSystem
	default:
		// share_chat, share_user, location, todo, calendar, etc. — preserved as
		// system-ish text; the raw payload is always retained on the event.
		return event.KindSystem
	}
}

// parseContent decodes a Lark message content blob into canonical fields.
// It never errors fatally: on malformed JSON it falls back to the raw string as
// text so capture is lossless (the original is also kept in event.Raw).
func parseContent(msgType, content string) parsedContent {
	content = strings.TrimSpace(content)
	if content == "" {
		return parsedContent{}
	}
	switch msgType {
	case "text":
		var c struct {
			Text string `json:"text"`
		}
		if err := json.Unmarshal([]byte(content), &c); err != nil {
			return parsedContent{Text: content}
		}
		return parsedContent{Text: c.Text}

	case "post":
		return parsedContent{Text: parsePostText(content)}

	case "image":
		var c struct {
			ImageKey string `json:"image_key"`
		}
		_ = json.Unmarshal([]byte(content), &c)
		return parsedContent{Attachments: []event.Attachment{{
			Type: "image",
			Ref:  c.ImageKey,
		}}}

	case "file":
		var c struct {
			FileKey  string `json:"file_key"`
			FileName string `json:"file_name"`
		}
		_ = json.Unmarshal([]byte(content), &c)
		return parsedContent{Attachments: []event.Attachment{{
			Type: "file",
			Ref:  c.FileKey,
			Name: c.FileName,
		}}}

	case "audio":
		var c struct {
			FileKey string `json:"file_key"`
		}
		_ = json.Unmarshal([]byte(content), &c)
		return parsedContent{Attachments: []event.Attachment{{
			Type: "audio",
			Ref:  c.FileKey,
		}}}

	case "media", "video":
		var c struct {
			FileKey  string `json:"file_key"`
			ImageKey string `json:"image_key"`
			FileName string `json:"file_name"`
		}
		_ = json.Unmarshal([]byte(content), &c)
		return parsedContent{Attachments: []event.Attachment{{
			Type: "video",
			Ref:  c.FileKey,
			Name: c.FileName,
		}}}

	case "sticker":
		var c struct {
			FileKey string `json:"file_key"`
		}
		_ = json.Unmarshal([]byte(content), &c)
		return parsedContent{Attachments: []event.Attachment{{
			Type: "sticker",
			Ref:  c.FileKey,
		}}}

	case "interactive":
		// The whole content blob IS the card definition. Preserve it verbatim so
		// the agent can re-render/act on it; surface any header title as text.
		// BUT Lark returns a PLAIN-STRING content for some interactive messages
		// (e.g. a recalled card → "This message was recalled"), which is NOT
		// valid JSON. Never stuff a non-JSON string into a json.RawMessage — that
		// breaks event marshaling/ingest. Only set Card when content is real JSON.
		if json.Valid([]byte(content)) {
			return parsedContent{
				Text: CardText(content),
				Card: json.RawMessage(content),
			}
		}
		return parsedContent{Text: content}

	case "share_chat":
		var c struct {
			ChatID string `json:"chat_id"`
		}
		_ = json.Unmarshal([]byte(content), &c)
		return parsedContent{Text: "[shared chat " + c.ChatID + "]"}

	case "share_user":
		var c struct {
			UserID string `json:"user_id"`
		}
		_ = json.Unmarshal([]byte(content), &c)
		return parsedContent{Text: "[shared user " + c.UserID + "]"}

	case msgTypeMergeForward:
		// The content is only Lark's placeholder; the connector reads the
		// forwarded messages and replaces this (mergeforward.go).
		return parsedContent{Text: mergeForwardPlaceholder}

	default:
		return parsedContent{}
	}
}

// parsePostText flattens a Lark rich-text "post" body into plain text.
// Shape: {"title":"..","content":[[{"tag":"text","text":".."}, ...], ...]}.
func parsePostText(content string) string {
	var p struct {
		Title   string `json:"title"`
		Content [][]struct {
			Tag      string `json:"tag"`
			Text     string `json:"text"`
			UserID   string `json:"user_id"`
			UserName string `json:"user_name"`
			Href     string `json:"href"`
		} `json:"content"`
	}
	if err := json.Unmarshal([]byte(content), &p); err != nil {
		return content
	}
	var b strings.Builder
	if p.Title != "" {
		b.WriteString(p.Title)
		b.WriteString("\n")
	}
	for _, line := range p.Content {
		for _, el := range line {
			switch el.Tag {
			case "text":
				b.WriteString(el.Text)
			case "a":
				if el.Text != "" {
					b.WriteString(el.Text)
				} else {
					b.WriteString(el.Href)
				}
			case "at":
				name := el.UserName
				if name == "" {
					name = el.UserID
				}
				b.WriteString("@" + name)
			case "img", "media":
				// non-text element; skip in the text flattening.
			default:
				b.WriteString(el.Text)
			}
		}
		b.WriteString("\n")
	}
	return strings.TrimRight(b.String(), "\n")
}

// CardText is the readable text of an interactive card: its title, then one
// line per element (a row of a listed card), so a reader of the archive or the
// bot inbox sees what the card says. It reads both shapes Lark uses: the card
// as sent ({"header":{"title":{"content":..}},"elements":[{..}]}, or schema
// 2.0's "body":{"elements":..}) and the card as Lark lists or delivers it to
// others ({"title":"..","elements":[[{"tag":"text","text":".."}]]}). Empty
// when the content is not a card or says nothing.
func CardText(content string) string {
	var c map[string]any
	if err := json.Unmarshal([]byte(content), &c); err != nil {
		return ""
	}
	var lines []string
	add := func(s string) {
		if s = strings.Join(strings.Fields(s), " "); s != "" {
			lines = append(lines, s)
		}
	}
	if t, ok := c["title"].(string); ok {
		add(t)
	} else if h, ok := c["header"].(map[string]any); ok {
		var parts []string
		cardStrings(h["title"], &parts)
		add(strings.Join(parts, " "))
	}
	elements := c["elements"]
	if body, ok := c["body"].(map[string]any); ok && elements == nil {
		elements = body["elements"]
	}
	if i18n, ok := c["i18n_elements"].(map[string]any); ok && elements == nil {
		for _, lang := range []string{"en_us", "zh_cn", "ja_jp"} {
			if e, ok := i18n[lang]; ok {
				elements = e
				break
			}
		}
	}
	if list, ok := elements.([]any); ok {
		for _, e := range list {
			var parts []string
			cardStrings(e, &parts)
			add(strings.Join(parts, " "))
		}
	}
	return strings.Join(lines, "\n")
}

// cardKeys are the keys whose values hold a card's readable text, in reading
// order (a fixed order: Go maps have none).
var cardKeys = []string{"title", "text", "content", "elements", "fields", "columns", "actions", "extra", "header"}

// cardStrings appends the readable strings under n: the string values of a
// "text" or "content" key (a "title" string too), depth first.
func cardStrings(n any, out *[]string) {
	switch x := n.(type) {
	case []any:
		for _, e := range x {
			cardStrings(e, out)
		}
	case map[string]any:
		if tag, _ := x["tag"].(string); tag == "img" || tag == "image" {
			if alt, ok := x["alt"]; ok {
				cardStrings(alt, out)
			}
			return
		}
		if tag, _ := x["tag"].(string); tag == "at" {
			if name, _ := x["user_name"].(string); name != "" {
				*out = append(*out, "@"+name)
			}
			return
		}
		for _, k := range cardKeys {
			v, ok := x[k]
			if !ok {
				continue
			}
			if s, ok := v.(string); ok {
				if k == "text" || k == "content" || k == "title" {
					if s = strings.TrimSpace(s); s != "" {
						*out = append(*out, s)
					}
				}
				continue
			}
			cardStrings(v, out)
		}
	}
}

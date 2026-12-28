package larkdocs

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
)

// Ids. Lark's event ids are global, so every message is stored once.
//
//	chat     larkdocs:<file token>
//	event    larkdocs:<event id>[:<record id>]
//	follow   larkdocs:follow:<file token>:<status>:<unix seconds>
//	comment  larkdocs:comment:<file token>:<comment id>, larkdocs:reply:<file token>:<reply id> (see CommentRoot)
func chatID(token string) string { return event.PlatformLarkDocs + ":" + token }

// ChatToken returns the file token of a larkdocs chat id, or "".
func ChatToken(chat string) string {
	t, ok := strings.CutPrefix(chat, event.PlatformLarkDocs+":")
	if !ok || strings.Contains(t, ":") {
		return ""
	}
	return t
}

// Change is one field that changed.
type Change struct {
	Field   string `json:"field"`
	FieldID string `json:"field_id,omitempty"`
	From    string `json:"from"`
	To      string `json:"to"`
}

// Raw is a larkdocs event's raw payload: what happened, in plain fields a
// watcher can match, and Lark's own event.
type Raw struct {
	// Type: record_changed, field_changed, edited, title_changed, member_added,
	// comment, follow.
	Type      string `json:"type"`
	EventType string `json:"event_type,omitempty"`
	FileToken string `json:"file_token"`
	FileType  string `json:"file_type"`
	Title     string `json:"title,omitempty"`
	URL       string `json:"url,omitempty"`
	// Base records and fields.
	TableID   string            `json:"table_id,omitempty"`
	TableName string            `json:"table_name,omitempty"`
	RecordID  string            `json:"record_id,omitempty"`
	Action    string            `json:"action,omitempty"` // record_added | record_edited | record_deleted | field_added | …
	Changes   []Change          `json:"changes,omitempty"`
	Fields    map[string]string `json:"fields,omitempty"` // the record's current fields, by name
	// Comments.
	CommentID string `json:"comment_id,omitempty"`
	ReplyID   string `json:"reply_id,omitempty"`
	Mentioned bool   `json:"mentioned,omitempty"` // the comment mentions the bot
	Quote     string `json:"quote,omitempty"`
	// Collaborators added (open_ids and chat ids).
	Members []string `json:"members,omitempty"`
	// Follow events: on | refused | error, and how (app | user).
	Follow string `json:"follow,omitempty"`
	Via    string `json:"via,omitempty"`
	Error  string `json:"error,omitempty"`

	Operator     string          `json:"operator,omitempty"` // open_id
	OperatorName string          `json:"operator_name,omitempty"`
	Event        json.RawMessage `json:"event,omitempty"`
}

type envelope struct {
	Header struct {
		EventID    string `json:"event_id"`
		EventType  string `json:"event_type"`
		CreateTime string `json:"create_time"`
	} `json:"header"`
	Event json.RawMessage `json:"event"`
}

type userID struct {
	OpenID string `json:"open_id"`
}

type valueItem struct {
	FieldID    string `json:"field_id"`
	FieldValue string `json:"field_value"`
}

type docEvent struct {
	FileToken   string   `json:"file_token"`
	FileType    string   `json:"file_type"`
	TableID     string   `json:"table_id"`
	OperatorID  userID   `json:"operator_id"`
	OperatorIDs []userID `json:"operator_id_list"`
	UserList    []userID `json:"user_list"`
	ChatList    []string `json:"chat_list"`
	UpdateTime  int64    `json:"update_time"`
	ActionList  json.RawMessage
	CommentID   string `json:"comment_id"`
	ReplyID     string `json:"reply_id"`
	IsMentioned bool   `json:"is_mentioned"`
	NoticeMeta  *struct {
		FileToken  string `json:"file_token"`
		FileType   string `json:"file_type"`
		FromUserID userID `json:"from_user_id"`
		NoticeType string `json:"notice_type"`
		Timestamp  string `json:"timestamp"`
	} `json:"notice_meta"`
}

func (d *docEvent) UnmarshalJSON(b []byte) error {
	type plain docEvent
	var p struct {
		plain
		ActionList json.RawMessage `json:"action_list"`
	}
	if err := json.Unmarshal(b, &p); err != nil {
		return err
	}
	*d = docEvent(p.plain)
	d.ActionList = p.ActionList
	return nil
}

// toMessages turns one received event into messages.
func (c *Connector) toMessages(ctx context.Context, q queued) []event.Message {
	var env envelope
	if json.Unmarshal(q.body, &env) != nil {
		c.log.Warn("larkdocs: event unreadable", "type", q.typ)
		return nil
	}
	inner := env.Event
	if len(inner) == 0 {
		inner = q.body
	}
	var ev docEvent
	if json.Unmarshal(inner, &ev) != nil {
		c.log.Warn("larkdocs: event body unreadable", "type", q.typ)
		return nil
	}
	typ := env.Header.EventType
	if typ == "" {
		typ = q.typ
	}
	if env.Header.EventID == "" {
		c.log.Warn("larkdocs: event without id", "type", typ)
		return nil
	}
	at := q.at
	if ms, err := strconv.ParseInt(env.Header.CreateTime, 10, 64); err == nil && ms > 0 {
		at = time.UnixMilli(ms).UTC()
	}
	if ev.NoticeMeta != nil && ev.FileToken == "" {
		ev.FileToken, ev.FileType = ev.NoticeMeta.FileToken, ev.NoticeMeta.FileType
		ev.OperatorID = ev.NoticeMeta.FromUserID
	}
	if ev.FileToken == "" {
		return nil
	}
	if ev.OperatorID.OpenID == "" && len(ev.OperatorIDs) > 0 {
		ev.OperatorID = ev.OperatorIDs[0]
	}
	f := c.fileInfo(ctx, ev.FileToken, ev.FileType)
	base := Raw{EventType: typ, FileToken: ev.FileToken, FileType: ev.FileType, Title: f.Title, URL: f.URL,
		Operator: ev.OperatorID.OpenID, Event: append(json.RawMessage(nil), inner...)}
	base.OperatorName = c.name(ctx, base.Operator)
	id := event.PlatformLarkDocs + ":" + env.Header.EventID
	switch typ {
	case EventRecordChanged:
		return c.recordMessages(ctx, id, at, ev, base)
	case EventFieldChanged:
		base.Type, base.TableID = "field_changed", ev.TableID
		t := c.table(ctx, ev.FileToken, ev.TableID)
		base.TableName = t.name
		var acts []struct {
			Action string          `json:"action"`
			Before json.RawMessage `json:"before_value"`
			After  json.RawMessage `json:"after_value"`
		}
		_ = json.Unmarshal(ev.ActionList, &acts)
		var lines []string
		for _, a := range acts {
			bn, an := fieldName(a.Before), fieldName(a.After)
			base.Action = a.Action
			switch {
			case bn != "" && an != "" && bn != an:
				lines = append(lines, fmt.Sprintf("%s: field %q renamed to %q", a.Action, bn, an))
				base.Changes = append(base.Changes, Change{Field: an, From: bn, To: an})
			default:
				lines = append(lines, fmt.Sprintf("%s: field %q", a.Action, firstNonEmpty(an, bn)))
			}
		}
		return []event.Message{c.message(id, at, base, fmt.Sprintf("%s changed the fields of %s", c.who(base), c.where(base)), lines)}
	case EventEdited:
		base.Type = "edited"
		return []event.Message{c.message(id, at, base, fmt.Sprintf("%s edited %s", c.who(base), c.where(base)), nil)}
	case EventTitleUpdated:
		base.Type = "title_changed"
		c.forgetTitle(ev.FileToken)
		f = c.fileInfo(ctx, ev.FileToken, ev.FileType)
		base.Title, base.URL = f.Title, f.URL
		return []event.Message{c.message(id, at, base, fmt.Sprintf("%s renamed %s", c.who(base), c.where(base)), nil)}
	case EventMemberAdded:
		base.Type = "member_added"
		var names []string
		for _, u := range ev.UserList {
			base.Members = append(base.Members, u.OpenID)
			n := u.OpenID
			if nm := c.name(ctx, u.OpenID); nm != "" {
				n = nm
			}
			names = append(names, n)
		}
		base.Members = append(base.Members, ev.ChatList...)
		names = append(names, ev.ChatList...)
		return []event.Message{c.message(id, at, base, fmt.Sprintf("%s added %s to %s", c.who(base), strings.Join(names, ", "), c.where(base)), nil)}
	case EventCommentNotice:
		base.Type, base.CommentID, base.ReplyID, base.Mentioned = "comment", ev.CommentID, ev.ReplyID, ev.IsMentioned
		cm := c.commentText(ctx, ev.FileToken, ev.FileType, ev.CommentID, ev.ReplyID)
		text, quote := cm.text, cm.quote
		base.Quote = clip(quote, maxValue)
		if cm.record != "" {
			// A comment on a Base record: point at the record, like a record change does.
			base.TableID, base.RecordID = cm.table, cm.record
			if base.URL != "" {
				base.URL = withRecord(base.URL, cm.table, cm.record)
			}
		}
		// A comment that mentions the bot is the bot being asked: follow the file.
		c.mu.Lock()
		if fl := c.state.Follows[ev.FileToken]; fl == nil || fl.Status != "on" {
			c.follows = append(c.follows, followReq{token: ev.FileToken, typ: ev.FileType, by: base.Operator, via: "comment"})
		}
		c.mu.Unlock()
		lines := []string{}
		if quote != "" {
			lines = append(lines, "On: "+clip(quote, 200))
		}
		if text != "" {
			lines = append(lines, text)
		}
		if ev.ReplyID != "" {
			// The same id as when the thread is read (FetchThread), so a reply is stored once.
			id = ReplyMessageID(ev.FileToken, ev.ReplyID)
		}
		m := c.message(id, at, base, fmt.Sprintf("%s commented in %s", c.who(base), c.where(base)), lines)
		m.Kind = event.KindText
		if ev.CommentID != "" {
			m.ReplyTo, m.ThreadID = CommentRoot(ev.FileToken, ev.CommentID), ev.CommentID
		}
		return []event.Message{m}
	}
	return nil
}

func (c *Connector) recordMessages(ctx context.Context, id string, at time.Time, ev docEvent, base Raw) []event.Message {
	base.Type, base.TableID = "record_changed", ev.TableID
	t := c.table(ctx, ev.FileToken, ev.TableID)
	base.TableName = t.name
	var acts []struct {
		RecordID string      `json:"record_id"`
		Action   string      `json:"action"`
		Before   []valueItem `json:"before_value"`
		After    []valueItem `json:"after_value"`
	}
	if err := json.Unmarshal(ev.ActionList, &acts); err != nil {
		c.log.Warn("larkdocs: record actions unreadable", "err", err)
		return nil
	}
	if len(acts) > maxRecordsPerEvent {
		acts = acts[:maxRecordsPerEvent]
	}
	var out []event.Message
	for _, a := range acts {
		r := base
		r.RecordID, r.Action, r.Changes = a.RecordID, a.Action, nil
		before := map[string]string{}
		for _, v := range a.Before {
			before[v.FieldID] = fieldValue(v.FieldValue, t.fields[v.FieldID])
		}
		ids := map[string]bool{}
		for _, v := range a.After {
			ids[v.FieldID] = true
			to := fieldValue(v.FieldValue, t.fields[v.FieldID])
			if before[v.FieldID] == to {
				continue
			}
			r.Changes = append(r.Changes, Change{Field: firstNonEmpty(t.fields[v.FieldID].name, v.FieldID), FieldID: v.FieldID, From: clip(before[v.FieldID], maxValue), To: clip(to, maxValue)})
		}
		for _, v := range a.Before {
			if !ids[v.FieldID] && before[v.FieldID] != "" {
				r.Changes = append(r.Changes, Change{Field: firstNonEmpty(t.fields[v.FieldID].name, v.FieldID), FieldID: v.FieldID, From: clip(before[v.FieldID], maxValue)})
			}
		}
		if a.Action != "record_deleted" {
			r.Fields = c.record(ctx, ev.FileToken, ev.TableID, a.RecordID)
		}
		if r.URL != "" && a.RecordID != "" {
			r.URL = withRecord(r.URL, ev.TableID, a.RecordID)
		}
		verb := map[string]string{"record_added": "added", "record_deleted": "deleted"}[a.Action]
		if verb == "" {
			verb = "edited"
		}
		var lines []string
		for _, ch := range r.Changes {
			lines = append(lines, fmt.Sprintf("%s: %s → %s", ch.Field, show(ch.From), show(ch.To)))
		}
		title := r.Fields[firstFieldName(t)]
		head := fmt.Sprintf("%s %s a record in %s", c.who(r), verb, c.where(r))
		if title != "" {
			head = fmt.Sprintf("%s %s %q in %s", c.who(r), verb, clip(title, 120), c.where(r))
		}
		mid := id
		if len(acts) > 1 || a.RecordID != "" {
			mid = id + ":" + a.RecordID
		}
		out = append(out, c.message(mid, at, r, head, lines))
	}
	return out
}

// message builds one canonical message.
func (c *Connector) message(id string, at time.Time, r Raw, head string, lines []string) event.Message {
	text := head
	if len(lines) > 0 {
		text += "\n" + strings.Join(lines, "\n")
	}
	if r.URL != "" {
		text += "\n" + r.URL
	}
	raw, _ := json.Marshal(r)
	botID := ""
	if c.cfg.BotOpenID != nil {
		botID = c.cfg.BotOpenID(context.Background())
	}
	return event.Message{
		ID:         id,
		Platform:   event.PlatformLarkDocs,
		AccountID:  c.AccountID(),
		ChatID:     chatID(r.FileToken),
		ChatType:   event.ChatDoc,
		Sender:     event.Sender{PlatformUserID: r.Operator, DisplayName: r.OperatorName, IsSelf: r.Operator != "" && r.Operator == botID},
		TS:         at,
		Kind:       event.KindSystem,
		Text:       text,
		Source:     event.SourceLive,
		IngestedAt: c.now().UTC(),
		Raw:        raw,
	}
}

func (c *Connector) followMessage(ctx context.Context, token string, f Follow, via string, at time.Time) event.Message {
	r := Raw{Type: "follow", FileToken: token, FileType: f.Type, Title: f.Title, URL: f.URL, Follow: f.Status, Via: f.Via, Error: f.Error, Operator: f.By}
	r.OperatorName = c.name(ctx, r.Operator)
	what := c.where(r)
	var head string
	switch f.Status {
	case "on":
		head = "Now following " + what + " (its changes and comments reach the bot)"
		if r.OperatorName != "" {
			head += "; shared by " + r.OperatorName
		}
	case "refused":
		head = "Cannot follow " + what + ": Lark refused the subscription. Give the bot \"Can manage\" access to the file (or have its owner share it), then send the bot its link again."
	default:
		head = "Could not follow " + what + ": " + f.Error
	}
	m := c.message(fmt.Sprintf("%s:follow:%s:%s:%d", event.PlatformLarkDocs, token, f.Status, at.Unix()), at, r, head, nil)
	_ = via
	return m
}

// fileInfo is what the bot knows of a file (title, link), looked up once.
func (c *Connector) fileInfo(ctx context.Context, token, typ string) Follow {
	c.mu.Lock()
	f := c.state.Follows[token]
	var cp Follow
	if f != nil {
		cp = *f
	}
	c.mu.Unlock()
	if cp.Title != "" {
		return cp
	}
	title, link := c.meta(ctx, token, typ)
	c.mu.Lock()
	if f := c.state.Follows[token]; f != nil {
		if title != "" {
			f.Title = title
		}
		if link != "" {
			f.URL = link
		}
	}
	c.mu.Unlock()
	cp.Title, cp.URL = title, link
	if cp.URL == "" {
		if h := c.webHost(); h != "" {
			path := map[string]string{"bitable": "base", "docx": "docx", "sheet": "sheets", "doc": "docs", "file": "file"}[typ]
			if path != "" {
				cp.URL = "https://" + h + "/" + path + "/" + token
			}
		}
	}
	return cp
}

func (c *Connector) forgetTitle(token string) {
	c.mu.Lock()
	if f := c.state.Follows[token]; f != nil {
		f.Title = ""
	}
	c.mu.Unlock()
}

// comment is a comment reply's text, the comment's quoted text, and the Base record it is on (if any).
type comment struct{ text, quote, table, record string }

// commentReply is one reply of a comment thread. The first reply is the comment itself.
type commentReply struct {
	id, user, text, table, record string
	at                            time.Time
	mentioned                     bool // it mentions the bot
}

// commentThread reads a comment and its replies, oldest first. comments/batch_query serves every file type; GET
// comments/<id> answers "not exist" for Bases.
func (c *Connector) commentThread(ctx context.Context, token, typ, commentID string) (string, []commentReply, error) {
	data, err := c.cfg.API.Call(ctx, "POST", "/open-apis/drive/v1/files/"+token+"/comments/batch_query",
		map[string]string{"file_type": typ, "user_id_type": "open_id"}, map[string]any{"comment_ids": []string{commentID}}, false)
	if err != nil {
		return "", nil, err
	}
	type reply struct {
		ReplyID    string `json:"reply_id"`
		UserID     string `json:"user_id"`
		CreateTime int64  `json:"create_time"`
		Content    struct {
			Elements []struct {
				Type     string                 `json:"type"`
				TextRun  *struct{ Text string } `json:"text_run"`
				DocsLink *struct{ URL string }  `json:"docs_link"`
				Person   *struct {
					UserID string `json:"user_id"`
				} `json:"person"`
			} `json:"elements"`
		} `json:"content"`
		Extra struct {
			NotifyExtra struct {
				Record string `json:"record"`
				Table  string `json:"table"`
			} `json:"notify_extra"`
		} `json:"extra"`
	}
	var resp struct {
		Items []struct {
			CommentID string `json:"comment_id"`
			Quote     string `json:"quote"`
			ReplyList struct {
				Replies []reply `json:"replies"`
			} `json:"reply_list"`
		} `json:"items"`
	}
	if err := json.Unmarshal(data, &resp); err != nil {
		return "", nil, err
	}
	if len(resp.Items) == 0 {
		return "", nil, nil
	}
	bot := ""
	if c.cfg.BotOpenID != nil {
		bot = c.cfg.BotOpenID(ctx)
	}
	r := resp.Items[0]
	out := make([]commentReply, 0, len(r.ReplyList.Replies))
	for _, rep := range r.ReplyList.Replies {
		var b strings.Builder
		cr := commentReply{id: rep.ReplyID, user: rep.UserID, table: rep.Extra.NotifyExtra.Table, record: rep.Extra.NotifyExtra.Record}
		for _, e := range rep.Content.Elements {
			switch {
			case e.TextRun != nil:
				b.WriteString(e.TextRun.Text)
			case e.DocsLink != nil:
				b.WriteString(e.DocsLink.URL)
			case e.Person != nil:
				n := e.Person.UserID
				cr.mentioned = cr.mentioned || (bot != "" && n == bot)
				if nm := c.name(ctx, n); nm != "" {
					n = nm
				}
				b.WriteString("@" + n)
			}
		}
		cr.text = clip(strings.TrimSpace(b.String()), 3000)
		if cr.record == "" {
			cr.table = ""
		}
		if rep.CreateTime > 0 {
			cr.at = time.Unix(rep.CreateTime, 0).UTC()
		}
		out = append(out, cr)
	}
	return r.Quote, out, nil
}

// commentText reads one reply of a comment (the latest when replyID is not among them).
func (c *Connector) commentText(ctx context.Context, token, typ, commentID, replyID string) comment {
	if commentID == "" {
		return comment{}
	}
	quote, reps, err := c.commentThread(ctx, token, typ, commentID)
	if err != nil || len(reps) == 0 {
		return comment{quote: quote}
	}
	rep := reps[len(reps)-1]
	for _, x := range reps {
		if x.id == replyID {
			rep = x
		}
	}
	return comment{text: rep.text, quote: quote, table: rep.table, record: rep.record}
}

// Comment threads as conversations (docs/CONVERSATIONS.md). Lark tells the app about a comment only when it mentions
// the bot, so the replies of a thread someone holds or posted in are read from Lark (connectors.ThreadPoller).
//
//	comment thread (its root)   larkdocs:comment:<file token>:<comment id>
//	one reply, the first too    larkdocs:reply:<file token>:<reply id>
//
// A reply's ReplyTo is its thread's root and its ThreadID the comment id, whether it came as an event or was read.

// CommentRoot is the id of a comment thread.
func CommentRoot(token, commentID string) string {
	return event.PlatformLarkDocs + ":comment:" + token + ":" + commentID
}

// ReplyMessageID is the id of one reply in a comment thread.
func ReplyMessageID(token, replyID string) string {
	return event.PlatformLarkDocs + ":reply:" + token + ":" + replyID
}

// ParseCommentRoot returns the file token and comment id of a comment thread's id.
func ParseCommentRoot(id string) (token, commentID string, ok bool) {
	rest, ok := strings.CutPrefix(id, event.PlatformLarkDocs+":comment:")
	if !ok {
		return "", "", false
	}
	token, commentID, ok = strings.Cut(rest, ":")
	return token, commentID, ok && token != "" && commentID != "" && !strings.Contains(commentID, ":")
}

// threadPollEvery is how often a comment thread someone holds or posted in is read.
const threadPollEvery = time.Minute

// PollThread implements connectors.ThreadPoller: a comment thread's replies are read, not pushed.
func (c *Connector) PollThread(rootID string) (string, time.Duration, bool) {
	_, comment, ok := ParseCommentRoot(rootID)
	return comment, threadPollEvery, ok
}

// FetchThread implements connectors.ThreadFetcher: every reply of a comment thread, oldest first.
func (c *Connector) FetchThread(ctx context.Context, chatID, threadID string) ([]event.Message, error) {
	token := ChatToken(chatID)
	if token == "" || threadID == "" {
		return nil, fmt.Errorf("larkdocs: %q is not a file", chatID)
	}
	c.mu.Lock()
	typ := ""
	if f := c.state.Follows[token]; f != nil {
		typ = f.Type
	}
	c.mu.Unlock()
	if typ == "" {
		typ = "docx"
	}
	quote, reps, err := c.commentThread(ctx, token, typ, threadID)
	if err != nil {
		return nil, err
	}
	f := c.fileInfo(ctx, token, typ)
	out := make([]event.Message, 0, len(reps))
	for i, rep := range reps {
		if rep.id == "" {
			continue
		}
		r := Raw{Type: "comment", EventType: "comment_read", FileToken: token, FileType: typ, Title: f.Title, URL: f.URL,
			CommentID: threadID, ReplyID: rep.id, Mentioned: rep.mentioned, Quote: clip(quote, maxValue),
			Operator: rep.user, TableID: rep.table, RecordID: rep.record}
		r.OperatorName = c.name(ctx, rep.user)
		if rep.record != "" && r.URL != "" {
			r.URL = withRecord(r.URL, rep.table, rep.record)
		}
		lines := []string{}
		if quote != "" && i == 0 {
			lines = append(lines, "On: "+clip(quote, 200))
		}
		if rep.text != "" {
			lines = append(lines, rep.text)
		}
		head := fmt.Sprintf("%s replied to a comment in %s", c.who(r), c.where(r))
		if i == 0 {
			head = fmt.Sprintf("%s commented in %s", c.who(r), c.where(r))
		}
		at := rep.at
		if at.IsZero() {
			at = c.now().UTC()
		}
		m := c.message(ReplyMessageID(token, rep.id), at, r, head, lines)
		m.Kind, m.Source = event.KindText, event.SourceBackfill
		m.ReplyTo, m.ThreadID = CommentRoot(token, threadID), threadID
		out = append(out, m)
	}
	return out, nil
}

// name is the display name for an open_id: the bot's own name for the bot
// (contacts do not know apps), else the person's name; "" when unknown.
func (c *Connector) name(ctx context.Context, openID string) string {
	if openID == "" {
		return ""
	}
	if c.cfg.BotOpenID != nil && c.cfg.BotName != nil && openID == c.cfg.BotOpenID(ctx) {
		if n := c.cfg.BotName(ctx); n != "" {
			return n
		}
	}
	if c.cfg.Name != nil {
		return c.cfg.Name(ctx, openID)
	}
	return ""
}

func (c *Connector) who(r Raw) string {
	if r.OperatorName != "" {
		return r.OperatorName
	}
	if r.Operator != "" {
		return r.Operator
	}
	return "Someone"
}

func (c *Connector) where(r Raw) string {
	kind := map[string]string{"bitable": "Base", "docx": "doc", "doc": "doc", "sheet": "sheet", "file": "file"}[r.FileType]
	if kind == "" {
		kind = "file"
	}
	name := r.Title
	if name == "" {
		name = r.FileToken
	}
	s := fmt.Sprintf("%s %q", kind, name)
	if r.TableName != "" {
		s += fmt.Sprintf(" (table %q)", r.TableName)
	}
	return s
}

func withRecord(u, table, record string) string {
	sep := "?"
	if strings.Contains(u, "?") {
		sep = "&"
	}
	return u + sep + "table=" + table + "&record=" + record
}

func firstFieldName(t tableInfo) string {
	// The primary field is the first one Lark lists; its id is not marked, so
	// use the common title names first.
	for _, want := range []string{"Title", "Name", "Task", "Summary"} {
		for _, f := range t.fields {
			if strings.EqualFold(f.name, want) {
				return f.name
			}
		}
	}
	return ""
}

func fieldName(b json.RawMessage) string {
	var f struct {
		Name string `json:"name"`
	}
	_ = json.Unmarshal(b, &f)
	return f.Name
}

// fieldValue flattens a record_changed field value (a JSON document in a
// string) to text, naming select options.
func fieldValue(s string, f fieldInfo) string {
	if strings.TrimSpace(s) == "" {
		return ""
	}
	var v json.RawMessage
	if json.Unmarshal([]byte(s), &v) != nil {
		// Not JSON: Lark sends a single select as the bare option id ("optAbC123").
		// A multi select comes as comma-separated ids.
		ids := strings.Split(s, ",")
		names := make([]string, 0, len(ids))
		for _, id := range ids {
			n, ok := f.options[strings.TrimSpace(id)]
			if !ok {
				return s
			}
			names = append(names, n)
		}
		return strings.Join(names, ", ")
	}
	return flatten(v, f.options)
}

// flatten renders a Lark field value as text.
func flatten(v json.RawMessage, options map[string]string) string {
	var x any
	if json.Unmarshal(v, &x) != nil {
		return string(v)
	}
	return flat(x, options)
}

func flat(x any, options map[string]string) string {
	switch t := x.(type) {
	case nil:
		return ""
	case string:
		if n, ok := options[t]; ok {
			return n
		}
		return t
	case bool:
		return strconv.FormatBool(t)
	case float64:
		if t > 1e12 && t < 1e14 && t == float64(int64(t)) {
			return time.UnixMilli(int64(t)).UTC().Format(time.RFC3339)
		}
		return strconv.FormatFloat(t, 'f', -1, 64)
	case []any:
		segments := true
		for _, e := range t {
			m, ok := e.(map[string]any)
			if !ok {
				segments = false
				break
			}
			if _, ok := m["type"]; !ok {
				segments = false
				break
			}
		}
		parts := make([]string, 0, len(t))
		for _, e := range t {
			if s := flat(e, options); s != "" {
				parts = append(parts, s)
			}
		}
		if segments {
			return strings.Join(parts, "")
		}
		return strings.Join(parts, ", ")
	case map[string]any:
		for _, k := range []string{"text", "name", "full_name", "en_name", "link", "url", "id"} {
			if s, ok := t[k].(string); ok && s != "" {
				if k == "id" {
					if n, ok := options[s]; ok {
						return n
					}
				}
				return s
			}
		}
		if inner, ok := t["value"]; ok {
			return flat(inner, options)
		}
		b, _ := json.Marshal(t)
		return string(b)
	}
	return fmt.Sprint(x)
}

func show(s string) string {
	if s == "" {
		return "(empty)"
	}
	return strings.ReplaceAll(s, "\n", " ")
}

func clip(s string, n int) string {
	if r := []rune(s); len(r) > n {
		return string(r[:n-1]) + "…"
	}
	return s
}

func firstNonEmpty(xs ...string) string {
	for _, x := range xs {
		if x != "" {
			return x
		}
	}
	return ""
}

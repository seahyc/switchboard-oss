// Package watch runs the watchers and decision models that subscribers (the
// bots, the owner's tools) own, over each subscriber's scoped feed.
//
// A watcher is declarative: a jq match, an optional jq transform, and an action
// (wake, digest, drop, or decide:<model>). The jq runs embedded (gojq) with no
// environment, no input, no modules, a time limit and only the event as input,
// so it can only narrow what the subscriber's scope already admits. Watchers are
// evaluated in priority order and the first that matches decides, the shape of
// the inbox plugin's rules.json, so those rules move over unchanged.
//
// A decision model is a question for a judge (TypeSafe's Jev) asked over the
// event and a context recipe the broker builds, scope-checked, from the archive.
// The broker holds the judge's key; a subscriber never sees it.
//
// Every decision is an outcome row (store.Outcome): the audit trail, the queue
// readers pull wakes and digests from, and the record dry-runs compare against.
package watch

import (
	"encoding/json"
	"strings"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
	"github.com/seahyc/switchboard-oss/internal/mailclass"
	"github.com/seahyc/switchboard-oss/internal/store"
)

// ViewOf is the event a watcher sees: the inbox plugin's normalised shape
// (id, source, kind, at, actor, subject, text, link, raw) plus the feed
// position, account and chat, and the canonical event without its raw payload.
// Raw platform payloads are reduced to the fields rules use.
func ViewOf(e store.FeedEntry, now time.Time) map[string]any {
	m := e.Event
	source := m.Platform
	kind := "message"
	subject, text, link := "", m.Text, ""
	raw := map[string]any{"account": e.AccountID, "chat": e.ChatID, "seq": e.Seq}
	switch m.Platform {
	case event.PlatformGDrive:
		source = "drive"
		kind = "comment"
		var r struct {
			FileID, FileName, MimeType, Link, Action, Change, AuthorID string
			AuthorVerified                                             bool
			Quoted                                                     string
		}
		var rr map[string]any
		if json.Unmarshal(m.Raw, &rr) == nil {
			r.FileID, _ = rr["file_id"].(string)
			r.FileName, _ = rr["file_name"].(string)
			r.MimeType, _ = rr["mime_type"].(string)
			r.Link, _ = rr["link"].(string)
			r.Action, _ = rr["action"].(string)
			r.Change, _ = rr["change"].(string)
			r.AuthorID, _ = rr["author_id"].(string)
			r.AuthorVerified, _ = rr["author_verified"].(bool)
			r.Quoted, _ = rr["quoted"].(string)
		}
		if r.Change != "" {
			kind = r.Change // shared_with_me, modified, removed (file activity from the changes feed)
		}
		if r.FileID == "" {
			// gdrive:<account>:<fileId>
			if i := strings.LastIndexByte(e.ChatID, ':'); i >= 0 {
				r.FileID = e.ChatID[i+1:]
			}
		}
		subject, link = r.FileName, r.Link
		raw["fileId"], raw["mimeType"], raw["byMe"] = r.FileID, r.MimeType, m.Sender.IsSelf
		if r.Action != "" {
			raw["action"] = r.Action
		}
		if r.Quoted != "" {
			raw["quoted"] = clip(r.Quoted, 500)
		}
		raw["author_verified"] = r.AuthorVerified
	case event.PlatformGmail, event.PlatformLarkMail:
		subject, text, _ = strings.Cut(m.Text, "\n\n")
		var g struct {
			ID       string   `json:"id"`
			ThreadID string   `json:"threadId"`
			Labels   []string `json:"labelIds"`
			Payload  struct {
				Headers []struct{ Name, Value string } `json:"headers"`
			} `json:"payload"`
		}
		if m.Platform == event.PlatformGmail && json.Unmarshal(m.Raw, &g) == nil {
			for _, h := range g.Payload.Headers {
				switch strings.ToLower(h.Name) {
				case "to":
					raw["to"] = clip(h.Value, 300)
				case "cc":
					raw["cc"] = clip(h.Value, 300)
				}
			}
			raw["labels"], raw["threadId"], raw["gmail_id"] = g.Labels, g.ThreadID, g.ID
			if g.ThreadID != "" {
				link = "https://mail.google.com/mail/u/0/#inbox/" + g.ThreadID
			}
		}
		if _, ok := raw["to"]; !ok {
			raw["to"] = clip(strings.Join(m.Mentions, ", "), 300)
		}
	case event.PlatformLarkTask:
		kind = "task"
		var r map[string]any
		if json.Unmarshal(m.Raw, &r) == nil {
			if t, _ := r["type"].(string); t == "comment" {
				kind = "task_comment"
			}
			for _, k := range []string{"change", "changes", "fields", "task_guid", "task_summary", "task_url", "actor"} {
				if v, ok := r[k]; ok {
					raw[k] = v
				}
			}
			subject, _ = r["task_summary"].(string)
			link, _ = r["task_url"].(string)
		}
	case event.PlatformLarkDocs:
		// kind: record_changed, field_changed, edited, title_changed,
		// member_added, comment, follow (internal/connectors/larkdocs).
		var r map[string]any
		if json.Unmarshal(m.Raw, &r) == nil {
			if t, _ := r["type"].(string); t != "" {
				kind = t
			}
			for _, k := range []string{"file_token", "file_type", "table_id", "table_name", "record_id", "action",
				"changes", "fields", "comment_id", "reply_id", "mentioned", "quote", "members", "follow", "via",
				"error", "operator", "operator_name"} {
				if v, ok := r[k]; ok {
					raw[k] = v
				}
			}
			subject, _ = r["title"].(string)
			link, _ = r["url"].(string)
		}
	case event.PlatformGitLab:
		// kind: comment, system, push, merged, closed, reopened (internal/connectors/gitlab).
		var r map[string]any
		if json.Unmarshal(m.Raw, &r) == nil {
			for _, k := range []string{"project_id", "project_path", "mr_iid", "mr_title", "note_id", "discussion_id",
				"system", "mentioned", "position", "version_id", "before_sha", "after_sha", "state", "merged_by"} {
				if v, ok := r[k]; ok {
					raw[k] = v
				}
			}
			subject, _ = r["mr_title"].(string)
			link, _ = r["url"].(string)
		}
	default:
		if len(m.Raw) > 0 && len(m.Raw) <= 2048 {
			var r any
			if json.Unmarshal(m.Raw, &r) == nil {
				raw["platform"] = r
			}
		}
	}
	if m.Kind != "" && m.Kind != event.KindText && kind == "message" {
		kind = m.Kind // media, reaction, edit, delete, system, poll, card, …
	}
	if m.Deleted {
		kind = "delete"
	}
	at := m.TS
	if at.IsZero() {
		at = m.IngestedAt
	}
	canon := m
	canon.Raw = nil
	v := map[string]any{
		"id":        m.ID,
		"seq":       e.Seq,
		"platform":  m.Platform,
		"source":    source,
		"kind":      kind,
		"account":   e.AccountID,
		"chat":      e.ChatID,
		"chat_type": m.ChatType,
		"at":        at.UTC().Format(time.RFC3339),
		"age_seconds": func() int64 {
			if at.IsZero() {
				return 0
			}
			return int64(now.Sub(at).Seconds())
		}(),
		"backfill": m.Source == event.SourceBackfill,
		"actor": map[string]any{
			"id":      m.Sender.PlatformUserID,
			"name":    m.Sender.DisplayName,
			"email":   strings.ToLower(m.Sender.Email),
			"handle":  m.Sender.Handle,
			"is_self": m.Sender.IsSelf,
		},
		"subject":   clip(subject, 300),
		"text":      clip(text, 4000),
		"link":      link,
		"mentions":  m.Mentions,
		"reply_to":  m.ReplyTo,
		"thread_id": m.ThreadID,
		"target_id": m.TargetID,
		"raw":       raw,
		"event":     canon,
	}
	if mailclass.IsMail(m.Platform) {
		mc := mailclass.Of(m.Platform, m.Raw, m.Sender.Email, m.Sender.IsSelf)
		own := m.ID
		if i := strings.IndexByte(own, ':'); i >= 0 {
			own = own[i+1:]
		}
		mc.Thread = mailclass.ThreadRoot(m.Platform, m.Raw, own)
		v["mail"] = mc
	}
	// gojq wants plain JSON values: round-trip once.
	b, _ := json.Marshal(v)
	var out map[string]any
	_ = json.Unmarshal(b, &out)
	return out
}

func clip(s string, n int) string {
	s = strings.TrimSpace(s)
	if len(s) <= n {
		return s
	}
	cut := n
	for cut > 0 && !utf8Start(s[cut]) {
		cut--
	}
	return s[:cut] + "…"
}

func utf8Start(b byte) bool { return b&0xC0 != 0x80 }

// Summarize is the one-line text of an event when a watcher has no transform.
func Summarize(v map[string]any) string {
	actor, _ := v["actor"].(map[string]any)
	who, _ := actor["name"].(string)
	if who == "" {
		who, _ = actor["email"].(string)
	}
	src, _ := v["source"].(string)
	kind, _ := v["kind"].(string)
	subject, _ := v["subject"].(string)
	text, _ := v["text"].(string)
	parts := []string{src + "/" + kind}
	if who != "" {
		parts = append(parts, who)
	}
	if subject != "" {
		parts = append(parts, subject)
	}
	head := strings.Join(parts, " · ")
	if text != "" {
		head += " — " + strings.Join(strings.Fields(text), " ")
	}
	return clip(head, 300)
}

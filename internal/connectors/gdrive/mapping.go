package gdrive

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"regexp"
	"strings"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
)

// A file's comments are one chat; each comment thread is a thread in it:
//
//	chat    gdrive:<account>:<fileId>
//	message gdrive:<account>:<fileId>:<commentId>            the thread's first message
//	        gdrive:<account>:<fileId>:<commentId>:<replyId>  a reply (reply_to and thread_id: the first message)
//
// The account is part of both, as in Gmail: the same file seen by two connected
// accounts stays two chats, and each event says which account saw it.

func chatID(account, fileID string) string {
	return event.PlatformGDrive + ":" + account + ":" + fileID
}

// parseChatID splits "gdrive:<account>:<fileId>". File ids have no colon.
func parseChatID(id string) (account, fileID string, ok bool) {
	rest, found := strings.CutPrefix(id, event.PlatformGDrive+":")
	if !found {
		return "", "", false
	}
	i := strings.LastIndexByte(rest, ':')
	if i <= 0 || i == len(rest)-1 {
		return "", "", false
	}
	return rest[:i], rest[i+1:], true
}

func messageID(account, fileID, commentID, replyID string) string {
	id := account + ":" + fileID + ":" + commentID
	if replyID != "" {
		id += ":" + replyID
	}
	return event.MakeID(event.PlatformGDrive, id)
}

// Link opens the file at the comment thread.
func Link(fileID, mime, commentID string) string {
	var base string
	switch mime {
	case "application/vnd.google-apps.spreadsheet":
		base = "https://docs.google.com/spreadsheets/d/" + fileID + "/edit"
	case "application/vnd.google-apps.document":
		base = "https://docs.google.com/document/d/" + fileID + "/edit"
	case "application/vnd.google-apps.presentation":
		base = "https://docs.google.com/presentation/d/" + fileID + "/edit"
	case "application/vnd.google-apps.drawing":
		base = "https://docs.google.com/drawings/d/" + fileID + "/edit"
	default:
		base = "https://drive.google.com/file/d/" + fileID + "/view"
	}
	if commentID == "" {
		return base
	}
	return base + "?disco=" + commentID
}

// mentionRE finds the addresses people tag in a comment: Drive writes a mention
// as "@address" and an assignment as "+address" in the plain-text content.
var mentionRE = regexp.MustCompile(`(?:^|[^\w.+-])[@+]([A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,})`)

// Mentions returns the lowercased addresses tagged in text, once each, in order.
func Mentions(text string) []string {
	var out []string
	seen := map[string]bool{}
	for _, m := range mentionRE.FindAllStringSubmatch(text, -1) {
		addr := strings.ToLower(strings.TrimRight(m[1], "."))
		if !seen[addr] {
			seen[addr] = true
			out = append(out, addr)
		}
	}
	return out
}

// fileInfo is what a mapped message says about its file.
type fileInfo struct {
	ID       string
	Name     string
	MimeType string
}

// raw is the event's platform payload.
type raw struct {
	FileID    string `json:"file_id"`
	FileName  string `json:"file_name,omitempty"`
	MimeType  string `json:"mime_type,omitempty"`
	CommentID string `json:"comment_id"`
	ReplyID   string `json:"reply_id,omitempty"`
	Quoted    string `json:"quoted,omitempty"`
	Anchor    string `json:"anchor,omitempty"`
	Resolved  bool   `json:"resolved,omitempty"`
	Action    string `json:"action,omitempty"`
	Link      string `json:"link"`
}

// post is one message of a thread: the comment itself or one reply.
type post struct {
	replyID  string
	author   Author
	content  string
	action   string
	deleted  bool
	created  time.Time
	modified time.Time
}

func postsOf(c Comment) []post {
	out := []post{{author: c.Author, content: c.Content, deleted: c.Deleted, created: c.Created, modified: c.Modified}}
	for _, r := range c.Replies {
		out = append(out, post{replyID: r.ID, author: r.Author, content: r.Content, action: r.Action, deleted: r.Deleted || c.Deleted, created: r.Created, modified: r.Modified})
	}
	return out
}

// key names a post in the connector's memory of what it has emitted.
func (p post) key(commentID string) string {
	if p.replyID == "" {
		return commentID
	}
	return commentID + "/" + p.replyID
}

// fingerprint changes when a post's text or status action changes.
func (p post) fingerprint() string {
	h := sha256.Sum256([]byte(p.action + "\x00" + p.content))
	return hex.EncodeToString(h[:6])
}

// emailOf names an author's address: the account's own for its posts, else the
// one sharing entry with that display name (Drive gives comment authors no
// address). Empty when the name is not on the sharing list or is ambiguous.
type emailOf func(Author) string

// mapPost turns one post of a thread into a canonical event.
func mapPost(account string, f fileInfo, c Comment, p post, who emailOf, source string, now time.Time) event.Message {
	head := messageID(account, f.ID, c.ID, "")
	email := who(p.author)
	senderID := email
	if senderID == "" && p.author.DisplayName != "" {
		senderID = "name:" + p.author.DisplayName
	}
	m := event.Message{
		Platform:  event.PlatformGDrive,
		AccountID: event.PlatformGDrive + ":" + account,
		ChatID:    chatID(account, f.ID),
		ChatType:  event.ChatGroup,
		Sender: event.Sender{
			PlatformUserID: senderID,
			Email:          email,
			DisplayName:    p.author.DisplayName,
			IsSelf:         p.author.Me,
		},
		TS:         p.created,
		Kind:       event.KindText,
		Text:       p.content,
		ThreadID:   head,
		Mentions:   Mentions(p.content),
		Source:     source,
		IngestedAt: now,
	}
	m.ID = messageID(account, f.ID, c.ID, p.replyID)
	if p.replyID != "" {
		m.ReplyTo = head
	}
	if p.action != "" && strings.TrimSpace(p.content) == "" {
		m.Kind = event.KindSystem
		m.Text = p.action + "d the thread" // "resolved the thread", "reopened the thread"
	}
	if m.TS.IsZero() {
		m.TS = now
	}
	r := raw{FileID: f.ID, FileName: f.Name, MimeType: f.MimeType, CommentID: c.ID, ReplyID: p.replyID, Action: p.action, Link: Link(f.ID, f.MimeType, c.ID)}
	if p.replyID == "" {
		r.Quoted, r.Anchor, r.Resolved = c.Quoted, c.Anchor, c.Resolved
	}
	m.Raw, _ = json.Marshal(r)
	return m
}

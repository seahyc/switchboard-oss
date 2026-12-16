package gitlab

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
)

// Ids.
//
//	chat    gitlab:<project id>:mr:<iid>
//	note    gitlab:note:<note id>
//	push    gitlab:push:<project id>:<iid>:<version id>
//	state   gitlab:mr:<project id>:<iid>:<state>:<updated_at unix seconds>
func chatID(project, iid int) string {
	return fmt.Sprintf("%s:%d:mr:%d", event.PlatformGitLab, project, iid)
}

// ParseChat returns the project id and MR iid of a gitlab chat id.
func ParseChat(chat string) (project, iid int, ok bool) {
	parts := strings.Split(chat, ":")
	if len(parts) != 4 || parts[0] != event.PlatformGitLab || parts[2] != "mr" {
		return 0, 0, false
	}
	p, err1 := strconv.Atoi(parts[1])
	i, err2 := strconv.Atoi(parts[3])
	if err1 != nil || err2 != nil {
		return 0, 0, false
	}
	return p, i, true
}

// NoteRaw is the raw payload of a note event (kinds "comment" and "system").
type NoteRaw struct {
	ProjectID    int    `json:"project_id"`
	ProjectPath  string `json:"project_path,omitempty"`
	MRIID        int    `json:"mr_iid"`
	MRTitle      string `json:"mr_title"`
	NoteID       int64  `json:"note_id"`
	DiscussionID string `json:"discussion_id,omitempty"`
	System       bool   `json:"system"`
	Mentioned    bool   `json:"mentioned"` // the note mentions the bot
	URL          string `json:"url"`
	Position     bool   `json:"position"` // a note on a line of the diff
}

// PushRaw is the raw payload of a push event (a new version of the MR).
type PushRaw struct {
	ProjectID   int    `json:"project_id"`
	ProjectPath string `json:"project_path,omitempty"`
	MRIID       int    `json:"mr_iid"`
	MRTitle     string `json:"mr_title"`
	VersionID   int64  `json:"version_id"`
	BeforeSHA   string `json:"before_sha"`
	AfterSHA    string `json:"after_sha"`
	URL         string `json:"url"`
}

// StateRaw is the raw payload of a state event (kinds "opened", "merged", "closed", "reopened").
type StateRaw struct {
	ProjectID   int    `json:"project_id"`
	ProjectPath string `json:"project_path,omitempty"`
	MRIID       int    `json:"mr_iid"`
	MRTitle     string `json:"mr_title"`
	State       string `json:"state"`
	URL         string `json:"url"`
	MergedBy    string `json:"merged_by,omitempty"`
}

// mentionRE finds @username (not an email address, not a path).
var mentionRE = regexp.MustCompile(`(?:^|[^A-Za-z0-9_@./+-])@([A-Za-z0-9_](?:[A-Za-z0-9_.-]*[A-Za-z0-9_])?)`)

// MentionsIn returns the lowercased usernames @mentioned in text, once each, in order.
func MentionsIn(text string) []string {
	seen := map[string]bool{}
	out := []string{}
	for _, m := range mentionRE.FindAllStringSubmatch(text, -1) {
		u := strings.ToLower(m[1])
		if !seen[u] {
			seen[u] = true
			out = append(out, u)
		}
	}
	return out
}

func mentions(text, bot string) (all []string, botMentioned bool) {
	all = MentionsIn(text)
	for _, u := range all {
		if bot != "" && u == strings.ToLower(bot) {
			botMentioned = true
		}
	}
	return all, botMentioned
}

func clipRunes(s string, n int) string {
	s = strings.TrimSpace(s)
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n]) + "…"
}

func short(sha string) string {
	if len(sha) > 7 {
		return sha[:7]
	}
	return sha
}

func nameOf(u userJSON) string {
	if u.Name != "" {
		return u.Name
	}
	return u.Username
}

func (c *Connector) sender(u userJSON) event.Sender {
	return event.Sender{
		PlatformUserID: u.Username,
		Handle:         u.Username,
		DisplayName:    nameOf(u),
		IsSelf:         c.isSelf(u.Username),
	}
}

func (c *Connector) base(project, iid int, ts time.Time, kind string, u userJSON) event.Message {
	return event.Message{
		Platform:    event.PlatformGitLab,
		AccountID:   c.AccountID(),
		ChatID:      chatID(project, iid),
		ChatType:    event.ChatDoc,
		Sender:      c.sender(u),
		TS:          ts.UTC(),
		Kind:        kind,
		Mentions:    []string{},
		Attachments: []event.Attachment{},
		Reactions:   []event.Reaction{},
		Source:      event.SourceLive,
		IngestedAt:  c.now().UTC(),
	}
}

// noteMessage maps one MR note.
func (c *Connector) noteMessage(mr mrJSON, n noteJSON) event.Message {
	kind := "comment"
	if n.System {
		kind = event.KindSystem
	}
	m := c.base(mr.ProjectID, mr.IID, n.CreatedAt, kind, n.Author)
	m.SetID("note:" + strconv.FormatInt(n.ID, 10))
	m.ThreadID = n.DiscussionID
	raw := NoteRaw{
		ProjectID: mr.ProjectID, ProjectPath: mr.projectPath(), MRIID: mr.IID, MRTitle: mr.Title,
		NoteID: n.ID, DiscussionID: n.DiscussionID, System: n.System, URL: mr.WebURL,
		Position: len(n.Position) > 0 && string(n.Position) != "null",
	}
	if !n.System {
		m.Mentions, raw.Mentioned = mentions(n.Body, c.Username())
	}
	if n.System {
		m.Text = fmt.Sprintf("MR !%d %q: %s (%s) %s", mr.IID, mr.Title, clipRunes(n.Body, 500), nameOf(n.Author), mr.WebURL)
	} else {
		m.Text = fmt.Sprintf("%s commented on MR !%d %q: %s %s", nameOf(n.Author), mr.IID, mr.Title, clipRunes(n.Body, 500), mr.WebURL)
	}
	m.Raw, _ = json.Marshal(raw)
	return m
}

// pushMessage maps a new version of the MR.
func (c *Connector) pushMessage(mr mrJSON, v versionJSON, before string) event.Message {
	by := userJSON{}
	switch {
	case v.Author != nil && v.Author.Username != "":
		by = *v.Author
	case mr.Author != nil:
		by = *mr.Author
	}
	m := c.base(mr.ProjectID, mr.IID, v.CreatedAt, "push", by)
	m.SetID(fmt.Sprintf("push:%d:%d:%d", mr.ProjectID, mr.IID, v.ID))
	raw := PushRaw{ProjectID: mr.ProjectID, ProjectPath: mr.projectPath(), MRIID: mr.IID, MRTitle: mr.Title,
		VersionID: v.ID, BeforeSHA: before, AfterSHA: v.head(), URL: mr.WebURL}
	m.Text = fmt.Sprintf("%s pushed to MR !%d %q (%s→%s) %s", nameOf(by), mr.IID, mr.Title, short(before), short(v.head()), mr.WebURL)
	m.Raw, _ = json.Marshal(raw)
	return m
}

// stateMessage maps a change of the MR's state; by is who did it (the MR's author when unknown).
func (c *Connector) stateMessage(mr mrJSON, state string, at time.Time, by userJSON) event.Message {
	m := c.base(mr.ProjectID, mr.IID, at, state, by)
	m.SetID(fmt.Sprintf("mr:%d:%d:%s:%d", mr.ProjectID, mr.IID, state, mr.UpdatedAt.Unix()))
	raw := StateRaw{ProjectID: mr.ProjectID, ProjectPath: mr.projectPath(), MRIID: mr.IID, MRTitle: mr.Title, State: state, URL: mr.WebURL}
	if state == "merged" && mr.MergedBy != nil {
		raw.MergedBy = mr.MergedBy.Username
	}
	m.Text = fmt.Sprintf("MR !%d %q was %s by %s %s", mr.IID, mr.Title, state, nameOf(by), mr.WebURL)
	m.Raw, _ = json.Marshal(raw)
	return m
}

package larktask

import (
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
)

// Ids. A task guid and a comment id are global in Lark: two accounts that see the
// same task produce the same ids, so it is stored once with a sighting per account.
//
//	chat     larktask:<task guid>
//	change   larktask:task:<task guid>:<updated_at ms>   (a new version of the task)
//	deleted  larktask:task:<task guid>:deleted
//	comment  larktask:comment:<comment id>
//	edit     larktask:comment:<comment id>:edit:… (event.NormalizeMutation)
func chatID(guid string) string { return event.PlatformLarkTask + ":" + guid }

// ChatGUID returns the task guid of a larktask chat id, or "".
func ChatGUID(chat string) string {
	g, ok := strings.CutPrefix(chat, event.PlatformLarkTask+":")
	if !ok || strings.Contains(g, ":") {
		return ""
	}
	return g
}

func accountID(self string) string { return event.PlatformLarkTask + ":" + self }

// Change is one field that changed between two versions of a task.
type Change struct {
	Field string `json:"field"`
	From  string `json:"from"`
	To    string `json:"to"`
}

// Raw is the raw payload of a task event: the whole task as Lark returned it,
// what kind of change it is, and the fields that changed.
type Raw struct {
	Type     string            `json:"type"`             // "task", "comment" or "agent"
	Change   string            `json:"change,omitempty"` // created, updated, completed, reopened, deleted, snapshot
	Changes  []Change          `json:"changes,omitempty"`
	Fields   map[string]string `json:"fields,omitempty"` // the task's current fields, by name (custom fields as "custom:<Name>")
	TaskGUID string            `json:"task_guid"`
	Summary  string            `json:"task_summary,omitempty"`
	URL      string            `json:"task_url,omitempty"`
	// Actor: Lark does not say who changed a task. A creation is the creator's;
	// other changes are "unknown".
	Actor   string          `json:"actor,omitempty"`
	Task    json.RawMessage `json:"task,omitempty"`
	Comment json.RawMessage `json:"comment,omitempty"`
	// Agent: Lark's task agent event (Type "agent"), for a task assigned to an
	// app in Config.AgentApps, as the app's connection received it.
	Agent json.RawMessage `json:"agent,omitempty"`
}

// optionNames resolves a custom field's option guid to its name.
type optionNames func(field, option string) string

// fields flattens a task into comparable named fields.
func fields(t Task, names optionNames) map[string]string {
	f := map[string]string{
		"summary":     t.Summary,
		"description": t.Description,
		"completed":   boolString(!millis(t.CompletedAt).IsZero()),
		"due":         timePoint(t.Due),
		"start":       timePoint(t.Start),
		"parent":      t.ParentTaskGUID,
		"creator":     t.Creator.ID,
	}
	var assignees, followers []string
	for _, m := range t.Members {
		switch m.Role {
		case "assignee":
			assignees = append(assignees, m.ID)
		case "follower":
			followers = append(followers, m.ID)
		}
	}
	sort.Strings(assignees)
	sort.Strings(followers)
	f["assignees"] = strings.Join(assignees, ",")
	f["followers"] = strings.Join(followers, ",")
	var lists []string
	for _, l := range t.Tasklists {
		lists = append(lists, l.TasklistGUID+"/"+l.SectionGUID)
	}
	sort.Strings(lists)
	f["tasklists"] = strings.Join(lists, ",")
	if t.AgentTaskStatus != 0 {
		f["agent_status"] = strconv.Itoa(t.AgentTaskStatus)
	}
	if t.AgentTaskProgress != "" {
		f["agent_progress"] = t.AgentTaskProgress
	}
	for _, cf := range t.CustomFields {
		name := cf.Name
		if name == "" {
			name = cf.GUID
		}
		f["custom:"+name] = fieldValue(cf, names)
	}
	return f
}

// resolveOptions returns prev with option guids, recorded while their names
// were unknown, replaced by the names now known, so learning a name is not a change.
func resolveOptions(prev map[string]string, t Task, names optionNames) map[string]string {
	if prev == nil {
		return nil
	}
	out := make(map[string]string, len(prev))
	for k, v := range prev {
		out[k] = v
	}
	for _, cf := range t.CustomFields {
		if cf.Type != "single_select" && cf.Type != "multi_select" {
			continue
		}
		name := cf.Name
		if name == "" {
			name = cf.GUID
		}
		v := out["custom:"+name]
		if v == "" {
			continue
		}
		parts := strings.Split(v, ",")
		for i, p := range parts {
			parts[i] = names(cf.GUID, p)
		}
		sort.Strings(parts)
		out["custom:"+name] = strings.Join(parts, ",")
	}
	return out
}

func fieldValue(cf FieldValue, names optionNames) string {
	switch cf.Type {
	case "single_select":
		if cf.SingleSelectValue == "" {
			return ""
		}
		return names(cf.GUID, cf.SingleSelectValue)
	case "multi_select":
		var out []string
		for _, o := range cf.MultiSelectValue {
			out = append(out, names(cf.GUID, o))
		}
		sort.Strings(out)
		return strings.Join(out, ",")
	case "text":
		return cf.TextValue
	case "number":
		return cf.NumberValue
	case "datetime":
		if t := millis(cf.DatetimeValue); !t.IsZero() {
			return t.Format(time.RFC3339)
		}
		return ""
	case "member":
		var ids []string
		for _, m := range cf.MemberValue {
			ids = append(ids, m.ID)
		}
		sort.Strings(ids)
		return strings.Join(ids, ",")
	}
	return ""
}

func boolString(b bool) string {
	if b {
		return "true"
	}
	return "false"
}

func timePoint(p *TimePoint) string {
	if p == nil {
		return ""
	}
	t := millis(p.Timestamp)
	if t.IsZero() {
		return ""
	}
	if p.IsAllDay {
		return t.Format("2006-01-02")
	}
	return t.Format(time.RFC3339)
}

// diff lists the fields that differ, in a stable order.
func diff(before, after map[string]string) []Change {
	keys := map[string]bool{}
	for k := range before {
		keys[k] = true
	}
	for k := range after {
		keys[k] = true
	}
	var names []string
	for k := range keys {
		if before[k] != after[k] {
			names = append(names, k)
		}
	}
	sort.Slice(names, func(i, j int) bool {
		return fieldRank(names[i]) < fieldRank(names[j]) || (fieldRank(names[i]) == fieldRank(names[j]) && names[i] < names[j])
	})
	out := make([]Change, 0, len(names))
	for _, k := range names {
		out = append(out, Change{Field: k, From: before[k], To: after[k]})
	}
	return out
}

func fieldRank(k string) int {
	switch {
	case k == "completed":
		return 0
	case strings.HasPrefix(k, "custom:"):
		return 1
	case k == "due" || k == "start":
		return 2
	case k == "assignees" || k == "followers":
		return 3
	case k == "summary":
		return 4
	}
	return 5
}

// changeKind names a version: created, completed, reopened or updated.
func changeKind(prev map[string]string, changes []Change) string {
	if prev == nil {
		return "created"
	}
	for _, c := range changes {
		if c.Field == "completed" {
			if c.To == "true" {
				return "completed"
			}
			return "reopened"
		}
	}
	return "updated"
}

// describe is the human line of a task event.
func describe(kind, summary string, changes []Change) string {
	title := strings.TrimSpace(summary)
	if title == "" {
		title = "(untitled task)"
	}
	switch kind {
	case "created":
		return "Task created: " + title
	case "snapshot":
		return "Task: " + title
	case "deleted":
		return "Task deleted: " + title
	}
	var parts []string
	for _, c := range changes {
		switch c.Field {
		case "completed":
			continue // in the head
		case "description":
			parts = append(parts, "description edited")
		case "summary":
			parts = append(parts, fmt.Sprintf("title %q → %q", c.From, c.To))
		default:
			name := strings.TrimPrefix(c.Field, "custom:")
			parts = append(parts, fmt.Sprintf("%s: %s → %s", name, orNone(c.From), orNone(c.To)))
		}
	}
	head := "Task updated: "
	switch kind {
	case "completed":
		head = "Task completed: "
	case "reopened":
		head = "Task reopened: "
	}
	if len(parts) == 0 {
		return head + title
	}
	return head + title + " (" + strings.Join(parts, "; ") + ")"
}

func orNone(s string) string {
	if s == "" {
		return "none"
	}
	return s
}

// taskEvent maps a version of a task. prev is nil for a task first seen.
func taskEvent(self string, t Task, kind string, changes []Change, now map[string]string, source string, at time.Time) event.Message {
	id := "task:" + t.GUID + ":" + t.UpdatedAt
	if t.UpdatedAt == "" {
		id = "task:" + t.GUID + ":" + fmt.Sprint(at.UnixMilli())
	}
	if kind == "deleted" {
		id = "task:" + t.GUID + ":deleted"
	}
	ts := millis(t.UpdatedAt)
	if kind == "created" || ts.IsZero() {
		if c := millis(t.CreatedAt); kind == "created" && !c.IsZero() {
			ts = c
		}
	}
	if ts.IsZero() {
		ts = at
	}
	m := event.Message{
		Platform:   event.PlatformLarkTask,
		AccountID:  accountID(self),
		ChatID:     chatID(t.GUID),
		ChatType:   event.ChatTask,
		TS:         ts,
		Kind:       event.KindSystem,
		Text:       describe(kind, t.Summary, changes),
		ThreadID:   chatID(t.GUID),
		Source:     source,
		IngestedAt: at,
	}
	m.SetID(id)
	actor := "unknown"
	if kind == "created" || kind == "snapshot" {
		actor = t.Creator.ID
		m.Sender = event.Sender{PlatformUserID: t.Creator.ID, IsSelf: t.Creator.ID != "" && t.Creator.ID == self}
	}
	r := Raw{Type: "task", Change: kind, Changes: changes, Fields: now, TaskGUID: t.GUID, Summary: t.Summary, URL: t.URL, Actor: actor, Task: t.Raw}
	m.Raw, _ = json.Marshal(r)
	return m
}

// commentEvent maps a comment, or an edit of one when edit is true.
func commentEvent(self string, t Task, c Comment, edit bool, source string, at time.Time) event.Message {
	ts := millis(c.CreatedAt)
	if ts.IsZero() {
		ts = at
	}
	m := event.Message{
		Platform:  event.PlatformLarkTask,
		AccountID: accountID(self),
		ChatID:    chatID(t.GUID),
		ChatType:  event.ChatTask,
		Sender: event.Sender{
			PlatformUserID: c.Creator.ID,
			IsSelf:         c.Creator.ID != "" && c.Creator.ID == self,
		},
		TS:         ts,
		Kind:       event.KindText,
		Text:       c.Content,
		ThreadID:   chatID(t.GUID),
		Source:     source,
		IngestedAt: at,
	}
	m.SetID("comment:" + c.ID)
	if c.ReplyToCommentID != "" && c.ReplyToCommentID != "0" {
		m.ReplyTo = event.MakeID(event.PlatformLarkTask, "comment:"+c.ReplyToCommentID)
	}
	if edit {
		// The pipeline gives an edit its own id (event.NormalizeMutation).
		if e := millis(c.UpdatedAt); !e.IsZero() {
			m.EditedTS = &e
		} else {
			m.EditedTS = &at
		}
	}
	r := Raw{Type: "comment", TaskGUID: t.GUID, Summary: t.Summary, URL: t.URL, Actor: c.Creator.ID, Comment: c.Raw}
	m.Raw, _ = json.Marshal(r)
	return m
}

// agentMessage maps a task agent event (Lark's task.task.update_user_access_v2,
// for a task assigned to an agent app) as a system event on the task.
func agentMessage(self string, a agentEvent) event.Message {
	m := event.Message{
		Platform:   event.PlatformLarkTask,
		AccountID:  accountID(self),
		ChatID:     chatID(a.task),
		ChatType:   event.ChatTask,
		TS:         a.at,
		Kind:       event.KindSystem,
		Text:       "task agent event",
		ThreadID:   chatID(a.task),
		Source:     event.SourceLive,
		IngestedAt: a.at,
	}
	m.SetID("agent:" + a.id)
	r := Raw{Type: "agent", TaskGUID: a.task, Actor: "unknown", Agent: a.raw}
	m.Raw, _ = json.Marshal(r)
	return m
}

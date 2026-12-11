package larktask

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// DefaultBaseURL is the Lark Open API root (Lark international).
const DefaultBaseURL = "https://open.larksuite.com/open-apis"

// API is what the connector needs from Lark Tasks. liveAPI calls Lark; tests fake it.
type API interface {
	// Self is the signed-in user's open_id.
	Self(ctx context.Context) (string, error)
	// TasklistTasks lists a tasklist's open tasks (summaries only: no custom fields, no updated_at).
	TasklistTasks(ctx context.Context, tasklist string) ([]Task, error)
	// MyTasks lists the open tasks assigned to the user, in full.
	MyTasks(ctx context.Context) ([]Task, error)
	// Updated lists the tasks related to the user (created, assigned, followed) whose
	// update time is after the cursor `since` (microseconds), oldest change first, in
	// full but without custom fields, and the cursor to ask from next time. A comment
	// does not change a task's update time.
	Updated(ctx context.Context, since string) ([]Task, string, error)
	// Task gets one task in full. ErrGone when it was deleted or the user lost access.
	Task(ctx context.Context, guid string) (Task, error)
	// Comments lists a task's comments, oldest first.
	Comments(ctx context.Context, guid string) ([]Comment, error)
	// CustomField gets a custom field's definition, for its options' names.
	CustomField(ctx context.Context, guid string) (FieldDef, error)
}

// ErrGone: the task no longer exists for this user.
var ErrGone = errors.New("larktask: task deleted or not visible")

// Member is a task member or a comment's author.
type Member struct {
	ID   string `json:"id"`
	Type string `json:"type"`
	Role string `json:"role,omitempty"`
	Name string `json:"name,omitempty"`
}

// TimePoint is a due or start time.
type TimePoint struct {
	Timestamp string `json:"timestamp"`
	IsAllDay  bool   `json:"is_all_day"`
}

// FieldValue is one custom field's value on a task.
type FieldValue struct {
	GUID              string   `json:"guid"`
	Name              string   `json:"name,omitempty"`
	Type              string   `json:"type"`
	SingleSelectValue string   `json:"single_select_value,omitempty"`
	MultiSelectValue  []string `json:"multi_select_value,omitempty"`
	TextValue         string   `json:"text_value,omitempty"`
	NumberValue       string   `json:"number_value,omitempty"`
	DatetimeValue     string   `json:"datetime_value,omitempty"`
	MemberValue       []Member `json:"member_value,omitempty"`
}

// TasklistRef places a task in a tasklist and section.
type TasklistRef struct {
	TasklistGUID string `json:"tasklist_guid"`
	SectionGUID  string `json:"section_guid,omitempty"`
}

// Task is a Lark task (the fields the connector reads; Raw keeps all of it).
type Task struct {
	GUID           string        `json:"guid"`
	TaskID         string        `json:"task_id,omitempty"`
	Summary        string        `json:"summary"`
	Description    string        `json:"description,omitempty"`
	Status         string        `json:"status,omitempty"`
	CompletedAt    string        `json:"completed_at,omitempty"`
	CreatedAt      string        `json:"created_at,omitempty"`
	UpdatedAt      string        `json:"updated_at,omitempty"`
	Creator        Member        `json:"creator"`
	Members        []Member      `json:"members,omitempty"`
	Due            *TimePoint    `json:"due,omitempty"`
	Start          *TimePoint    `json:"start,omitempty"`
	CustomFields   []FieldValue  `json:"custom_fields,omitempty"`
	Tasklists      []TasklistRef `json:"tasklists,omitempty"`
	ParentTaskGUID string        `json:"parent_task_guid,omitempty"`
	SubtaskCount   int           `json:"subtask_count,omitempty"`
	URL            string        `json:"url,omitempty"`
	// A task assigned to an app (Lark's task agents): the status and progress
	// line the agent shows on it (1 not started, 2 running, 3 waiting for a
	// person, 4 done).
	AgentTaskStatus   int             `json:"agent_task_status,omitempty"`
	AgentTaskProgress string          `json:"agent_task_progress,omitempty"`
	Raw               json.RawMessage `json:"-"`
}

// Comment is a comment on a task.
type Comment struct {
	ID               string          `json:"id"`
	Content          string          `json:"content"`
	Creator          Member          `json:"creator"`
	CreatedAt        string          `json:"created_at"`
	UpdatedAt        string          `json:"updated_at"`
	ReplyToCommentID string          `json:"reply_to_comment_id,omitempty"`
	Raw              json.RawMessage `json:"-"`
}

// FieldDef is a custom field's definition.
type FieldDef struct {
	GUID string `json:"guid"`
	Name string `json:"name"`
	Type string `json:"type"`
	// Lark keeps a select field's options in its type's setting.
	SingleSelect *SelectSetting `json:"single_select_setting,omitempty"`
	MultiSelect  *SelectSetting `json:"multi_select_setting,omitempty"`
}

// SelectSetting holds a select field's options.
type SelectSetting struct {
	Options []FieldOption `json:"options"`
}

// FieldOption is one option of a select field.
type FieldOption struct {
	GUID string `json:"guid"`
	Name string `json:"name"`
}

// Options lists the field's options, whichever kind of select it is.
func (d FieldDef) Options() []FieldOption {
	var out []FieldOption
	for _, s := range []*SelectSetting{d.SingleSelect, d.MultiSelect} {
		if s != nil {
			out = append(out, s.Options...)
		}
	}
	return out
}

// liveAPI calls Lark with the user's access token.
type liveAPI struct {
	base  string
	http  *http.Client
	token func(context.Context) (string, error)
	calls *atomic.Int64 // requests made, for the call rate in the log
}

// apiError is a non-zero Lark code or a failed HTTP status.
type apiError struct {
	HTTP int
	Code int
	Msg  string
}

func (e *apiError) Error() string {
	if e.Code != 0 {
		return fmt.Sprintf("lark task api: code %d: %s", e.Code, e.Msg)
	}
	return fmt.Sprintf("lark task api: http %d: %s", e.HTTP, e.Msg)
}

// retryable: rate limits and server errors back off; anything else does not.
func retryable(err error) bool {
	var ae *apiError
	if !errors.As(err, &ae) {
		return true // transport
	}
	return ae.HTTP == http.StatusTooManyRequests || ae.HTTP >= 500 || ae.Code == 99991400
}

// gone: Lark's codes for a task that is deleted, or that this user may no longer see.
func gone(err error) bool {
	var ae *apiError
	if !errors.As(err, &ae) {
		return false
	}
	switch ae.Code {
	case 1470404, 1470403, 1470400:
		return true
	}
	return ae.HTTP == http.StatusNotFound
}

func (a liveAPI) get(ctx context.Context, path string, q url.Values, out any) error {
	tok, err := a.token(ctx)
	if err != nil {
		return fmt.Errorf("larktask: token: %w", err)
	}
	u := a.base + path
	if len(q) > 0 {
		u += "?" + q.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	if a.calls != nil {
		a.calls.Add(1)
	}
	resp, err := a.http.Do(req)
	if err != nil {
		return fmt.Errorf("larktask: request: %w", err)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	resp.Body.Close()
	if err != nil {
		return fmt.Errorf("larktask: read body: %w", err)
	}
	var env struct {
		Code int             `json:"code"`
		Msg  string          `json:"msg"`
		Data json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(body, &env); err != nil {
		return &apiError{HTTP: resp.StatusCode, Msg: "undecodable response"}
	}
	if env.Code != 0 || resp.StatusCode >= 400 {
		return &apiError{HTTP: resp.StatusCode, Code: env.Code, Msg: env.Msg}
	}
	if out == nil {
		return nil
	}
	return json.Unmarshal(env.Data, out)
}

// page is one page of a Lark list.
type page struct {
	Items     []json.RawMessage `json:"items"`
	HasMore   bool              `json:"has_more"`
	PageToken string            `json:"page_token"`
}

// maxPages bounds one listing (100 a page).
const maxPages = 20

func (a liveAPI) list(ctx context.Context, path string, q url.Values) ([]json.RawMessage, error) {
	var all []json.RawMessage
	q.Set("page_size", "100")
	for i := 0; i < maxPages; i++ {
		var p page
		if err := a.get(ctx, path, q, &p); err != nil {
			return nil, err
		}
		all = append(all, p.Items...)
		if !p.HasMore || p.PageToken == "" {
			break
		}
		q.Set("page_token", p.PageToken)
	}
	return all, nil
}

func decodeTasks(items []json.RawMessage) ([]Task, error) {
	out := make([]Task, 0, len(items))
	for _, it := range items {
		var t Task
		if err := json.Unmarshal(it, &t); err != nil {
			return nil, fmt.Errorf("larktask: decode task: %w", err)
		}
		t.Raw = it
		out = append(out, t)
	}
	return out, nil
}

func (a liveAPI) Self(ctx context.Context) (string, error) {
	var d struct {
		OpenID string `json:"open_id"`
	}
	if err := a.get(ctx, "/authen/v1/user_info", nil, &d); err != nil {
		return "", err
	}
	if d.OpenID == "" {
		return "", errors.New("larktask: user_info has no open_id")
	}
	return d.OpenID, nil
}

func (a liveAPI) TasklistTasks(ctx context.Context, tasklist string) ([]Task, error) {
	items, err := a.list(ctx, "/task/v2/tasklists/"+url.PathEscape(tasklist)+"/tasks",
		url.Values{"completed": {"false"}, "user_id_type": {"open_id"}})
	if err != nil {
		return nil, err
	}
	return decodeTasks(items)
}

func (a liveAPI) MyTasks(ctx context.Context) ([]Task, error) {
	items, err := a.list(ctx, "/task/v2/tasks",
		url.Values{"type": {"my_tasks"}, "completed": {"false"}, "user_id_type": {"open_id"}})
	if err != nil {
		return nil, err
	}
	return decodeTasks(items)
}

func (a liveAPI) Updated(ctx context.Context, since string) ([]Task, string, error) {
	q := url.Values{"user_id_type": {"open_id"}, "page_size": {"100"}, "page_token": {since}}
	var all []json.RawMessage
	next := since
	for i := 0; i < maxPages; i++ {
		var p page
		if err := a.get(ctx, "/task/v2/task_v2/list_related_task", q, &p); err != nil {
			return nil, "", err
		}
		all = append(all, p.Items...)
		if p.PageToken != "" {
			next = p.PageToken
		}
		if !p.HasMore || p.PageToken == "" {
			break
		}
		q.Set("page_token", p.PageToken)
	}
	ts, err := decodeTasks(all)
	return ts, next, err
}

func (a liveAPI) Task(ctx context.Context, guid string) (Task, error) {
	var d struct {
		Task json.RawMessage `json:"task"`
	}
	if err := a.get(ctx, "/task/v2/tasks/"+url.PathEscape(guid), url.Values{"user_id_type": {"open_id"}}, &d); err != nil {
		if gone(err) {
			return Task{}, ErrGone
		}
		return Task{}, err
	}
	ts, err := decodeTasks([]json.RawMessage{d.Task})
	if err != nil {
		return Task{}, err
	}
	return ts[0], nil
}

func (a liveAPI) Comments(ctx context.Context, guid string) ([]Comment, error) {
	items, err := a.list(ctx, "/task/v2/comments", url.Values{
		"resource_type": {"task"}, "resource_id": {guid}, "direction": {"asc"}, "user_id_type": {"open_id"},
	})
	if err != nil {
		if gone(err) {
			return nil, ErrGone
		}
		return nil, err
	}
	out := make([]Comment, 0, len(items))
	for _, it := range items {
		var c Comment
		if err := json.Unmarshal(it, &c); err != nil {
			return nil, fmt.Errorf("larktask: decode comment: %w", err)
		}
		c.Raw = it
		out = append(out, c)
	}
	return out, nil
}

func (a liveAPI) CustomField(ctx context.Context, guid string) (FieldDef, error) {
	var d struct {
		CustomField FieldDef `json:"custom_field"`
	}
	err := a.get(ctx, "/task/v2/custom_fields/"+url.PathEscape(guid), url.Values{"user_id_type": {"open_id"}}, &d)
	return d.CustomField, err
}

// millis parses Lark's millisecond strings; zero for "0" or junk.
func millis(s string) time.Time {
	n, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
	if err != nil || n <= 0 {
		return time.Time{}
	}
	return time.UnixMilli(n).UTC()
}

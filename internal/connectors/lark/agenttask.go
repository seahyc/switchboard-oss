package lark

// Lark's task agents. A task whose assignee is this app (Lark Tasks shows it
// under the bot as "Owned by Agent") is work given to the bot. The app's
// connection then carries task.task.update_user_access_v2 events for it
// (created, commented, started or stopped by a person); the bot answers on the
// task as itself: comments, the agent status shown on the task, the task's
// step log, and an execution's state. The user's own task feed (the larktask
// connector, polled with the user's login) sees the same tasks, so an event
// another client of the app took is never the only way to learn of one.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"time"

	larkcore "github.com/larksuite/oapi-sdk-go/v3/core"
	larkevent "github.com/larksuite/oapi-sdk-go/v3/event"

	"github.com/seahyc/switchboard-oss/internal/connectors"
)

// AgentTaskEventType is the event Lark sends an app about tasks assigned to it.
const AgentTaskEventType = "task.task.update_user_access_v2"

// AgentTaskEvent is one task.task.update_user_access_v2 event: what happened
// (EventTypes, e.g. task_create, task_comment_create, task_agent_start,
// task_agent_stop) on a task assigned to the app.
type AgentTaskEvent struct {
	EventID     string          `json:"event_id"`
	TaskGUID    string          `json:"task_guid"`
	EventTypes  []string        `json:"event_types,omitempty"`
	Action      string          `json:"action,omitempty"` // START or STOP (task_agent_start/stop)
	ExecutionID string          `json:"execution_id,omitempty"`
	CommentID   string          `json:"comment_id,omitempty"`
	CreateTime  string          `json:"create_time,omitempty"`
	Raw         json.RawMessage `json:"raw,omitempty"`
}

// SetAgentTasks registers where agent task events go. Call before Connect.
func (c *Connector) SetAgentTasks(fn func(AgentTaskEvent)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.agentTasks = fn
}

// AppID is the app this connector's bot is.
func (c *Connector) AppID() string { return c.cfg.AppID }

// parseAgentTaskEvent reads an event body: the 2.0 envelope ({"header":
// {"event_id"}, "event": {...}}), with the task fields in "event".
func parseAgentTaskEvent(body []byte) (AgentTaskEvent, bool) {
	var env struct {
		Header struct {
			EventID    string `json:"event_id"`
			CreateTime string `json:"create_time"`
		} `json:"header"`
		Event json.RawMessage `json:"event"`
	}
	if json.Unmarshal(body, &env) != nil {
		return AgentTaskEvent{}, false
	}
	inner := env.Event
	if len(inner) == 0 {
		inner = body
	}
	var ev AgentTaskEvent
	if json.Unmarshal(inner, &ev) != nil {
		return AgentTaskEvent{}, false
	}
	if ev.EventID == "" {
		ev.EventID = env.Header.EventID
	}
	if ev.CreateTime == "" {
		ev.CreateTime = env.Header.CreateTime
	}
	if ev.EventID == "" || !taskGUID.MatchString(ev.TaskGUID) {
		return AgentTaskEvent{}, false
	}
	if ev.Action != "START" && ev.Action != "STOP" {
		ev.Action = ""
	}
	ev.Raw = append(json.RawMessage(nil), inner...)
	return ev, true
}

// onAgentTaskEvent hands a received event on.
func (c *Connector) onAgentTaskEvent(_ context.Context, req *larkevent.EventReq) error {
	ev, ok := parseAgentTaskEvent(req.Body)
	if !ok {
		c.log.Warn("lark agent task event unreadable")
		return nil
	}
	c.mu.Lock()
	fn := c.agentTasks
	c.mu.Unlock()
	c.log.Info("lark agent task event", "task", ev.TaskGUID, "types", strings.Join(ev.EventTypes, ","), "action", ev.Action)
	if fn != nil {
		fn(ev)
	}
	return nil
}

var taskGUID = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

// execution states of report_execution_state.
var executionStates = map[string]int{"running": 1, "blocked": 2, "completed": 3, "stopped": 4, "failed": 5}

const maxTaskComment = 3000

// BotTask implements connectors.BotTasker.
func (c *Connector) BotTask(ctx context.Context, req connectors.BotTaskRequest, mayAsk func(string) bool) (connectors.BotTaskResult, error) {
	guid := strings.TrimSpace(req.TaskGUID)
	if !taskGUID.MatchString(guid) {
		return connectors.BotTaskResult{}, errors.New("lark bot task: task_guid must be a task guid")
	}
	var got struct {
		Task struct {
			Creator struct {
				ID   string `json:"id"`
				Type string `json:"type"`
			} `json:"creator"`
			Members []struct {
				ID   string `json:"id"`
				Type string `json:"type"`
				Role string `json:"role"`
			} `json:"members"`
		} `json:"task"`
	}
	if err := c.botTaskAPI(ctx, http.MethodGet, "/open-apis/task/v2/tasks/"+guid, nil, &got); err != nil {
		return connectors.BotTaskResult{}, err
	}
	assigned := false
	for _, m := range got.Task.Members {
		if m.Type == "app" && m.ID == c.cfg.AppID && m.Role == "assignee" {
			assigned = true
		}
	}
	if !assigned {
		return connectors.BotTaskResult{}, fmt.Errorf("%w: the task is not assigned to this bot", connectors.ErrBotNotAllowed)
	}
	if mayAsk != nil && (got.Task.Creator.Type != "user" || !mayAsk(got.Task.Creator.ID)) {
		return connectors.BotTaskResult{}, fmt.Errorf("%w: the task was made by someone the bot does not take work from", connectors.ErrBotNotAllowed)
	}
	exec := strings.TrimSpace(req.ExecutionID)
	withExec := func(m map[string]any) map[string]any {
		if exec != "" {
			m["execution_id"] = exec
		}
		return m
	}
	switch req.Op {
	case "comment":
		text := strings.TrimSpace(req.Text)
		if text == "" {
			return connectors.BotTaskResult{}, errors.New("lark bot task: comment text is empty")
		}
		if r := []rune(text); len(r) > maxTaskComment {
			text = string(r[:maxTaskComment-1]) + "…"
		}
		var made struct {
			Comment struct {
				ID string `json:"id"`
			} `json:"comment"`
		}
		err := c.botTaskAPI(ctx, http.MethodPost, "/open-apis/task/v2/comments",
			withExec(map[string]any{"content": text, "resource_type": "task", "resource_id": guid}), &made)
		return connectors.BotTaskResult{CommentID: made.Comment.ID}, err
	case "status":
		if req.Status < 1 || req.Status > 4 {
			return connectors.BotTaskResult{}, errors.New("lark bot task: status must be 1 to 4")
		}
		task := map[string]any{"agent_task_status": req.Status}
		fields := []string{"agent_task_status"}
		if p := strings.TrimSpace(req.Progress); p != "" {
			task["agent_task_progress"] = clipRunes(p, 100)
			fields = append(fields, "agent_task_progress")
		}
		return connectors.BotTaskResult{}, c.botTaskAPI(ctx, http.MethodPatch, "/open-apis/task/v2/tasks/"+guid,
			withExec(map[string]any{"task": task, "update_fields": fields}), nil)
	case "steps":
		var steps []map[string]any
		now := c.now().Unix() // seconds: Lark refuses milliseconds here (code 9499)
		for _, s := range req.Steps {
			if s = strings.TrimSpace(s); s != "" {
				steps = append(steps, map[string]any{"content": clipRunes(s, 500), "timestamp": now})
			}
		}
		if len(steps) == 0 {
			return connectors.BotTaskResult{}, errors.New("lark bot task: no steps")
		}
		return connectors.BotTaskResult{}, c.botTaskAPI(ctx, http.MethodPost, "/open-apis/task/v2/agent_task_step_info/append_task_steps",
			withExec(map[string]any{"task_guid": guid, "task_steps": steps}), nil)
	case "report":
		state, ok := executionStates[req.State]
		if !ok || exec == "" {
			return connectors.BotTaskResult{}, errors.New("lark bot task: a report needs execution_id and a state (running, blocked, completed, stopped, failed)")
		}
		return connectors.BotTaskResult{}, c.botTaskAPI(ctx, http.MethodPost, "/open-apis/task/v2/agent_task_execution/report_execution_state",
			map[string]any{"task_guid": guid, "execution_id": exec, "state": state}, nil)
	}
	return connectors.BotTaskResult{}, fmt.Errorf("lark bot task: unknown op %q", req.Op)
}

// botTaskAPI calls the Task API as the app (its tenant token) and decodes data into out.
func (c *Connector) botTaskAPI(ctx context.Context, method, path string, body any, out any) error {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	req := &larkcore.ApiReq{HttpMethod: method, ApiPath: path, Body: body,
		QueryParams:               larkcore.QueryParams{"user_id_type": []string{"open_id"}},
		SupportedAccessTokenTypes: []larkcore.AccessTokenType{larkcore.AccessTokenTypeTenant}}
	resp, err := c.client.Do(ctx, req)
	if err != nil {
		return fmt.Errorf("lark bot task: %w", err)
	}
	var answer struct {
		Code int             `json:"code"`
		Msg  string          `json:"msg"`
		Data json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(resp.RawBody, &answer); err != nil {
		return fmt.Errorf("lark bot task: HTTP %d, no JSON answer", resp.StatusCode)
	}
	if answer.Code != 0 {
		return fmt.Errorf("lark bot task: %w", &larkRefused{answer.Code, answer.Msg})
	}
	if out != nil && len(answer.Data) > 0 {
		return json.Unmarshal(answer.Data, out)
	}
	return nil
}

func clipRunes(s string, n int) string {
	if r := []rune(s); len(r) > n {
		return string(r[:n-1]) + "…"
	}
	return s
}

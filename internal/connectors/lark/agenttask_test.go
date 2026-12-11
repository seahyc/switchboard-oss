package lark

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	lark "github.com/larksuite/oapi-sdk-go/v3"

	"github.com/seahyc/switchboard-oss/internal/connectors"
)

const agentTask = "0f6a8d3c-1111-4222-8333-944455556666"

// fakeLarkTasks is the Task API for a bot, in memory.
type fakeLarkTasks struct {
	mu       sync.Mutex
	creator  string
	assignee string // the app assigned to the task
	writes   []string
	bodies   []map[string]any
}

func (f *fakeLarkTasks) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	switch {
	case strings.HasSuffix(r.URL.Path, "/tenant_access_token/internal"):
		_, _ = io.WriteString(w, `{"code":0,"tenant_access_token":"t-test","expire":7200}`)
	case r.Method == http.MethodGet && r.URL.Path == "/open-apis/task/v2/tasks/"+agentTask:
		_, _ = io.WriteString(w, `{"code":0,"data":{"task":{"creator":{"id":"`+f.creator+`","type":"user"},
			"members":[{"id":"`+f.assignee+`","type":"app","role":"assignee"},{"id":"`+f.creator+`","type":"user","role":"follower"}]}}}`)
	default:
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		if r.Header.Get("Authorization") != "Bearer t-test" {
			body["auth"] = r.Header.Get("Authorization")
		}
		f.writes = append(f.writes, r.Method+" "+r.URL.Path)
		f.bodies = append(f.bodies, body)
		_, _ = io.WriteString(w, `{"code":0,"data":{"comment":{"id":"c_new"}}}`)
	}
}

func agentConnector(t *testing.T, fake *fakeLarkTasks) *Connector {
	t.Helper()
	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)
	return &Connector{cfg: Config{AppID: "cli_app"}, client: lark.NewClient("cli_app", "secret", lark.WithOpenBaseUrl(srv.URL)),
		log: slog.New(slog.NewTextHandler(io.Discard, nil)), now: func() time.Time { return time.UnixMilli(1796970000000) }}
}

func TestBotWorksOnATaskGivenToIt(t *testing.T) {
	fake := &fakeLarkTasks{creator: "ou_owner", assignee: "cli_app"}
	c := agentConnector(t, fake)
	ctx := context.Background()
	owner := func(id string) bool { return id == "ou_owner" }
	res, err := c.BotTask(ctx, connectors.BotTaskRequest{TaskGUID: agentTask, Op: "comment", Text: "Churn was 4.1%.", ExecutionID: "x1"}, owner)
	if err != nil || res.CommentID != "c_new" {
		t.Fatalf("comment: %+v %v", res, err)
	}
	if _, err := c.BotTask(ctx, connectors.BotTaskRequest{TaskGUID: agentTask, Op: "status", Status: 2, Progress: "Reading the sheet"}, owner); err != nil {
		t.Fatal(err)
	}
	if _, err := c.BotTask(ctx, connectors.BotTaskRequest{TaskGUID: agentTask, Op: "steps", Steps: []string{"Read the sheet", " "}}, owner); err != nil {
		t.Fatal(err)
	}
	if _, err := c.BotTask(ctx, connectors.BotTaskRequest{TaskGUID: agentTask, Op: "report", State: "stopped", ExecutionID: "x1"}, owner); err != nil {
		t.Fatal(err)
	}
	want := []string{"POST /open-apis/task/v2/comments", "PATCH /open-apis/task/v2/tasks/" + agentTask,
		"POST /open-apis/task/v2/agent_task_step_info/append_task_steps", "POST /open-apis/task/v2/agent_task_execution/report_execution_state"}
	if strings.Join(fake.writes, "|") != strings.Join(want, "|") {
		t.Fatalf("writes = %v", fake.writes)
	}
	b := fake.bodies
	if b[0]["content"] != "Churn was 4.1%." || b[0]["resource_id"] != agentTask || b[0]["execution_id"] != "x1" || b[0]["auth"] != nil {
		t.Fatalf("comment body = %v", b[0])
	}
	task := b[1]["task"].(map[string]any)
	if task["agent_task_status"] != float64(2) || task["agent_task_progress"] != "Reading the sheet" {
		t.Fatalf("status body = %v", b[1])
	}
	steps := b[2]["task_steps"].([]any)
	if len(steps) != 1 || steps[0].(map[string]any)["content"] != "Read the sheet" || steps[0].(map[string]any)["timestamp"] != float64(1796970000) {
		t.Fatalf("steps body = %v", b[2])
	}
	if b[3]["state"] != float64(4) || b[3]["execution_id"] != "x1" {
		t.Fatalf("report body = %v", b[3])
	}
}

func TestBotRefusesTasksNotGivenToItByItsPeople(t *testing.T) {
	ctx := context.Background()
	owner := func(id string) bool { return id == "ou_owner" }
	for name, fake := range map[string]*fakeLarkTasks{
		"another app's task": {creator: "ou_owner", assignee: "cli_other"},
		"a colleague's task": {creator: "ou_colleague", assignee: "cli_app"},
	} {
		c := agentConnector(t, fake)
		_, err := c.BotTask(ctx, connectors.BotTaskRequest{TaskGUID: agentTask, Op: "comment", Text: "hi"}, owner)
		if !errors.Is(err, connectors.ErrBotNotAllowed) || len(fake.writes) != 0 {
			t.Fatalf("%s: err %v writes %v", name, err, fake.writes)
		}
	}
	c := agentConnector(t, &fakeLarkTasks{creator: "ou_owner", assignee: "cli_app"})
	if _, err := c.BotTask(ctx, connectors.BotTaskRequest{TaskGUID: "../tasks", Op: "comment", Text: "x"}, owner); err == nil {
		t.Fatal("a bad task id was accepted")
	}
}

func TestAgentTaskEventIsRead(t *testing.T) {
	body := `{"schema":"2.0","header":{"event_id":"e1","event_type":"task.task.update_user_access_v2","create_time":"1796970000000"},
		"event":{"task_guid":"` + agentTask + `","event_types":["task_agent_start"],"action":"START","execution_id":"x9"}}`
	ev, ok := parseAgentTaskEvent([]byte(body))
	if !ok || ev.EventID != "e1" || ev.TaskGUID != agentTask || ev.Action != "START" || ev.ExecutionID != "x9" || !strings.Contains(string(ev.Raw), "x9") {
		t.Fatalf("event = %+v %v", ev, ok)
	}
	if _, ok := parseAgentTaskEvent([]byte(`{"event":{"task_guid":"nope"}}`)); ok {
		t.Fatal("an event without ids was read")
	}
}

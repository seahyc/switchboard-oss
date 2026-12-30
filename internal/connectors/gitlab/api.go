package gitlab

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
	"time"
)

// Response is one GitLab REST answer.
type Response struct {
	Status     int
	Body       json.RawMessage
	RetryAfter time.Duration // from a Retry-After header (429), zero when absent
}

// Caller makes one GitLab REST call. path is relative to the API root
// ("/projects/12/merge_requests"), token goes in the PRIVATE-TOKEN header. A
// non-2xx answer is a Response with its Status, not an error: err is for
// transport failures. Tests inject their own.
type Caller interface {
	Call(ctx context.Context, token, method, path string, query url.Values, body any) (Response, error)
}

// HTTPCaller is the real Caller: the REST API of a GitLab instance.
type HTTPCaller struct {
	BaseURL string // e.g. https://gitlab.example.com
	Client  *http.Client
}

// Call implements Caller.
func (h HTTPCaller) Call(ctx context.Context, token, method, path string, query url.Values, body any) (Response, error) {
	full := strings.TrimRight(h.BaseURL, "/") + "/api/v4" + path
	if len(query) > 0 {
		full += "?" + query.Encode()
	}
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return Response{}, err
		}
		rd = strings.NewReader(string(b))
	}
	req, err := http.NewRequestWithContext(ctx, method, full, rd)
	if err != nil {
		return Response{}, err
	}
	req.Header.Set("PRIVATE-TOKEN", token)
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	cl := h.Client
	if cl == nil {
		cl = &http.Client{Timeout: 30 * time.Second}
	}
	resp, err := cl.Do(req)
	if err != nil {
		// The URL can carry project paths but never the token (a header); still, keep only the cause.
		var ue *url.Error
		if errors.As(err, &ue) {
			err = ue.Err
		}
		return Response{}, fmt.Errorf("gitlab: %s %s: %w", method, path, err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, 32<<20))
	if err != nil {
		return Response{}, err
	}
	r := Response{Status: resp.StatusCode, Body: b}
	if ra := resp.Header.Get("Retry-After"); ra != "" {
		if secs, err := strconv.Atoi(strings.TrimSpace(ra)); err == nil && secs > 0 {
			r.RetryAfter = time.Duration(secs) * time.Second
		}
	}
	return r, nil
}

// Errors the connector tells apart.
var (
	errAuth        = errors.New("gitlab: token refused (HTTP 401/403)")
	errRateLimited = errors.New("gitlab: rate limited (HTTP 429)")
	errNotFound    = errors.New("gitlab: not found")
	errBudget      = errors.New("gitlab: call budget for this tick spent")
)

// GitLab's JSON, the parts used.
type userJSON struct {
	ID       int64  `json:"id"`
	Username string `json:"username"`
	Name     string `json:"name"`
}

type mrJSON struct {
	ID          int64      `json:"id"`
	IID         int        `json:"iid"`
	ProjectID   int        `json:"project_id"`
	Title       string     `json:"title"`
	Description string     `json:"description"`
	State       string     `json:"state"`
	WebURL      string     `json:"web_url"`
	SHA         string     `json:"sha"`
	UserNotes   int        `json:"user_notes_count"`
	CreatedAt   time.Time  `json:"created_at"`
	UpdatedAt   time.Time  `json:"updated_at"`
	MergedAt    *time.Time `json:"merged_at"`
	ClosedAt    *time.Time `json:"closed_at"`
	Author      *userJSON  `json:"author"`
	MergedBy    *userJSON  `json:"merged_by"`
	ClosedBy    *userJSON  `json:"closed_by"`
	Reviewers   []userJSON `json:"reviewers"`
	Assignees   []userJSON `json:"assignees"`
	Assignee    *userJSON  `json:"assignee"`
	References  struct {
		Full string `json:"full"`
	} `json:"references"`
}

type noteJSON struct {
	ID           int64           `json:"id"`
	Body         string          `json:"body"`
	System       bool            `json:"system"`
	Type         string          `json:"type"`
	DiscussionID string          `json:"discussion_id"`
	CreatedAt    time.Time       `json:"created_at"`
	Author       userJSON        `json:"author"`
	Position     json.RawMessage `json:"position"`
}

type versionJSON struct {
	ID         int64  `json:"id"`
	HeadSHA    string `json:"head_commit_sha"`
	HeadCommit struct {
		ID string `json:"id"`
	} `json:"head_commit"`
	CreatedAt time.Time `json:"created_at"`
	Author    *userJSON `json:"author"`
}

func (v versionJSON) head() string {
	if v.HeadSHA != "" {
		return v.HeadSHA
	}
	return v.HeadCommit.ID
}

// projectPath is "group/project" from the MR's full reference ("group/project!12").
func (m mrJSON) projectPath() string {
	p, _, _ := strings.Cut(m.References.Full, "!")
	return p
}

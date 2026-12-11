package watch

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/itchyny/gojq"

	"github.com/seahyc/switchboard-oss/internal/store"
)

// Outcomes a decision can have.
const (
	Wake   = "wake"
	Digest = "digest"
	Drop   = "drop"
	// next is a model's "not this watcher": evaluation goes on to the next one.
	next = "next"
)

// Limits on what a subscriber can write.
const (
	MaxExpr         = 4000
	MaxInstructions = 2000
	MaxWatchers     = 100
	MaxHistory      = 20
	MaxContextFiles = 8
	MaxContextNote  = 2000
	jqTimeout       = 100 * time.Millisecond
	// DefaultMaxWakeAge: an event older than this (a backfill, a replay) is
	// never woken on: it goes to the digest. A watcher can opt out (wake_old).
	DefaultMaxWakeAge = 48 * time.Hour
)

// Watcher is one watcher's spec, as a subscriber writes it.
type Watcher struct {
	Description string `json:"description,omitempty"`
	// Enabled defaults to true.
	Enabled *bool `json:"enabled,omitempty"`
	// Priority orders watchers: lower first, then by name. The first match decides.
	Priority int `json:"priority"`
	// Source, when set, limits the watcher to events of that source (the view's
	// source: gmail, drive, lark, larkmail, larktask, telegram, whatsapp, …).
	Source string `json:"source,omitempty"`
	// Accounts, when set, limits it to events seen through these accounts
	// ("*", "<platform>:*" or exact), within the subscriber's scope.
	Accounts []string `json:"accounts,omitempty"`
	// Match is jq over the event view: truthy = match.
	Match string `json:"match"`
	// Transform is jq producing the wake or digest text (a string or an object);
	// none = a one-line summary.
	Transform string `json:"transform,omitempty"`
	// Action: wake, digest, drop, or decide:<model>.
	Action string `json:"action"`
	// Jev is an inline yes/no question (the inbox rules' shape): when the
	// probability is below the threshold, evaluation goes on to the next watcher.
	Jev *InlineJev `json:"jev,omitempty"`
	// Lane runs wakes in a lane of their own (the bot's conversation key).
	Lane string `json:"lane,omitempty"`
	// WakeOld lets this watcher wake on events older than DefaultMaxWakeAge.
	WakeOld bool `json:"wake_old,omitempty"`
}

// InlineJev is a watcher's own question.
type InlineJev struct {
	Instructions string    `json:"instructions"`
	Criteria     *Criteria `json:"criteria,omitempty"`
	Threshold    float64   `json:"threshold,omitempty"`
}

// Criteria tell the judge what yes and no mean.
type Criteria struct {
	True  string `json:"true"`
	False string `json:"false"`
}

// Model is a decision model's spec.
type Model struct {
	Description string `json:"description,omitempty"`
	// Engine is the judge: "jev" (TypeSafe System One), the only one so far.
	Engine string `json:"engine,omitempty"`
	// JevModel is the judge's model name (default jev-latest).
	JevModel     string    `json:"jev_model,omitempty"`
	Instructions string    `json:"instructions"`
	Criteria     *Criteria `json:"criteria,omitempty"`
	// Threshold: a probability at or above it is Above, below it is Below.
	Threshold float64 `json:"threshold,omitempty"`
	// Above and Below are outcomes: wake, digest, drop, or next (go on to the
	// next watcher). Defaults: wake and digest.
	Above string `json:"above,omitempty"`
	Below string `json:"below,omitempty"`
	// Recipe is the context the broker builds for the judge.
	Recipe Recipe `json:"recipe"`
}

// Recipe names what a model is given besides the event. All of it is read
// within the subscriber's scope; files only from the subscriber's allow list.
type Recipe struct {
	// Actor: who sent it, as the archive knows them within scope.
	Actor bool `json:"actor,omitempty"`
	// ChatHistory: the last n messages of the chat before the event (≤ 20).
	ChatHistory int `json:"chat_history,omitempty"`
	// ChatRelevance: the subscriber's recent decisions in this chat and how many were useful.
	ChatRelevance bool `json:"chat_relevance,omitempty"`
	// Files: context files (YC's priorities, brain facts) by path relative to
	// the context directory; each must match the subscriber's allow list.
	Files []string `json:"files,omitempty"`
	// BotContext: the note the subscriber publishes about its current work.
	BotContext bool `json:"bot_context,omitempty"`
}

// DefaultThreshold is the judge threshold when none is given.
const DefaultThreshold = 0.7

func validOutcome(o string, allowNext bool) bool {
	return o == Wake || o == Digest || o == Drop || (allowNext && o == next)
}

// ModelName returns the model a decide:<model> action names.
func ModelName(action string) (string, bool) {
	return strings.CutPrefix(action, "decide:")
}

// decodeStrict decodes JSON with unknown fields refused.
func decodeStrict(b []byte, v any) error {
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return err
	}
	if dec.More() {
		return errors.New("trailing data")
	}
	return nil
}

// ParseWatcher reads and checks a watcher spec. models is the subscriber's
// live model names (a decide action must name one).
func ParseWatcher(b []byte, models map[string]bool) (Watcher, error) {
	var w Watcher
	if err := decodeStrict(b, &w); err != nil {
		return w, fmt.Errorf("watcher: %w", err)
	}
	if len(w.Description) > 500 {
		return w, errors.New("description: at most 500 characters")
	}
	if strings.TrimSpace(w.Match) == "" {
		return w, errors.New("match: a jq expression is required (use true to match everything)")
	}
	if _, err := CompileJQ(w.Match); err != nil {
		return w, fmt.Errorf("match: %w", err)
	}
	if w.Transform != "" {
		if _, err := CompileJQ(w.Transform); err != nil {
			return w, fmt.Errorf("transform: %w", err)
		}
	}
	if m, ok := ModelName(w.Action); ok {
		if !store.ValidWatchName(m) {
			return w, fmt.Errorf("action: decide:<model> names a model")
		}
		if models != nil && !models[m] {
			return w, fmt.Errorf("action: no model named %q (create it first)", m)
		}
	} else if !validOutcome(w.Action, false) {
		return w, errors.New("action: wake, digest, drop or decide:<model>")
	}
	if w.Jev != nil {
		if _, ok := ModelName(w.Action); ok {
			return w, errors.New("jev: an inline question and decide:<model> cannot be combined")
		}
		if err := checkQuestion(w.Jev.Instructions, w.Jev.Criteria, w.Jev.Threshold); err != nil {
			return w, fmt.Errorf("jev: %w", err)
		}
	}
	for _, a := range w.Accounts {
		sc := store.Scope{Accounts: []string{a}}
		if err := sc.Validate(); err != nil {
			return w, fmt.Errorf("accounts: %w", err)
		}
	}
	if w.Lane != "" && !store.ValidWatchName(w.Lane) {
		return w, errors.New("lane: 1-64 letters, digits, '.', '_' or '-'")
	}
	return w, nil
}

func checkQuestion(instructions string, c *Criteria, threshold float64) error {
	if strings.TrimSpace(instructions) == "" || len(instructions) > MaxInstructions {
		return fmt.Errorf("instructions: 1-%d characters", MaxInstructions)
	}
	if c != nil && (strings.TrimSpace(c.True) == "" || strings.TrimSpace(c.False) == "" || len(c.True)+len(c.False) > MaxInstructions) {
		return errors.New("criteria: true and false are both required")
	}
	if threshold < 0 || threshold > 1 {
		return errors.New("threshold: between 0 and 1")
	}
	return nil
}

// ParseModel reads and checks a model spec. allowed checks a context file path
// against the subscriber's allow list.
func ParseModel(b []byte, allowed func(path string) bool) (Model, error) {
	var m Model
	if err := decodeStrict(b, &m); err != nil {
		return m, fmt.Errorf("model: %w", err)
	}
	if m.Engine == "" {
		m.Engine = "jev"
	}
	if m.Engine != "jev" {
		return m, errors.New("engine: jev is the only engine")
	}
	if err := checkQuestion(m.Instructions, m.Criteria, m.Threshold); err != nil {
		return m, err
	}
	if m.Above == "" {
		m.Above = Wake
	}
	if m.Below == "" {
		m.Below = Digest
	}
	if !validOutcome(m.Above, true) || !validOutcome(m.Below, true) {
		return m, errors.New("above/below: wake, digest, drop or next")
	}
	if m.Recipe.ChatHistory < 0 || m.Recipe.ChatHistory > MaxHistory {
		return m, fmt.Errorf("recipe.chat_history: 0-%d", MaxHistory)
	}
	if len(m.Recipe.Files) > MaxContextFiles {
		return m, fmt.Errorf("recipe.files: at most %d", MaxContextFiles)
	}
	for _, f := range m.Recipe.Files {
		if !cleanRelPath(f) {
			return m, fmt.Errorf("recipe.files: %q is not a plain relative path", f)
		}
		if allowed != nil && !allowed(f) {
			return m, fmt.Errorf("recipe.files: %q is not in this subscriber's allowed context files", f)
		}
	}
	return m, nil
}

func cleanRelPath(p string) bool {
	if p == "" || strings.HasPrefix(p, "/") || strings.Contains(p, "\\") || strings.ContainsRune(p, 0) {
		return false
	}
	for _, part := range strings.Split(p, "/") {
		if part == "" || part == "." || part == ".." || strings.HasPrefix(part, ".") {
			return false
		}
	}
	return true
}

// ---- jq ----

// CompileJQ compiles a subscriber's jq: no environment ($ENV and env are
// empty), no input or inputs, no modules (import and include fail), and the
// only variables are those the engine passes (none).
func CompileJQ(expr string) (*gojq.Code, error) {
	if len(expr) > MaxExpr {
		return nil, fmt.Errorf("longer than %d characters", MaxExpr)
	}
	q, err := gojq.Parse(expr)
	if err != nil {
		return nil, err
	}
	if len(q.Imports) > 0 || q.Meta != nil {
		return nil, errors.New("modules are not available")
	}
	return gojq.Compile(q,
		gojq.WithEnvironLoader(func() []string { return nil }),
		gojq.WithModuleLoader(noModules{}),
	)
}

type noModules struct{}

func (noModules) LoadModule(string) (*gojq.Query, error) {
	return nil, errors.New("modules are not available")
}

// errNoOutput marks a jq program that produced nothing.
var errNoOutput = errors.New("no output")

// runJQ returns the first output of code over v, within the time limit.
func runJQ(ctx context.Context, code *gojq.Code, v any) (any, error) {
	ctx, cancel := context.WithTimeout(ctx, jqTimeout)
	defer cancel()
	iter := code.RunWithContext(ctx, v)
	out, ok := iter.Next()
	if !ok {
		return nil, errNoOutput
	}
	if err, isErr := out.(error); isErr {
		var halt *gojq.HaltError
		if errors.As(err, &halt) && halt.Value() == nil {
			return nil, errNoOutput
		}
		return nil, err
	}
	return out, nil
}

func truthy(v any) bool { return v != nil && v != false }

package watch

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/seahyc/switchboard-oss/internal/store"
)

// JevURL is TypeSafe's System One endpoint: one or more "noul" questions over
// a state, each answered with the probability of yes.
const JevURL = "https://api.typesafe.ai/v1/systemone"

// Budget caps one subscriber's decision calls. Zero fields use the defaults.
type Budget struct {
	CallsPerMinute int     `json:"calls_per_minute,omitempty"`
	CallsPerDay    int     `json:"calls_per_day,omitempty"`
	USDPerDay      float64 `json:"usd_per_day,omitempty"`
}

// DefaultBudget applies to a subscriber the administrator gave none.
var DefaultBudget = Budget{CallsPerMinute: 10, CallsPerDay: 500, USDPerDay: 1}

func (b Budget) withDefaults() Budget {
	if b.CallsPerMinute <= 0 {
		b.CallsPerMinute = DefaultBudget.CallsPerMinute
	}
	if b.CallsPerDay <= 0 {
		b.CallsPerDay = DefaultBudget.CallsPerDay
	}
	if b.USDPerDay <= 0 {
		b.USDPerDay = DefaultBudget.USDPerDay
	}
	return b
}

// Grant is what the administrator gives a subscriber beyond its scope (the
// subscribers file): its decision budget and the context files its models may
// read, as path patterns relative to the context directory (path.Match).
type Grant struct {
	Scope        *store.Scope
	Budget       Budget
	ContextFiles []string
}

// AllowsFile reports whether a context file is in the subscriber's allow list.
func (g Grant) AllowsFile(p string) bool {
	if !cleanRelPath(p) {
		return false
	}
	for _, pat := range g.ContextFiles {
		if ok, _ := path.Match(pat, p); ok {
			return true
		}
	}
	return false
}

// BrokerConfig configures the broker.
type BrokerConfig struct {
	Store *store.Store
	// Grants by subscriber. A subscriber without one cannot run models.
	Grants map[string]Grant
	// JevKeyFile holds TypeSafe's API key (private, 0600). Empty: no models run;
	// every decision that needs one becomes a digest with that reason.
	JevKeyFile string
	JevURL     string
	JevModel   string
	// CostPerCall is what one judge call is counted as against USDPerDay
	// before it runs, and after it when the judge reports no token count.
	CostPerCall float64
	// USDPerMTok is the judge's price per million input tokens (output is
	// free): a call that reports its tokens is counted at this rate.
	USDPerMTok float64
	// ContextDir is the directory recipe files are read from (the brain's
	// read-only checkout); empty: recipes cannot name files.
	ContextDir string
	HTTP       *http.Client
	Now        func() time.Time
}

// Broker runs decision models for subscribers. It holds the judge's key and
// builds each model's context within the subscriber's scope.
type Broker struct {
	cfg BrokerConfig
	key string

	mu     sync.Mutex
	minute map[string][]time.Time
}

// NewBroker reads the judge's key (when configured).
func NewBroker(cfg BrokerConfig) (*Broker, error) {
	if cfg.JevURL == "" {
		cfg.JevURL = JevURL
	}
	if cfg.JevModel == "" {
		cfg.JevModel = "jev-latest"
	}
	if cfg.CostPerCall <= 0 {
		cfg.CostPerCall = DefaultCostPerCall
	}
	if cfg.USDPerMTok <= 0 {
		cfg.USDPerMTok = DefaultUSDPerMTok
	}
	if cfg.HTTP == nil {
		cfg.HTTP = &http.Client{Timeout: 20 * time.Second}
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	b := &Broker{cfg: cfg, minute: map[string][]time.Time{}}
	if cfg.Store != nil {
		// Calls used to count a flat $0.002; today's rows from then are
		// counted again at the estimate, once, so they do not spend the
		// daily dollars on the day this starts.
		if err := cfg.Store.RecostWatchUsageOnce(context.Background(), b.day(), cfg.CostPerCall); err != nil {
			return nil, fmt.Errorf("watch usage: %w", err)
		}
	}
	if cfg.JevKeyFile != "" {
		raw, err := os.ReadFile(cfg.JevKeyFile)
		if errors.Is(err, fs.ErrNotExist) {
			// A key not provisioned yet: watchers still run; decisions that need
			// a model go to the digest (Ready is false) rather than the daemon
			// failing to start.
			return b, nil
		}
		if err != nil {
			return nil, fmt.Errorf("jev key: %w", err)
		}
		if fi, err := os.Stat(cfg.JevKeyFile); err == nil && fi.Mode().Perm()&0o077 != 0 {
			return nil, fmt.Errorf("jev key %s: must not be readable by group or others", cfg.JevKeyFile)
		}
		b.key = strings.TrimSpace(string(raw))
	}
	return b, nil
}

// Ready reports whether models can run at all.
func (b *Broker) Ready() bool { return b != nil && b.key != "" }

// Grant returns a subscriber's grant.
func (b *Broker) Grant(sub string) (Grant, bool) {
	g, ok := b.cfg.Grants[sub]
	return g, ok
}

// Usage is a subscriber's decision use today against its budget.
type Usage struct {
	Day         string  `json:"day"`
	Calls       int     `json:"calls"`
	CostUSD     float64 `json:"cost_usd"`
	LastMinute  int     `json:"last_minute"`
	Budget      Budget  `json:"budget"`
	JudgeReady  bool    `json:"judge_ready"`
	CostPerCall float64 `json:"cost_per_call_usd"`
}

func (b *Broker) day() string { return b.cfg.Now().UTC().Format("2006-01-02") }

// UsageOf reports a subscriber's use today.
func (b *Broker) UsageOf(ctx context.Context, sub string) (Usage, error) {
	g := b.cfg.Grants[sub]
	calls, cost, err := b.cfg.Store.WatchUsage(ctx, sub, b.day())
	b.mu.Lock()
	n := len(b.recent(sub))
	b.mu.Unlock()
	return Usage{Day: b.day(), Calls: calls, CostUSD: cost, LastMinute: n, Budget: g.Budget.withDefaults(), JudgeReady: b.Ready(), CostPerCall: b.cfg.CostPerCall}, err
}

func (b *Broker) recent(sub string) []time.Time {
	cut := b.cfg.Now().Add(-time.Minute)
	ts := b.minute[sub]
	i := 0
	for i < len(ts) && ts[i].Before(cut) {
		i++
	}
	b.minute[sub] = ts[i:]
	return b.minute[sub]
}

// take reserves one call against the budget, or says why not.
func (b *Broker) take(ctx context.Context, sub string) error {
	g, ok := b.cfg.Grants[sub]
	if !ok {
		return fmt.Errorf("%w: %s has no grant to run models", ErrBudget, sub)
	}
	bud := g.Budget.withDefaults()
	calls, cost, err := b.cfg.Store.WatchUsage(ctx, sub, b.day())
	if err != nil {
		return err
	}
	if calls >= bud.CallsPerDay {
		return fmt.Errorf("%w: %d calls today (cap %d)", ErrBudget, calls, bud.CallsPerDay)
	}
	if cost+b.cfg.CostPerCall > bud.USDPerDay+1e-9 {
		return fmt.Errorf("%w: $%.3f today (cap $%.2f)", ErrBudget, cost, bud.USDPerDay)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.recent(sub)) >= bud.CallsPerMinute {
		return fmt.Errorf("%w: %w: %d calls in the last minute (cap %d)", ErrBudget, ErrMinuteCap, bud.CallsPerMinute, bud.CallsPerMinute)
	}
	b.minute[sub] = append(b.minute[sub], b.cfg.Now())
	return nil
}

// ErrMinuteCap is the per-minute part of ErrBudget: it passes by itself.
var ErrMinuteCap = errors.New("per-minute cap")

// ErrRejected is the judge refusing the request itself as malformed or too
// large (HTTP 400, 413 or 422): asking the same again will not help. Every
// other failure (the key, the account, a rate limit, the server) may pass.
var ErrRejected = errors.New("the judge rejected the request")

// DefaultUSDPerMTok is Jev's price per million input tokens, and
// DefaultCostPerCall a call of about 1,200 tokens: the estimate a call is
// checked against the budget with before it runs.
const (
	DefaultUSDPerMTok  = 0.042
	DefaultCostPerCall = 0.00005
)

// untake gives back the minute slot take reserved, for a call that failed.
func (b *Broker) untake(sub string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if ts := b.minute[sub]; len(ts) > 0 {
		b.minute[sub] = ts[:len(ts)-1]
	}
}

// Judge implements Judge: it checks the budget, builds the recipe's context
// within the subscriber's scope, and asks Jev.
func (b *Broker) Judge(ctx context.Context, sub string, m ModelRef, view map[string]any) (float64, float64, error) {
	c := defaultCriteria
	if m.Spec.Criteria != nil {
		c = *m.Spec.Criteria
	}
	a, cost, err := b.Ask(ctx, sub, m.Spec.JevModel, m.Spec.Recipe, view,
		map[string]Question{"q": {Instructions: m.Spec.Instructions, Criteria: &c}})
	return a["q"].P, cost, err
}

// Question is one typed question for the judge: a Noul (yes or no, with
// Criteria) or a Choice (one of Options, by key, each with what it means).
type Question struct {
	Instructions string
	Criteria     *Criteria
	Options      map[string]string
}

// Answer is the judge's answer to a Question: P for a Noul; Choice, its
// Confidence and every option's probability for a Choice.
type Answer struct {
	P          float64
	Choice     string
	Confidence float64
	Probs      map[string]float64
}

// Ask asks several questions about one event in one call, under the
// subscriber's budget, with the recipe's context. The call is counted at the
// tokens the judge reports.
func (b *Broker) Ask(ctx context.Context, sub, model string, r Recipe, view map[string]any, qs map[string]Question) (map[string]Answer, float64, error) {
	if !b.Ready() {
		return nil, 0, fmt.Errorf("%w: no judge key is configured", ErrBudget)
	}
	if err := b.take(ctx, sub); err != nil {
		return nil, 0, err
	}
	state, err := b.State(ctx, sub, r, view)
	if err != nil {
		return nil, 0, fmt.Errorf("context: %w", err)
	}
	if model == "" {
		model = b.cfg.JevModel
	}
	answers, tokens, err := b.ask(ctx, model, state, qs)
	if err != nil && tokens == 0 {
		b.untake(sub) // nothing was billed: a failed call does not use the caps
		return nil, 0, err
	}
	cost := b.cfg.CostPerCall
	if tokens > 0 {
		cost = float64(tokens) * b.cfg.USDPerMTok / 1e6
	}
	if _, _, uerr := b.cfg.Store.AddWatchUsage(ctx, sub, b.day(), 1, cost); uerr != nil && err == nil {
		err = uerr
	}
	return answers, cost, err
}

// State is what the judge is given: the event and the recipe's context. It is
// exported so a dry run can show it.
func (b *Broker) State(ctx context.Context, sub string, r Recipe, view map[string]any) (map[string]any, error) {
	g, ok := b.cfg.Grants[sub]
	if !ok || g.Scope == nil {
		return nil, fmt.Errorf("%s has no scope", sub)
	}
	ev := map[string]any{}
	for _, k := range []string{"source", "kind", "at", "actor", "subject", "text", "link", "chat_type", "mentions"} {
		if v, ok := view[k]; ok {
			ev[k] = v
		}
	}
	if raw, ok := view["raw"].(map[string]any); ok {
		d := map[string]any{}
		for k, v := range raw {
			if k != "seq" {
				d[k] = v
			}
		}
		ev["details"] = d
	}
	state := map[string]any{"event": ev}
	chat, _ := view["chat"].(string)
	platform, _ := view["platform"].(string)
	if r.Actor {
		actor, _ := view["actor"].(map[string]any)
		id, _ := actor["id"].(string)
		act, err := b.cfg.Store.SenderActivityOf(ctx, platform, id, g.Scope, b.cfg.Now().Add(-90*24*time.Hour))
		if err != nil {
			return nil, err
		}
		state["sender_history_90d"] = act
	}
	if r.ChatHistory > 0 && chat != "" {
		before := b.cfg.Now()
		if at, _ := view["at"].(string); at != "" {
			if t, err := time.Parse(time.RFC3339, at); err == nil {
				before = t
			}
		}
		msgs, err := b.cfg.Store.ReadScoped(ctx, chat, store.ReadOpts{Before: before, Limit: r.ChatHistory, Desc: true}, g.Scope)
		if err != nil {
			return nil, err
		}
		hist := make([]map[string]any, 0, len(msgs))
		for i := len(msgs) - 1; i >= 0; i-- {
			m := msgs[i]
			who := m.Sender.DisplayName
			if m.Sender.IsSelf {
				who = "(the account owner)"
			}
			hist = append(hist, map[string]any{"from": who, "at": m.TS.UTC().Format(time.RFC3339), "text": clip(m.Text, 500)})
		}
		state["chat_history"] = hist
	}
	if r.ChatRelevance && chat != "" {
		rel, err := b.cfg.Store.ChatRelevanceOf(ctx, sub, chat, b.cfg.Now().Add(-30*24*time.Hour))
		if err != nil {
			return nil, err
		}
		state["chat_decisions_30d"] = rel
	}
	if r.BotContext {
		note, at, err := b.cfg.Store.WatchContext(ctx, sub)
		if err != nil {
			return nil, err
		}
		if note != "" {
			state["assistant_current_work"] = map[string]any{"note": note, "updated_at": at}
		}
	}
	if len(r.Files) > 0 {
		files := map[string]string{}
		for _, f := range r.Files {
			text, err := b.readContextFile(g, f)
			if err != nil {
				files[f] = "(unavailable: " + err.Error() + ")"
				continue
			}
			files[f] = text
		}
		state["context_files"] = files
	}
	return state, nil
}

const maxContextFile = 8 << 10

func (b *Broker) readContextFile(g Grant, rel string) (string, error) {
	if b.cfg.ContextDir == "" {
		return "", errors.New("no context directory is configured")
	}
	if !g.AllowsFile(rel) {
		return "", errors.New("not in the allowed context files")
	}
	root, err := filepath.EvalSymlinks(b.cfg.ContextDir)
	if err != nil {
		return "", err
	}
	full, err := filepath.EvalSymlinks(filepath.Join(root, filepath.FromSlash(rel)))
	if err != nil {
		return "", errors.New("not found")
	}
	r, err := filepath.Rel(root, full)
	if err != nil || r == ".." || strings.HasPrefix(r, ".."+string(filepath.Separator)) {
		return "", errors.New("outside the context directory")
	}
	// A link must land on a file the allow list admits too.
	if !g.AllowsFile(filepath.ToSlash(r)) {
		return "", errors.New("links outside the allowed context files")
	}
	f, err := os.Open(full)
	if err != nil {
		return "", errors.New("not readable")
	}
	defer f.Close()
	buf, err := io.ReadAll(io.LimitReader(f, maxContextFile+1))
	if err != nil {
		return "", err
	}
	s := string(buf)
	if len(buf) > maxContextFile {
		s = clip(s[:maxContextFile], maxContextFile) + "\n…(truncated)"
	}
	return s, nil
}

var defaultCriteria = Criteria{
	True:  "The answer to the question is yes for this event.",
	False: "The answer to the question is no for this event.",
}

func (b *Broker) ask(ctx context.Context, model string, state map[string]any, qs map[string]Question) (map[string]Answer, int, error) {
	questions := map[string]any{}
	for id, q := range qs {
		if q.Options != nil {
			questions[id] = map[string]any{"type": "choice", "instructions": q.Instructions, "criteria": q.Options}
			continue
		}
		c := defaultCriteria
		if q.Criteria != nil {
			c = *q.Criteria
		}
		questions[id] = map[string]any{"type": "noul", "instructions": q.Instructions,
			"criteria": map[string]string{"true": c.True, "false": c.False}}
	}
	body, _ := json.Marshal(map[string]any{"model": model, "state": state, "questions": questions})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, b.cfg.JevURL, bytes.NewReader(body))
	if err != nil {
		return nil, 0, err
	}
	req.Header.Set("Authorization", "Bearer "+b.key)
	req.Header.Set("Content-Type", "application/json")
	res, err := b.cfg.HTTP.Do(req)
	if err != nil {
		return nil, 0, fmt.Errorf("jev: %w", scrubKey(err, b.key))
	}
	defer res.Body.Close()
	data, _ := io.ReadAll(io.LimitReader(res.Body, 1<<20))
	if res.StatusCode != http.StatusOK {
		err := fmt.Errorf("jev: HTTP %d %s", res.StatusCode, clip(strings.ReplaceAll(string(data), b.key, "…"), 160))
		switch res.StatusCode {
		case http.StatusBadRequest, http.StatusRequestEntityTooLarge, http.StatusUnprocessableEntity:
			err = fmt.Errorf("%w: %v", ErrRejected, err)
		}
		return nil, 0, err
	}
	var out struct {
		Answers map[string]struct {
			Noul          *float64           `json:"noul"`
			Choice        string             `json:"choice"`
			Confidence    float64            `json:"confidence"`
			Probabilities map[string]float64 `json:"probabilities"`
		} `json:"answers"`
		Usage struct {
			InputTokens int `json:"input_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(data, &out); err != nil {
		return nil, 0, fmt.Errorf("jev: %w", err)
	}
	got := make(map[string]Answer, len(qs))
	for id, q := range qs {
		a, ok := out.Answers[id]
		if !ok || (q.Options == nil && a.Noul == nil) || (q.Options != nil && a.Choice == "") {
			return nil, out.Usage.InputTokens, fmt.Errorf("jev: no answer to %s", id)
		}
		if a.Noul != nil {
			got[id] = Answer{P: *a.Noul}
		} else {
			got[id] = Answer{Choice: a.Choice, Confidence: a.Confidence, Probs: a.Probabilities}
		}
	}
	return got, out.Usage.InputTokens, nil
}

func scrubKey(err error, key string) error {
	if key == "" {
		return err
	}
	return errors.New(strings.ReplaceAll(err.Error(), key, "…"))
}

// Command comprehend is an optional companion to switchboardd. It reads the
// message store READ-ONLY and emits the deterministic reply-graph projections,
// a morning brief, and (optionally) extracted commitments.
//
// Subcommands:
//
//	comprehend waiting [--json]     who's-waiting + ghosting reply-graphs (deterministic)
//	comprehend brief   [--json]     assembled morning brief (text by default)
//	comprehend commitments [--json] [--status open] extracted commitments
//	comprehend extract [--batch N] [--no-smart]     run the commitment extraction funnel
//	comprehend draft                suggest replies for waiting threads (stored, never sent)
//	comprehend health               check the store, ollama and the smart endpoint
//
// SUGGEST-ONLY: this binary never sends a message. Delivering the brief is the
// operator's job (for example a timer that pipes `comprehend brief` to a
// notifier).
//
// Models: extraction and drafting use a local ollama model. A second, stronger
// "smart" pass is off unless an OpenAI-compatible endpoint AND a model are
// named (--smart-url/--smart-model or COMPREHEND_SMART_URL/COMPREHEND_SMART_MODEL),
// so message text never leaves the machine by default.
//
// Environment:
//
//	SWITCHBOARD_TZ                     IANA zone for dates (default: local zone)
//	SWITCHBOARD_EXCLUDED_CHAT_IDS      chat ids to ignore, separated by spaces
//	SWITCHBOARD_EXCLUDED_TEXT_MARKERS  message markers to ignore, separated by "|"
//	OLLAMA_URL, OLLAMA_CONTAINER       where the local model runs
//	COMPREHEND_SMART_URL, COMPREHEND_SMART_MODEL
//	COMPREHEND_SMART_API_KEY_FILE      private file with the endpoint's bearer key
//	COMPREHEND_SMART_API_KEY           the key itself (prefer the file)
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/seahyc/switchboard-oss/internal/api"
	"github.com/seahyc/switchboard-oss/internal/comprehend"
	"github.com/seahyc/switchboard-oss/internal/llm"
	"github.com/seahyc/switchboard-oss/internal/privatefs"
)

// defaultLocalModel is small enough to run beside the daemon on a modest machine.
const defaultLocalModel = llm.DefaultAdjModel

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	cmd := os.Args[1]
	args := os.Args[2:]
	ctx := context.Background()

	if _, err := comprehend.LoadHomeLocation(); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(2)
	}

	var err error
	switch cmd {
	case "waiting":
		err = cmdWaiting(ctx, args)
	case "brief":
		err = cmdBrief(ctx, args)
	case "commitments":
		err = cmdCommitments(ctx, args)
	case "extract":
		err = cmdExtract(ctx, args)
	case "draft":
		err = cmdDraft(ctx, args)
	case "backfill-due":
		err = cmdBackfillDue(ctx, args)
	case "health":
		err = cmdHealth(ctx, args)
	case "-h", "--help", "help":
		usage()
		return
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand %q\n\n", cmd)
		usage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprint(os.Stderr, `comprehend — switchboard comprehension projections + brief (suggest-only)

usage:
  comprehend waiting       [--db PATH] [--json]
  comprehend brief         [--db PATH] [--cdb PATH] [--json]
  comprehend commitments   [--cdb PATH] [--status open|resolved|slipped] [--json]
  comprehend draft         [--db PATH] [--cdb PATH] [--max N] [--top N] [--no-smart]
  comprehend backfill-due  [--db PATH] [--cdb PATH]
  comprehend extract       [--db PATH] [--cdb PATH] [--batch N] [--no-smart] [--ollama-url URL]
  comprehend health        [--db PATH] [--ollama-url URL]

The local model runs on ollama (OLLAMA_URL, default http://127.0.0.1:11434).
The smart pass is off unless both --smart-url and --smart-model (or
COMPREHEND_SMART_URL and COMPREHEND_SMART_MODEL) name an OpenAI-compatible
endpoint. Dates use SWITCHBOARD_TZ, or the local zone when it is unset.
`)
}

// The defaults sit beside the daemon's own database (switchboardd -db).
func defaultDB() string  { return filepath.Join(api.DefaultStateDir(), "switchboard.db") }
func defaultCDB() string { return filepath.Join(api.DefaultStateDir(), "comprehend.db") }

// smartFlags are the flags of the optional stronger-model pass.
type smartFlags struct {
	url, legacyURL, model *string
	off                   *bool
}

func addSmartFlags(fs *flag.FlagSet) smartFlags {
	return smartFlags{
		off:       fs.Bool("no-smart", false, "skip the smart pass even when one is configured"),
		url:       fs.String("smart-url", os.Getenv("COMPREHEND_SMART_URL"), "OpenAI-compatible base URL for the smart pass (default $COMPREHEND_SMART_URL; empty = off)"),
		model:     fs.String("smart-model", os.Getenv("COMPREHEND_SMART_MODEL"), "model name for the smart pass (default $COMPREHEND_SMART_MODEL; empty = off)"),
		legacyURL: fs.String("chatmock-url", "", "deprecated alias for --smart-url"),
	}
}

// client returns the smart client, or nil when the pass is off. It is off
// unless an endpoint AND a model are named: there is no built-in endpoint,
// because the pass sends message text to whatever it is pointed at.
func (f smartFlags) client() (*comprehend.SmartClient, error) {
	if *f.off {
		return nil, nil
	}
	url := strings.TrimSpace(*f.url)
	if url == "" {
		url = strings.TrimSpace(*f.legacyURL)
	}
	model := strings.TrimSpace(*f.model)
	switch {
	case url == "" && model == "":
		return nil, nil
	case url == "":
		return nil, fmt.Errorf("--smart-model is set but no --smart-url (or COMPREHEND_SMART_URL); set both or neither")
	case model == "":
		return nil, fmt.Errorf("--smart-url is set but no --smart-model (or COMPREHEND_SMART_MODEL); set both or neither")
	}
	key, err := smartAPIKey()
	if err != nil {
		return nil, err
	}
	return comprehend.NewSmartClient(comprehend.SmartConfig{BaseURL: url, APIKey: key}), nil
}

// smartAPIKey reads the optional bearer key from a private file or the
// environment. There is deliberately no flag: arguments show up in `ps`.
func smartAPIKey() (string, error) {
	if path := strings.TrimSpace(os.Getenv("COMPREHEND_SMART_API_KEY_FILE")); path != "" {
		b, err := privatefs.ReadSecret(path)
		if err != nil {
			return "", fmt.Errorf("COMPREHEND_SMART_API_KEY_FILE: %w", err)
		}
		return strings.TrimSpace(string(b)), nil
	}
	return strings.TrimSpace(os.Getenv("COMPREHEND_SMART_API_KEY")), nil
}

// localModel builds the ollama client. The address comes from --ollama-url,
// then OLLAMA_URL, then OLLAMA_CONTAINER (a Docker container to look up), then
// localhost.
func localModel(ctx context.Context, url, model string) *llm.Client {
	container := strings.TrimSpace(os.Getenv("OLLAMA_CONTAINER"))
	if url == "" {
		if resolved, err := llm.ResolveOllamaURL(ctx, ""); err == nil {
			url = resolved
		}
	}
	return llm.New(llm.Config{BaseURL: url, AdjModel: model, Container: container, MinInterval: 1 * time.Second})
}

func cmdWaiting(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("waiting", flag.ExitOnError)
	dbPath := fs.String("db", defaultDB(), "switchboard.db path (read-only)")
	cdbPath := fs.String("cdb", defaultCDB(), "comprehend.db path (for stored drafts)")
	asJSON := fs.Bool("json", false, "emit JSON")
	fs.Parse(args)

	r, err := comprehend.OpenReader(*dbPath)
	if err != nil {
		return err
	}
	defer r.Close()
	proj, err := r.Project(ctx, comprehend.ProjectionConfig{Now: time.Now()})
	if err != nil {
		return err
	}
	// Attach stored suggest-only drafts to the cards (fresh ones only). Best-effort:
	// if the draft store is unavailable, cards simply carry draft=null.
	if st, err := comprehend.OpenStore(*cdbPath); err == nil {
		_ = st.AttachDrafts(ctx, proj.WaitingOnMe)
		_ = st.AttachDrafts(ctx, proj.Ghosting)
		st.Close()
	}
	// Surface the high-value "swipe right to send" cards first: draft-bearing cards
	// lead the deck, preserving the urgency order within each group.
	proj.WaitingOnMe = draftFirst(proj.WaitingOnMe)
	if *asJSON {
		return emitJSON(map[string]any{
			"generated_at":  time.Now().Format(time.RFC3339),
			"waiting_on_me": nonNil(proj.WaitingOnMe),
			"ghosting":      nonNil(proj.Ghosting),
		})
	}
	fmt.Printf("⏳ Waiting on you (%d)\n", len(proj.WaitingOnMe))
	for _, c := range proj.WaitingOnMe {
		fmt.Printf("  • %-22s %-9s %3dh  %q\n", trunc(c.Person, 22), c.Platform, c.WaitingHours, clipText(c.LastMsgText, 60))
	}
	fmt.Printf("\n👻 No reply yet from them (%d)\n", len(proj.Ghosting))
	for _, c := range proj.Ghosting {
		fmt.Printf("  • %-22s %-9s %3dh\n", trunc(c.Person, 22), c.Platform, c.WaitingHours)
	}
	return nil
}

func cmdBrief(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("brief", flag.ExitOnError)
	dbPath := fs.String("db", defaultDB(), "switchboard.db path (read-only)")
	cdbPath := fs.String("cdb", defaultCDB(), "comprehend.db path (commitments)")
	asJSON := fs.Bool("json", false, "emit JSON")
	fs.Parse(args)

	r, err := comprehend.OpenReader(*dbPath)
	if err != nil {
		return err
	}
	defer r.Close()

	var commits comprehend.CommitmentSource
	if st, err := comprehend.OpenStore(*cdbPath); err == nil {
		defer st.Close()
		commits = st
	}

	cfg := comprehend.BriefConfig{Now: time.Now()}
	brief, err := r.AssembleBrief(ctx, cfg, commits)
	if err != nil {
		return err
	}
	// Attach suggest-only drafts to the brief's waiting preview so the brief screen
	// can render send-ready cards too (same field, never auto-sent).
	if st, ok := commits.(*comprehend.Store); ok && st != nil {
		_ = st.AttachDrafts(ctx, brief.WaitingOnMe)
	}
	if *asJSON {
		return emitJSON(brief)
	}
	fmt.Print(brief.RenderText(cfg))
	return nil
}

func cmdCommitments(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("commitments", flag.ExitOnError)
	cdbPath := fs.String("cdb", defaultCDB(), "comprehend.db path")
	status := fs.String("status", "", "filter: open|resolved|slipped")
	asJSON := fs.Bool("json", false, "emit JSON")
	fs.Parse(args)

	st, err := comprehend.OpenStore(*cdbPath)
	if err != nil {
		return err
	}
	defer st.Close()
	cs, err := st.Commitments(ctx, *status)
	if err != nil {
		return err
	}
	if *asJSON {
		return emitJSON(nonNilC(cs))
	}
	fmt.Printf("commitments (%d)\n", len(cs))
	for _, c := range cs {
		due := c.Due
		if due == "" {
			due = "—"
		}
		fmt.Printf("  • [%s] %s → %s: %s (due %s, %s, conf %.2f)\n",
			c.Status, c.Who, c.ToWhom, c.What, due, c.Extractor, c.Confidence)
	}
	return nil
}

func cmdExtract(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("extract", flag.ExitOnError)
	dbPath := fs.String("db", defaultDB(), "switchboard.db path (read-only)")
	cdbPath := fs.String("cdb", defaultCDB(), "comprehend.db path")
	batch := fs.Int("batch", 50, "max candidates to process this run")
	since := fs.Duration("since", 0, "recent fast-scan: only process messages newer than now-DURATION (separate cursor; for freshness/goal-1)")
	ollamaURL := fs.String("ollama-url", "", "ollama base URL (empty → $OLLAMA_URL, then $OLLAMA_CONTAINER, then localhost)")
	ollamaModel := fs.String("ollama-model", defaultLocalModel, "local extraction model")
	smart := addSmartFlags(fs)
	fs.Parse(args)

	smartClient, err := smart.client()
	if err != nil {
		return err
	}

	r, err := comprehend.OpenReader(*dbPath)
	if err != nil {
		return err
	}
	defer r.Close()
	st, err := comprehend.OpenStore(*cdbPath)
	if err != nil {
		return err
	}
	defer st.Close()

	ex := &comprehend.Extractor{
		Reader:     r,
		Store:      st,
		Local:      localModel(ctx, *ollamaURL, *ollamaModel),
		LocalModel: *ollamaModel,
	}
	if *since > 0 {
		ex.Scope = "commitments-recent"
		ex.Floor = time.Now().Add(-*since)
	}
	if smartClient != nil { // a typed nil must not reach the interface field
		ex.Smart, ex.SmartModel = smartClient, strings.TrimSpace(*smart.model)
	}
	stats, err := ex.Run(ctx, *batch)
	if err != nil {
		return err
	}
	fmt.Printf("extract: scanned=%d cache_hits=%d escalated=%d committed=%d watermark=%s\n",
		stats.Scanned, stats.CacheHits, stats.Escalated, stats.Committed, stats.Watermark.Format(time.RFC3339))
	return nil
}

func cmdDraft(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("draft", flag.ExitOnError)
	dbPath := fs.String("db", defaultDB(), "switchboard.db path (read-only)")
	cdbPath := fs.String("cdb", defaultCDB(), "comprehend.db path")
	maxThreads := fs.Int("max", 8, "max waiting threads to draft this run")
	topN := fs.Int("top", 4, "top N threads use the smart model when one is configured")
	ollamaURL := fs.String("ollama-url", "", "ollama base URL (empty → $OLLAMA_URL, then $OLLAMA_CONTAINER, then localhost)")
	ollamaModel := fs.String("ollama-model", defaultLocalModel, "local draft model")
	smart := addSmartFlags(fs)
	fs.Parse(args)

	smartClient, err := smart.client()
	if err != nil {
		return err
	}

	r, err := comprehend.OpenReader(*dbPath)
	if err != nil {
		return err
	}
	defer r.Close()
	st, err := comprehend.OpenStore(*cdbPath)
	if err != nil {
		return err
	}
	defer st.Close()

	proj, err := r.Project(ctx, comprehend.ProjectionConfig{Now: time.Now()})
	if err != nil {
		return err
	}
	dr := &comprehend.Drafter{
		Reader: r, Store: st, Local: localModel(ctx, *ollamaURL, *ollamaModel),
		LocalModel: *ollamaModel,
		TopN:       *topN, MaxThreads: *maxThreads,
	}
	if smartClient != nil { // a typed nil must not reach the interface field
		dr.Smart, dr.SmartModel = smartClient, strings.TrimSpace(*smart.model)
	}
	stats, err := dr.GenerateForWaiting(ctx, proj.WaitingOnMe)
	if err != nil {
		return err
	}
	fmt.Printf("draft: considered=%d drafted=%d (smart=%d) skipped=%d\n",
		stats.Considered, stats.Drafted, stats.Smart, stats.Skipped)
	return nil
}

func cmdBackfillDue(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("backfill-due", flag.ExitOnError)
	dbPath := fs.String("db", defaultDB(), "switchboard.db path (read-only)")
	cdbPath := fs.String("cdb", defaultCDB(), "comprehend.db path")
	fs.Parse(args)

	r, err := comprehend.OpenReader(*dbPath)
	if err != nil {
		return err
	}
	defer r.Close()
	st, err := comprehend.OpenStore(*cdbPath)
	if err != nil {
		return err
	}
	defer st.Close()
	n, err := comprehend.BackfillDue(ctx, r, st, comprehend.HomeLocation())
	if err != nil {
		return err
	}
	fmt.Printf("backfill-due: filled %d commitment due dates\n", n)
	return nil
}

func cmdHealth(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("health", flag.ExitOnError)
	dbPath := fs.String("db", defaultDB(), "switchboard.db path (read-only)")
	ollamaURL := fs.String("ollama-url", "", "ollama base URL (empty → $OLLAMA_URL, then $OLLAMA_CONTAINER, then localhost)")
	smart := addSmartFlags(fs)
	fs.Parse(args)

	smartClient, err := smart.client()
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()

	ok := true
	if r, err := comprehend.OpenReader(*dbPath); err != nil {
		fmt.Printf("store     ✗ %v\n", err)
		ok = false
	} else {
		r.Close()
		fmt.Printf("store     ✓ %s\n", *dbPath)
	}
	local := localModel(ctx, *ollamaURL, "")
	if err := local.Health(ctx); err != nil {
		fmt.Printf("ollama    ✗ %v\n", err)
		ok = false
	} else {
		fmt.Printf("ollama    ✓ %s\n", local.BaseURL())
	}
	switch {
	case smartClient == nil:
		fmt.Println("smart     – not configured (local model only)")
	default:
		if err := smartClient.Health(ctx); err != nil {
			fmt.Printf("smart     ✗ %v\n", err)
			ok = false
		} else {
			fmt.Printf("smart     ✓ %s\n", *smart.model)
		}
	}
	if !ok {
		return fmt.Errorf("one or more health checks failed")
	}
	return nil
}

func emitJSON(v any) error {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

// draftFirst stable-partitions cards so draft-bearing ones lead (the immediately
// actionable "swipe right to send" cards), preserving relative order within each
// group so the urgency ordering is otherwise intact.
func draftFirst(cards []comprehend.WaitingCard) []comprehend.WaitingCard {
	withDraft := make([]comprehend.WaitingCard, 0, len(cards))
	without := make([]comprehend.WaitingCard, 0, len(cards))
	for _, c := range cards {
		if c.Draft != nil && *c.Draft != "" {
			withDraft = append(withDraft, c)
		} else {
			without = append(without, c)
		}
	}
	return append(withDraft, without...)
}

func nonNil(c []comprehend.WaitingCard) []comprehend.WaitingCard {
	if c == nil {
		return []comprehend.WaitingCard{}
	}
	return c
}

func nonNilC(c []comprehend.Commitment) []comprehend.Commitment {
	if c == nil {
		return []comprehend.Commitment{}
	}
	return c
}

func trunc(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n-1]) + "…"
}

func clipText(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n-1]) + "…"
}

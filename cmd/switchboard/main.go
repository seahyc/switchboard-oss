// Command switchboard is the agent-facing CLI for the switchboard daemon. It
// is a thin client over the daemon's local HTTP API (127.0.0.1:8717) and prints
// machine-readable JSON.
//
// It presents the read-only token by default, so the read/browse subcommands
// are all an agent can do with it. Subcommands that change local state need
// --admin (the administrator token). The six that write to other people (send,
// send-media, react, start-chat, tap-button, vote-poll) additionally need the
// daemon to be running with -allow-outbound, and can be put behind an approval
// hook (see sendgateGuard).
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/seahyc/switchboard-oss/internal/api"
	"github.com/seahyc/switchboard-oss/internal/privatefs"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	cmd := os.Args[1]
	args := os.Args[2:]
	ctx := context.Background()

	var err error
	switch cmd {
	// --- read / browse (safe) ---
	case "list-chats":
		err = cmdListChats(ctx, args)
	case "read":
		err = cmdRead(ctx, args)
	case "message":
		err = cmdMessage(ctx, args)
	case "search":
		err = cmdSearch(ctx, args)
	case "grep":
		err = cmdGrep(ctx, args)
	case "query-sql":
		err = cmdQuerySQL(ctx, args)
	case "mentions":
		err = cmdMentions(ctx, args)
	case "social-activity":
		err = cmdSocialActivity(ctx, args)
	case "media-text":
		err = cmdMediaText(ctx, args)
	case "extract-status":
		err = cmdExtractStatus(ctx, args)
	case "extract-now":
		err = cmdExtractNow(ctx, args)
	case "get-media":
		err = cmdGetMedia(ctx, args)
	case "ig-profile":
		err = cmdIGProfile(ctx, args)
	case "ig-stories":
		err = cmdIGStories(ctx, args)
	case "ig-feed":
		err = cmdIGFeed(ctx, args)
	case "ig-following-feed":
		err = cmdIGFollowingFeed(ctx, args)
	case "ig-following":
		err = cmdIGFollowing(ctx, args)
	case "x-following-feed":
		err = cmdXFollowingFeed(ctx, args)
	case "x-profile":
		err = cmdXProfile(ctx, args)
	case "x-ingest":
		err = cmdXIngest(ctx, args)
	case "resolve-person":
		err = cmdResolvePerson(ctx, args)
	case "core-network":
		err = cmdCoreNetwork(ctx, args)
	case "list-proposals":
		err = cmdListProposals(ctx, args)
	case "observability":
		err = cmdObservability(ctx, args)
	case "auth-status":
		err = cmdAuthStatus(ctx, args)
	case "group-invite":
		err = cmdGroupInvite(ctx, args)
	case "honcho-backfill":
		err = cmdHonchoBackfill(ctx, args)
	// --- mutations that are NOT outbound-to-people (need --admin) ---
	case "purge-chat":
		err = cmdPurgeChat(ctx, args)
	case "erase-message":
		err = cmdEraseMessage(ctx, args)
	case "backfill":
		err = cmdBackfill(ctx, args)
	case "reproject":
		err = cmdReproject(ctx, args)
	case "repair-telegram-edits":
		err = cmdRepairTelegramEdits(ctx, args)
	case "compress-log":
		err = cmdCompressLog(ctx, args)
	case "repair-telegram-text":
		err = cmdRepairTelegramText(ctx, args)
	case "resolve-proposal":
		err = cmdResolveProposal(ctx, args)
	case "merge-canonicals":
		err = cmdMergeCanonicals(ctx, args)
	case "rename-canonical":
		err = cmdRenameCanonical(ctx, args)
	case "auth-submit":
		err = cmdAuthSubmit(ctx, args)
	// --- side-effecting: outbound to real people ---
	case "send":
		err = cmdSend(ctx, args)
	case "send-media":
		err = cmdSendMedia(ctx, args)
	case "react":
		err = cmdReact(ctx, args)
	case "start-chat":
		err = cmdStartChat(ctx, args)
	case "tap-button":
		err = cmdTapButton(ctx, args)
	case "vote-poll":
		err = cmdVotePoll(ctx, args)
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
		if strings.Contains(err.Error(), "administrative credential required") {
			fmt.Fprintln(os.Stderr, "hint: this command needs the administrator token; add --admin")
		}
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "  purge-chat --db PATH --chat-id ID --confirm ID [--media-root PATH] (offline local erasure)")
	fmt.Fprintln(os.Stderr, "  erase-message --id ID [--apply] (blank one message everywhere the archive keeps it; a dry run without --apply)")
	fmt.Fprint(os.Stderr, `switchboard — agent CLI over the switchboard daemon (JSON output)

read/browse:
  list-chats        [--platform P] [--since T] [--limit N]
  read CHAT_ID      [--since T] [--before T] [--limit N] [--desc] [--full] [--raw]
  message ID        [--full] [--raw]
  search QUERY      [--platform P] [--person NAME] [--since T] [--limit N] [--full] [--raw]
  grep PATTERN      [--platform P] [--person NAME] [--since T] [--limit N] [--full] [--raw]
  query-sql SQL
  mentions          [--since T] [--limit N] [--full] [--raw]
  social-activity   [--platform x|instagram] [--sub post,repost,trend] [--since T] [--limit N] [--full] [--raw]
  get-media ID
  media-text MEDIA_ID  # text extracted from an attachment (search/grep also match it: see matched_in)
  extract-status       # attachment extraction worker and counts
  extract-now ID       # read one attachment (media id) or the documents a message links (message id) now (administrator)
  ig-profile HANDLE | ig-stories | ig-feed [--max-id M] [--limit N]
  ig-following-feed [--limit N] | ig-following
  x-following-feed  [--limit N] | x-profile HANDLE [--limit N] | x-ingest [--limit N]
  resolve-person NAME | core-network [--tier T] [--limit N] | list-proposals [--limit N] [--offset N]
  observability | auth-status PLATFORM --admin
  group-invite --chat CHAT_ID [--reset]   # group's shareable invite link
  honcho-backfill [--max-chats N] [--per-chat N]   # replay inner-tier WA-DM history → Honcho

mutations (not outbound to people; need --admin):
  backfill --chat CHAT_ID [--since T] [--before T] | reproject
  repair-telegram-edits [--chat CHAT_ID] [--samples N] [--redact] [--apply] [--db PATH]
      # give edits that an old Telegram connector applied to the replied-to message
      # back to their own messages; a dry run unless --apply. --db works on a file
      # directly (read-only for a dry run; --apply then needs the daemon stopped)
  repair-telegram-text [--chat CHAT_ID] [--samples N] [--redact] [--apply]
  compress-log      [--batch N] [--pause-ms N] [--chunk N] [--db PATH]
      # restore Telegram messages an old connector archived as empty media
      # (formatted bot replies) by reading them again from Telegram, and make
      # link-preview messages kind text; a dry run unless --apply
  resolve-proposal ID --decision approve|reject
  merge-canonicals --a ID --b ID | rename-canonical ID --name NAME
  auth-submit --platform P --field phone|code|password (--value-file PATH | --value -)
      # --value - reads the value from standard input; --value V also works but
      # shows the code or password to other local users in the process list

send / act (outbound to real people; need --admin and a daemon started with -allow-outbound):
  send --chat CHAT_ID --text TEXT [--reply-to ID]
  send-media --chat CHAT_ID --media-id MID [--text T] [--reply-to ID] [--as-document] [--mark-forwarded]
  react --chat CHAT_ID --message-id ID --emoji E
  start-chat --platform P --identifier HANDLE
  tap-button --chat CHAT_ID --message-id ID --button BUTTON_ID
  vote-poll --chat CHAT_ID --message-id ID --option OPT

common: --addr HOST:PORT (default 127.0.0.1:8717)
        --admin  use the administrator token (~/.switchboard/api.token) instead of the
                 read-only token (~/.switchboard/read.token); same as SWITCHBOARD_ADMIN=1
times (T): RFC3339, or duration-ago: 24h, 90m, 7d, 2w
message output: compact by default; --full = complete objects; --raw = also include raw platform payload
`)
}

// --- helpers ---

// useAdmin is the --admin flag of the subcommand being run. Each invocation
// runs exactly one subcommand, which registers it through newFS.
var useAdmin *bool

func newFS(name string) (*commandFlagSet, *string) {
	fs := &commandFlagSet{FlagSet: flag.NewFlagSet(name, flag.ExitOnError)}
	addr := fs.String("addr", envAddr(), "daemon API address")
	useAdmin = fs.Bool("admin", api.AdminRequested(), "use the administrator token instead of the read-only token")
	return fs, addr
}

// client presents the read-only token unless --admin (or SWITCHBOARD_ADMIN) asks
// for the administrator token.
func client(addr string) *api.Client {
	return api.NewClientWithOptions(addr, api.ClientOptions{Admin: useAdmin != nil && *useAdmin})
}

// outFlags are the output-shape flags shared by every message-returning command.
type outFlags struct {
	full, raw *bool
}

func addOutFlags(fs *commandFlagSet) outFlags {
	return outFlags{
		full: fs.Bool("full", false, "emit complete message objects instead of the compact default"),
		raw:  fs.Bool("raw", false, "include each message's raw platform payload (large; combine with --full)"),
	}
}

// msgClient is a client that asks the daemon for raw payloads only when --raw is set.
func msgClient(addr string, o outFlags) *api.Client {
	c := client(addr)
	c.OmitRaw = !*o.raw
	return c
}

func emit(v any) error {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

// parseSince accepts an RFC3339 timestamp OR a duration meaning "ago": a Go duration
// ("24h", "90m") or a day/week count ("7d", "2w", "1.5d"). Empty → zero time (no bound).
func parseSince(s string) (time.Time, error) {
	return parseSinceAt(s, time.Now())
}

func parseSinceAt(s string, now time.Time) (time.Time, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return time.Time{}, nil
	}
	if d, err := time.ParseDuration(s); err == nil {
		return now.Add(-d).UTC(), nil
	}
	if d, ok := parseDayWeek(s); ok {
		return now.Add(-d).UTC(), nil
	}
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return time.Time{}, fmt.Errorf("invalid time %q (use RFC3339 or a duration-ago like 24h, 7d, 2w)", s)
	}
	return t.UTC(), nil
}

// parseDayWeek parses "<number>d" / "<number>w" (24h / 168h units).
func parseDayWeek(s string) (time.Duration, bool) {
	if len(s) < 2 {
		return 0, false
	}
	unit := time.Duration(0)
	switch s[len(s)-1] {
	case 'd':
		unit = 24 * time.Hour
	case 'w':
		unit = 7 * 24 * time.Hour
	default:
		return 0, false
	}
	n, err := strconv.ParseFloat(s[:len(s)-1], 64)
	if err != nil || n < 0 || math.IsNaN(n) || math.IsInf(n, 0) || n > 1e6 {
		return 0, false
	}
	return time.Duration(n * float64(unit)), true
}

func firstPositional(fs *commandFlagSet, name string) (string, error) {
	if fs.NArg() < 1 {
		return "", fmt.Errorf("%s required", name)
	}
	return fs.Arg(0), nil
}

// sendgateGuard lets an agent harness put the six outbound verbs behind its own
// approval step. When SWITCHBOARD_REQUIRE_SENDGATE is set, an outbound verb fails
// unless SWITCHBOARD_SENDGATE_APPROVED is also set, which the harness does only
// for a send a person approved. It is a backstop for a harness hook that matches
// these commands, so that a missed match fails the send instead of letting it
// through. Unset, it does nothing; the daemon's own -allow-outbound, recipient
// allow list and rate cap apply either way.
func sendgateGuard(verb string) error {
	if os.Getenv("SWITCHBOARD_REQUIRE_SENDGATE") == "" {
		return nil
	}
	if strings.TrimSpace(os.Getenv("SWITCHBOARD_SENDGATE_APPROVED")) == "" {
		return fmt.Errorf("blocked: %q writes to real people and needs approval "+
			"(SWITCHBOARD_REQUIRE_SENDGATE is set and no approval marker is present)", verb)
	}
	return nil
}

// --- read / browse ---

func cmdListChats(ctx context.Context, args []string) error {
	fs, addr := newFS("list-chats")
	platform := fs.String("platform", "", "filter by platform")
	since := fs.String("since", "", "lower time bound (RFC3339 or duration-ago)")
	limit := fs.Int("limit", 100, "max chats")
	fs.Parse(args)
	t, err := parseSince(*since)
	if err != nil {
		return err
	}
	chats, err := client(*addr).ListChats(ctx, *platform, t, *limit)
	if err != nil {
		return err
	}
	return emit(chats)
}

func cmdRead(ctx context.Context, args []string) error {
	fs, addr := newFS("read")
	since := fs.String("since", "", "lower time bound (RFC3339 or duration-ago)")
	before := fs.String("before", "", "upper time bound (RFC3339 or duration-ago)")
	limit := fs.Int("limit", 50, "max messages")
	desc := fs.Bool("desc", false, "newest-first")
	oo := addOutFlags(fs)
	fs.Parse(args)
	chatID, err := firstPositional(fs, "chat_id")
	if err != nil {
		return err
	}
	sinceT, err := parseSince(*since)
	if err != nil {
		return err
	}
	beforeT, err := parseSince(*before)
	if err != nil {
		return err
	}
	msgs, err := msgClient(*addr, oo).ReadWindow(ctx, chatID, sinceT, beforeT, *limit, *desc)
	if err != nil {
		return err
	}
	return emitMessages(msgs, oo)
}

func cmdMessage(ctx context.Context, args []string) error {
	fs, addr := newFS("message")
	oo := addOutFlags(fs)
	fs.Parse(args)
	id, err := firstPositional(fs, "id")
	if err != nil {
		return err
	}
	m, err := msgClient(*addr, oo).Message(ctx, id)
	if err != nil {
		return err
	}
	return emitMessage(m, oo)
}

func cmdSearch(ctx context.Context, args []string) error {
	fs, addr := newFS("search")
	platform := fs.String("platform", "", "filter by platform")
	person := fs.String("person", "", "filter by person (name → identities)")
	since := fs.String("since", "", "lower time bound")
	limit := fs.Int("limit", 50, "max results")
	oo := addOutFlags(fs)
	fs.Parse(args)
	query, err := firstPositional(fs, "query")
	if err != nil {
		return err
	}
	t, err := parseSince(*since)
	if err != nil {
		return err
	}
	msgs, err := msgClient(*addr, oo).Search(ctx, query, *platform, *person, t, *limit)
	if err != nil {
		return err
	}
	return emitMessages(msgs, oo)
}

func cmdGrep(ctx context.Context, args []string) error {
	fs, addr := newFS("grep")
	platform := fs.String("platform", "", "filter by platform")
	person := fs.String("person", "", "filter by person")
	since := fs.String("since", "", "lower time bound")
	limit := fs.Int("limit", 50, "max results")
	oo := addOutFlags(fs)
	fs.Parse(args)
	pattern, err := firstPositional(fs, "pattern")
	if err != nil {
		return err
	}
	t, err := parseSince(*since)
	if err != nil {
		return err
	}
	res, err := msgClient(*addr, oo).Grep(ctx, pattern, *platform, *person, t, *limit)
	if err != nil {
		return err
	}
	if *oo.full {
		return emit(res)
	}
	return emit(compactGrep{Matches: compactMessages(res.Matches), Scanned: res.Scanned, Truncated: res.Truncated, Hint: res.Hint})
}

func cmdQuerySQL(ctx context.Context, args []string) error {
	fs, addr := newFS("query-sql")
	fs.Parse(args)
	sql, err := firstPositional(fs, "sql")
	if err != nil {
		return err
	}
	res, err := client(*addr).QuerySQL(ctx, sql)
	if err != nil {
		return err
	}
	return emit(res)
}

func cmdMentions(ctx context.Context, args []string) error {
	fs, addr := newFS("mentions")
	since := fs.String("since", "", "lower time bound")
	limit := fs.Int("limit", 50, "max results")
	oo := addOutFlags(fs)
	fs.Parse(args)
	t, err := parseSince(*since)
	if err != nil {
		return err
	}
	msgs, err := msgClient(*addr, oo).Mentions(ctx, t, *limit)
	if err != nil {
		return err
	}
	return emitMessages(msgs, oo)
}

func cmdSocialActivity(ctx context.Context, args []string) error {
	fs, addr := newFS("social-activity")
	platform := fs.String("platform", "", "filter by platform (x|instagram)")
	sub := fs.String("sub", "", "comma-separated Social.Sub filter (e.g. post,repost,trend)")
	since := fs.String("since", "", "lower time bound (RFC3339 or duration-ago)")
	limit := fs.Int("limit", 100, "max events")
	oo := addOutFlags(fs)
	fs.Parse(args)
	t, err := parseSince(*since)
	if err != nil {
		return err
	}
	var subs []string
	for _, s := range strings.Split(*sub, ",") {
		if s = strings.TrimSpace(s); s != "" {
			subs = append(subs, s)
		}
	}
	acts, err := msgClient(*addr, oo).SocialActivity(ctx, *platform, t, *limit, subs)
	if err != nil {
		return err
	}
	return emitMessages(acts, oo)
}

func cmdGetMedia(ctx context.Context, args []string) error {
	fs, addr := newFS("get-media")
	fs.Parse(args)
	id, err := firstPositional(fs, "media_id or message id")
	if err != nil {
		return err
	}
	m, err := client(*addr).MediaInfo(ctx, id)
	if err != nil {
		return err
	}
	return emit(m)
}

func cmdMediaText(ctx context.Context, args []string) error {
	fs, addr := newFS("media-text")
	fs.Parse(args)
	id, err := firstPositional(fs, "media_id or message id")
	if err != nil {
		return err
	}
	t, err := client(*addr).MediaText(ctx, id)
	if err != nil {
		return err
	}
	return emit(t)
}

func cmdExtractNow(ctx context.Context, args []string) error {
	fs, addr := newFS("extract-now")
	fs.Parse(args)
	id, err := firstPositional(fs, "media_id or message id")
	if err != nil {
		return err
	}
	t, err := client(*addr).ExtractNow(ctx, id)
	if err != nil {
		return err
	}
	return emit(t)
}

func cmdExtractStatus(ctx context.Context, args []string) error {
	fs, addr := newFS("extract-status")
	fs.Parse(args)
	st, err := client(*addr).ExtractStatus(ctx)
	if err != nil {
		return err
	}
	return emit(st)
}

func cmdIGProfile(ctx context.Context, args []string) error {
	fs, addr := newFS("ig-profile")
	fs.Parse(args)
	handle, err := firstPositional(fs, "handle")
	if err != nil {
		return err
	}
	p, err := client(*addr).IGProfile(ctx, handle)
	if err != nil {
		return err
	}
	return emit(p)
}

func cmdIGStories(ctx context.Context, args []string) error {
	fs, addr := newFS("ig-stories")
	fs.Parse(args)
	r, err := client(*addr).IGStories(ctx)
	if err != nil {
		return err
	}
	return emit(r)
}

func cmdIGFeed(ctx context.Context, args []string) error {
	fs, addr := newFS("ig-feed")
	maxID := fs.String("max-id", "", "pagination cursor")
	limit := fs.Int("limit", 0, "max posts")
	fs.Parse(args)
	r, err := client(*addr).IGFeed(ctx, *maxID, *limit)
	if err != nil {
		return err
	}
	return emit(r)
}

func cmdIGFollowingFeed(ctx context.Context, args []string) error {
	fs, addr := newFS("ig-following-feed")
	limit := fs.Int("limit", 0, "max posts")
	fs.Parse(args)
	r, err := client(*addr).IGFollowingFeed(ctx, *limit)
	if err != nil {
		return err
	}
	return emit(r)
}

func cmdIGFollowing(ctx context.Context, args []string) error {
	fs, addr := newFS("ig-following")
	fs.Parse(args)
	r, err := client(*addr).IGFollowing(ctx)
	if err != nil {
		return err
	}
	return emit(r)
}

func cmdXFollowingFeed(ctx context.Context, args []string) error {
	fs, addr := newFS("x-following-feed")
	limit := fs.Int("limit", 0, "max posts")
	fs.Parse(args)
	r, err := client(*addr).XFollowingFeed(ctx, *limit)
	if err != nil {
		return err
	}
	return emit(r)
}

func cmdXProfile(ctx context.Context, args []string) error {
	fs, addr := newFS("x-profile")
	limit := fs.Int("limit", 0, "max recent posts")
	fs.Parse(args)
	handle, err := firstPositional(fs, "handle")
	if err != nil {
		return err
	}
	r, err := client(*addr).XProfile(ctx, handle, *limit)
	if err != nil {
		return err
	}
	return emit(r)
}

func cmdXIngest(ctx context.Context, args []string) error {
	fs, addr := newFS("x-ingest")
	limit := fs.Int("limit", 50, "max posts to pull")
	fs.Parse(args)
	n, err := client(*addr).IngestXActivity(ctx, *limit)
	if err != nil {
		return err
	}
	return emit(map[string]int{"posts": n})
}

func cmdResolvePerson(ctx context.Context, args []string) error {
	fs, addr := newFS("resolve-person")
	fs.Parse(args)
	name, err := firstPositional(fs, "name")
	if err != nil {
		return err
	}
	r, err := client(*addr).ResolvePerson(ctx, name)
	if err != nil {
		return err
	}
	return emit(r)
}

func cmdCoreNetwork(ctx context.Context, args []string) error {
	fs, addr := newFS("core-network")
	tier := fs.String("tier", "", "salience tier (inner|active|normal)")
	limit := fs.Int("limit", 100, "max people")
	fs.Parse(args)
	r, err := client(*addr).CoreNetwork(ctx, *tier, *limit)
	if err != nil {
		return err
	}
	return emit(r)
}

func cmdListProposals(ctx context.Context, args []string) error {
	fs, addr := newFS("list-proposals")
	limit := fs.Int("limit", 0, "page size")
	offset := fs.Int("offset", 0, "page offset")
	fs.Parse(args)
	r, err := client(*addr).PendingProposals(ctx, *limit, *offset)
	if err != nil {
		return err
	}
	return emit(r)
}

func cmdObservability(ctx context.Context, args []string) error {
	fs, addr := newFS("observability")
	fs.Parse(args)
	r, err := client(*addr).Observability(ctx)
	if err != nil {
		return err
	}
	return emit(r)
}

func cmdHonchoBackfill(ctx context.Context, args []string) error {
	fs, addr := newFS("honcho-backfill")
	maxChats := fs.Int("max-chats", 200, "max WA DM chats to scan")
	perChat := fs.Int("per-chat", 500, "max messages per chat")
	fs.Parse(args)
	status, err := client(*addr).HonchoBackfill(ctx, *maxChats, *perChat)
	if err != nil {
		return err
	}
	return emit(map[string]string{"status": status})
}

func cmdGroupInvite(ctx context.Context, args []string) error {
	fs, addr := newFS("group-invite")
	chat := fs.String("chat", "", "group chat_id")
	reset := fs.Bool("reset", false, "rotate (invalidate the old) link")
	fs.Parse(args)
	if *chat == "" {
		return fmt.Errorf("--chat required")
	}
	link, err := client(*addr).GroupInvite(ctx, *chat, *reset)
	if err != nil {
		return err
	}
	return emit(map[string]string{"chat_id": *chat, "invite_link": link})
}

func cmdAuthStatus(ctx context.Context, args []string) error {
	fs, addr := newFS("auth-status")
	fs.Parse(args)
	platform, err := firstPositional(fs, "platform")
	if err != nil {
		return err
	}
	r, err := client(*addr).AuthStatus(ctx, platform)
	if err != nil {
		return err
	}
	return emit(r)
}

// --- mutations (need --admin) ---

func cmdBackfill(ctx context.Context, args []string) error {
	fs, addr := newFS("backfill")
	chat := fs.String("chat", "", "chat_id to backfill")
	since := fs.String("since", "", "lower time bound")
	before := fs.String("before", "", "page back from the newest message at or before this time (WhatsApp)")
	fs.Parse(args)
	if *chat == "" {
		return fmt.Errorf("--chat required")
	}
	t, err := parseSince(*since)
	if err != nil {
		return err
	}
	var b time.Time
	if *before != "" {
		if b, err = parseSince(*before); err != nil {
			return err
		}
	}
	if err := client(*addr).Backfill(ctx, api.BackfillBody{ChatID: *chat, Since: t, Before: b}); err != nil {
		return err
	}
	return emit(map[string]bool{"ok": true})
}

func cmdReproject(ctx context.Context, args []string) error {
	fs, addr := newFS("reproject")
	fs.Parse(args)
	n, err := client(*addr).Reproject(ctx)
	if err != nil {
		return err
	}
	return emit(map[string]int{"identities": n})
}

func cmdResolveProposal(ctx context.Context, args []string) error {
	fs, addr := newFS("resolve-proposal")
	decision := fs.String("decision", "", "approve|reject")
	fs.Parse(args)
	id, err := firstPositional(fs, "proposal_id")
	if err != nil {
		return err
	}
	if *decision != "approve" && *decision != "reject" {
		return fmt.Errorf("--decision must be approve or reject")
	}
	out, err := client(*addr).ResolveProposal(ctx, id, *decision)
	if err != nil {
		return err
	}
	return emit(out)
}

func cmdMergeCanonicals(ctx context.Context, args []string) error {
	fs, addr := newFS("merge-canonicals")
	a := fs.String("a", "", "canonical id")
	b := fs.String("b", "", "canonical id")
	fs.Parse(args)
	if *a == "" || *b == "" {
		return fmt.Errorf("--a and --b required")
	}
	out, err := client(*addr).MergeCanonicals(ctx, *a, *b)
	if err != nil {
		return err
	}
	return emit(out)
}

func cmdRenameCanonical(ctx context.Context, args []string) error {
	fs, addr := newFS("rename-canonical")
	name := fs.String("name", "", "confirmed display name")
	fs.Parse(args)
	id, err := firstPositional(fs, "canon_id")
	if err != nil {
		return err
	}
	if *name == "" {
		return fmt.Errorf("--name required")
	}
	if err := client(*addr).RenameCanonical(ctx, id, *name); err != nil {
		return err
	}
	return emit(map[string]bool{"ok": true})
}

func cmdAuthSubmit(ctx context.Context, args []string) error {
	fs, addr := newFS("auth-submit")
	platform := fs.String("platform", "", "connector")
	field := fs.String("field", "", "phone|code|password")
	value := fs.String("value", "", "value, or - to read it from standard input (a value given here is visible in the process list)")
	valueFile := fs.String("value-file", "", "private file holding the value")
	fs.Parse(args)
	if *platform == "" || *field == "" {
		return fmt.Errorf("--platform and --field required")
	}
	secret, err := authValue(*value, *valueFile, os.Stdin)
	if err != nil {
		return err
	}
	if err := client(*addr).AuthSubmit(ctx, *platform, *field, secret); err != nil {
		return err
	}
	return emit(map[string]bool{"ok": true})
}

// authValue resolves the login value for auth-submit without requiring it on the
// command line: a private file, standard input ("-"), or SWITCHBOARD_AUTH_VALUE.
func authValue(value, file string, stdin io.Reader) (string, error) {
	switch {
	case file != "":
		b, err := privatefs.ReadSecret(file)
		if err != nil {
			return "", err
		}
		return strings.TrimRight(string(b), "\r\n"), nil
	case value == "-":
		line, err := bufio.NewReader(stdin).ReadString('\n')
		if err != nil && line == "" {
			return "", fmt.Errorf("read value from standard input: %w", err)
		}
		return strings.TrimRight(line, "\r\n"), nil
	case value != "":
		return value, nil
	}
	return os.Getenv("SWITCHBOARD_AUTH_VALUE"), nil
}

// --- outbound to real people ---

func cmdSend(ctx context.Context, args []string) error {
	fs, addr := newFS("send")
	chat := fs.String("chat", "", "chat_id")
	text := fs.String("text", "", "message text")
	replyTo := fs.String("reply-to", "", "message id to reply to")
	fs.Parse(args)
	if err := sendgateGuard("send"); err != nil {
		return err
	}
	if *chat == "" || *text == "" {
		return fmt.Errorf("--chat and --text required")
	}
	id, err := client(*addr).Send(ctx, api.SendBody{ChatID: *chat, Text: *text, ReplyTo: *replyTo})
	if err != nil {
		return err
	}
	return emit(map[string]string{"message_id": id})
}

func cmdSendMedia(ctx context.Context, args []string) error {
	fs, addr := newFS("send-media")
	chat := fs.String("chat", "", "chat_id")
	mediaID := fs.String("media-id", "", "stored media id (from get-media/read/search)")
	text := fs.String("text", "", "caption")
	replyTo := fs.String("reply-to", "", "message id to reply to")
	asDoc := fs.Bool("as-document", false, "send as document")
	markFwd := fs.Bool("mark-forwarded", false, "set platform forwarded metadata")
	fs.Parse(args)
	if err := sendgateGuard("send-media"); err != nil {
		return err
	}
	if *chat == "" || *mediaID == "" {
		return fmt.Errorf("--chat and --media-id required")
	}
	id, err := client(*addr).SendMedia(ctx, api.SendMediaBody{
		ChatID: *chat, MediaID: *mediaID, Text: *text, ReplyTo: *replyTo,
		AsDocument: *asDoc, MarkForwarded: *markFwd,
	})
	if err != nil {
		return err
	}
	return emit(map[string]string{"message_id": id})
}

func cmdReact(ctx context.Context, args []string) error {
	fs, addr := newFS("react")
	chat := fs.String("chat", "", "chat_id")
	msgID := fs.String("message-id", "", "message id")
	emoji := fs.String("emoji", "", "reaction emoji")
	fs.Parse(args)
	if err := sendgateGuard("react"); err != nil {
		return err
	}
	if *chat == "" || *msgID == "" || *emoji == "" {
		return fmt.Errorf("--chat, --message-id, --emoji required")
	}
	if err := client(*addr).React(ctx, api.ReactBody{ChatID: *chat, MessageID: *msgID, Emoji: *emoji}); err != nil {
		return err
	}
	return emit(map[string]bool{"ok": true})
}

func cmdStartChat(ctx context.Context, args []string) error {
	fs, addr := newFS("start-chat")
	platform := fs.String("platform", "", "platform")
	identifier := fs.String("identifier", "", "handle / phone / id")
	fs.Parse(args)
	if err := sendgateGuard("start-chat"); err != nil {
		return err
	}
	if *platform == "" || *identifier == "" {
		return fmt.Errorf("--platform and --identifier required")
	}
	out, err := client(*addr).StartChat(ctx, api.StartChatBody{Platform: *platform, Identifier: *identifier})
	if err != nil {
		return err
	}
	return emit(out)
}

func cmdTapButton(ctx context.Context, args []string) error {
	fs, addr := newFS("tap-button")
	chat := fs.String("chat", "", "chat_id")
	msgID := fs.String("message-id", "", "message id")
	button := fs.String("button", "", "button id")
	fs.Parse(args)
	if err := sendgateGuard("tap-button"); err != nil {
		return err
	}
	if *chat == "" || *msgID == "" || *button == "" {
		return fmt.Errorf("--chat, --message-id, --button required")
	}
	res, err := client(*addr).TapButton(ctx, api.TapBody{ChatID: *chat, MessageID: *msgID, ButtonID: *button})
	if err != nil {
		return err
	}
	return emit(map[string]string{"result": res})
}

func cmdVotePoll(ctx context.Context, args []string) error {
	fs, addr := newFS("vote-poll")
	chat := fs.String("chat", "", "chat_id")
	msgID := fs.String("message-id", "", "message id")
	option := fs.String("option", "", "poll option")
	fs.Parse(args)
	if err := sendgateGuard("vote-poll"); err != nil {
		return err
	}
	if *chat == "" || *msgID == "" || *option == "" {
		return fmt.Errorf("--chat, --message-id, --option required")
	}
	if err := client(*addr).VotePoll(ctx, api.VoteBody{ChatID: *chat, MessageID: *msgID, Option: *option}); err != nil {
		return err
	}
	return emit(map[string]bool{"ok": true})
}

func envAddr() string {
	if addr := os.Getenv("SWITCHBOARD_ADDR"); addr != "" {
		return addr
	}
	return api.DefaultAddr
}

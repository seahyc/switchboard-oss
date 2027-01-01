// Command switchboardd is the always-on capture+index daemon. It opens the
// store, builds the ingestion pipeline + gbrain-feed projector, registers the
// platform connectors, and serves the local API consumed by switchboard-mcp.
//
// Connectors are registered here as the teammates land them (whatsapp/telegram/
// lark). Live auth (QR / phone code / token) is driven separately with the user.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	waLog "go.mau.fi/whatsmeow/util/log"

	"github.com/seahyc/switchboard-oss/internal/accounts"
	"github.com/seahyc/switchboard-oss/internal/api"
	"github.com/seahyc/switchboard-oss/internal/connectors/gdrive"
	"github.com/seahyc/switchboard-oss/internal/connectors/gitlab"
	"github.com/seahyc/switchboard-oss/internal/connectors/gmail"
	"github.com/seahyc/switchboard-oss/internal/connectors/granola"
	"github.com/seahyc/switchboard-oss/internal/connectors/lark"
	"github.com/seahyc/switchboard-oss/internal/connectors/larkdocs"
	"github.com/seahyc/switchboard-oss/internal/connectors/larkmail"
	"github.com/seahyc/switchboard-oss/internal/connectors/larktask"
	"github.com/seahyc/switchboard-oss/internal/connectors/meta"
	"github.com/seahyc/switchboard-oss/internal/connectors/openenvelope"
	"github.com/seahyc/switchboard-oss/internal/connectors/slack"
	"github.com/seahyc/switchboard-oss/internal/connectors/sms"
	"github.com/seahyc/switchboard-oss/internal/connectors/telegram"
	"github.com/seahyc/switchboard-oss/internal/connectors/whatsapp"
	"github.com/seahyc/switchboard-oss/internal/daemon"
	"github.com/seahyc/switchboard-oss/internal/gbrainfeed"
	"github.com/seahyc/switchboard-oss/internal/igweb"
	"github.com/seahyc/switchboard-oss/internal/media"
	"github.com/seahyc/switchboard-oss/internal/privatefs"
	"github.com/seahyc/switchboard-oss/internal/store"
	"github.com/seahyc/switchboard-oss/internal/watch"
	"github.com/seahyc/switchboard-oss/internal/xweb"
)

// Version is the build version (git SHA), set at build time via
// -ldflags "-X main.Version=<sha>". "dev" for local/un-stamped builds.
var Version = "dev"

func main() {
	runExtractHelper() // a sandboxed parser (internal/extract), not the daemon
	var (
		apiTokenFile          = flag.String("api-token-file", filepath.Join(api.DefaultStateDir(), "api.token"), "private administrative credential file; generated when missing")
		readTokenFile         = flag.String("read-token-file", "", "private read-only API credential file; generated when missing (default: read.token beside -api-token-file). The CLI and MCP adapter present this credential unless asked for the administrator one")
		readUnredacted        = flag.Bool("read-unredacted", false, "show one-time codes, card numbers and NRIC/FINs to the read credential (redacted by default)")
		allowOutbound         = flag.Bool("allow-outbound", false, "enable outbound actions for administrative clients; callers must approve each send")
		outboundAllow         = flag.String("outbound-allow-file", "", "private file listing the only recipients outbound actions may reach, one chat id or <platform>:* per line (default: every recipient)")
		outboundPerMin        = flag.Int("outbound-rate-per-min", api.DefaultOutboundPerMinute, "cap on outbound actions per minute across all recipients (0 = no cap)")
		outboundPerDay        = flag.Int("outbound-rate-per-day", api.DefaultOutboundPerDay, "cap on outbound actions per 24 hours across all recipients (0 = no cap)")
		_                     = flag.String("bot-token-file", "", "deprecated and ignored: the bot credential and /bot/* were retired; a runtime acts as its bot account (POST /accounts/<account>/send, GET …/inbox) with a subscriber credential whose send_as names it")
		accountsFile          = flag.String("accounts-file", "", "private JSON file of further connected accounts, each its own connector instance (Gmail, Drive, Lark apps and their bots): {\"accounts\":[{\"id\",\"platform\",\"kind\",\"owner\",…}]}; see internal/accounts. The per-platform flags keep configuring the first (legacy) instance of each platform")
		watchOn               = flag.Bool("watch", false, "run each subscriber's watchers (jq, versioned, dry-run replay) and decision models over its scoped feed; see docs/WATCHERS.md")
		jevKeyFile            = flag.String("jev-key-file", "", "private file with TypeSafe's API key: the judge decision models ask (Jev). Held by the daemon, never given to a subscriber; empty: decisions that need a model go to the digest")
		jevModel              = flag.String("jev-model", "jev-latest", "Jev model decision models use unless they name one")
		jevCost               = flag.Float64("jev-cost-per-call", watch.DefaultCostPerCall, "dollars one judge call is estimated at against a subscriber's daily budget before it runs (and counted at when the judge reports no tokens)")
		jevPrice              = flag.Float64("jev-usd-per-mtok", watch.DefaultUSDPerMTok, "the judge's price in dollars per million input tokens: each call is counted at the tokens it reports")
		watchContextDir       = flag.String("watch-context-dir", "", "read-only directory decision models' context files are read from (a subscriber reads only the files its context_files allow)")
		logReads              = flag.Bool("log-reads", false, "log who calls the API: the credential's name and the first part of the path, never a query or an answer")
		subscribersFile       = flag.String("subscribers-file", "", "private JSON file of scoped read credentials: {\"subscribers\":[{\"name\",\"token_sha256\",\"scope\":{\"accounts\":[…],\"platforms\",\"chats\",\"exclude_chats\"}}]}. Each reads only its accounts' events through /feed, /events, /chats, /read, /message and /search")
		botAllowFile          = flag.String("bot-allow-file", "", "private file listing the only people a bot serves, one <platform>:<user id> per line (lark:ou_…): the bot account's inbox (GET /accounts/<account>/inbox) shows only their direct messages to the bot, and the bot writes only in the direct chats where they wrote to it in the last two weeks (default: everyone)")
		botRequestWindow      = flag.Duration("bot-request-window", 0, "with -bot-allow-file, also take requests from everyone else: the bot account's inbox shows their direct messages to the bot and group messages that @mention it (never @all) with class needs_approval; the bot may post one short acknowledgement per request (POST /accounts/<account>/send with ack_for), and after the owner's approval (POST /accounts/<account>/request) reply to that request for this long (e.g. 2h; 0 = off)")
		botRequestOwnerChats  = flag.String("bot-request-owner-chats", "", "with -bot-request-window, comma-separated chat ids (the owner's own direct chats with the bot, archived from the owner's account) where the owner approves requests: POST /accounts/<account>/request approve then needs the owner's own \"approve\" there, replying to the bot's message that names the request id. Without this or -bot-request-signers the bot account's credential alone approves")
		botRequestSigners     = flag.String("bot-request-signers", "", "with -bot-request-window, a file of Ed25519 public keys (base64, one per line) whose signature over \"switchboard bot request\\n<id>\\napprove\\n<at>\" also proves an approval (an owner console the bot cannot reach)")
		botRequestAcksPerChat = flag.Int("bot-request-chat-acks", 3, "with -bot-request-window, the most requests acknowledged in one chat in 24 hours")
		botRequestAcksPerDay  = flag.Int("bot-request-daily-acks", 20, "with -bot-request-window, the most requests acknowledged in all chats in 24 hours")
		promiseFallbackFields = flag.String("promise-fallback-fields", "", `JSON object added to the -promise-fallback wake, which that runtime reads as one of its events (e.g. {"userId":1,"chatId":1})`)
		promiseFindAccount    = flag.String("promise-find-account", "", "bot account (e.g. lark:ou_…) whose sends are read for promises by themselves, with the watch broker's judge; empty = off")
		promiseFindSubscriber = flag.String("promise-find-subscriber", "", "subscriber whose decision-model budget finding promises spends (needs a scope)")
		promiseAlertTarget    = flag.String("promise-alert-target", "", "wake target told (kind switchboard.alert) when the promise finder's oldest unread message is over an hour old, every 6 hours while it lasts, and when it is read; empty = no alerts")
		promiseAlertOwner     = flag.String("promise-alert-owner", "", "who a -promise-alert-target wake is for (its owner field)")
		promiseZone           = flag.String("promise-zone", "UTC", "time zone in which a promise's \"tomorrow\" or \"6:30pm\" is meant (IANA name)")
		promiseFallback       = flag.String("promise-fallback", "", "wake target also woken when a promise is still open 40 minutes after it was due (the bot account's runtime, e.g. assistant); empty = the promise's owner only")
		botGroupWindow        = flag.Duration("bot-group-window", 0, "with -bot-allow-file, also serve the allowed people in group chats: the bot account's inbox shows their group messages that @mention the bot, and the bot may write in a group for this long after one of them mentioned it there (e.g. 24h; 0 = direct chats only). Group messages from anyone else, @all included, stay hidden")
		_                     = flag.Int("bot-rate-per-min", 0, "deprecated and ignored: a bot account's sends are capped per account (the accounts file's rate limits)")
		_                     = flag.Int("bot-rate-per-day", 0, "deprecated and ignored: a bot account's sends are capped per account (the accounts file's rate limits)")
		slackTokenFile        = flag.String("slack-token-file", "", "private Slack user token file; set to enable polling")
		slackChannels         = flag.String("slack-channels", "", "explicit comma-separated Slack channel ID allowlist")
		slackInterval         = flag.Duration("slack-poll-interval", time.Minute, "Slack polling interval")
		slackSince            = flag.String("slack-since", "", "initial Slack history bound in RFC3339")
		showVersion           = flag.Bool("version", false, "print the build version (git SHA) and exit")
		dbPath                = flag.String("db", filepath.Join(api.DefaultStateDir(), "switchboard.db"), "SQLite database path")
		addr                  = flag.String("addr", api.DefaultAddr, "local API listen address")
		selfIDs               = flag.String("self", "", "comma-separated platform_user_ids that are the user (mentions/@me)")
		gbrainBin             = flag.String("gbrain", "", "gbrain binary path; empty disables the gbrain-feed projector")
		gbrainCLI             = flag.Bool("gbrain-cli", false, "use the slow per-call gbrain CLI instead of the persistent MCP server (fallback)")
		qrDir                 = flag.String("qr-dir", "", "dir to write <platform>-qr.png for QR-based auth (e.g. ~/.switchboard)")

		// Connectors are opt-in: a connector is only started when its flag is set.
		waDB      = flag.String("whatsapp-db", "", "WhatsApp session SQLite path; set to enable the WhatsApp connector")
		larkDir   = flag.String("lark-config", "", "Lark config dir; set to enable the Lark connector")
		tgAppID   = flag.Int("telegram-app-id", 0, "Telegram userbot app_id; set with -telegram-app-hash to enable Telegram")
		tgAppHash = flag.String("telegram-app-hash", "", "Telegram userbot app_hash; prefer SWITCHBOARD_TELEGRAM_APP_HASH or -telegram-app-hash-file, which keep it out of the process list")
		tgHashF   = flag.String("telegram-app-hash-file", "", "private file containing the Telegram app_hash")
		tgPhone   = flag.String("telegram-phone", "", "Telegram login phone (optional; interactive otherwise). Prefer SWITCHBOARD_TELEGRAM_PHONE")
		tgBotTok  = flag.String("telegram-bot-token", "", "Telegram outbound bot token (optional); prefer SWITCHBOARD_TELEGRAM_BOT_TOKEN or -telegram-bot-token-file")
		tgBotTokF = flag.String("telegram-bot-token-file", "", "private file containing the Telegram bot token")
		tgSession = flag.String("telegram-session", "telegram.session", "Telegram session path")

		gmailCredentials = flag.String("gmail-credentials-file", "", "private standalone Gmail OAuth credentials JSON")
		gmailOn          = flag.Bool("gmail", false, "enable the Gmail connector (needs -gmail-credentials-file, or OAuth credentials in a local keyrings.alt keyring)")
		larkMailOn       = flag.Bool("larkmail", false, "enable the Lark Mail connector (shares the Lark connector's user session; needs -lark-config)")
		larkMailAcct     = flag.String("larkmail-account", "", "your Lark Mail address, used in Lark Mail account and chat ids")
		larkTaskLists    = flag.String("larktask-tasklists", "", "comma-separated Lark tasklist guids whose tasks are archived (Lark Tasks connector; shares the Lark connector's user session)")
		larkTaskMine     = flag.Bool("larktask-my-tasks", false, "archive the Lark user's own open tasks, including ones colleagues assign (Lark Tasks connector)")
		larkTaskAgent    = flag.Bool("larktask-agent", false, "the Lark app's bot is a task agent: archive the tasks assigned to the app, and Lark's task agent events for them from the app's connection (Lark Tasks connector; the bot works on them with POST /accounts/<account>/task)")
		larkDocsOn       = flag.Bool("lark-docs", false, "archive what happens in the Lark documents and Bases the Lark app's bot follows (record changes, edits, comments that mention it); the bot follows a file when it is shared with it or sent its link (Lark documents connector; enable the drive events in the app's console)")
		larkDocsState    = flag.String("lark-docs-state", "", "Lark documents state file, the files followed (default: ~/.switchboard/larkdocs-state.json)")
		larkTaskState    = flag.String("larktask-state", "", "Lark Tasks state file (default: ~/.switchboard/larktask-state.json)")
		larkTaskPoll     = flag.Duration("larktask-poll-interval", larktask.DefaultPollInterval, "how often Lark Tasks are asked what changed (one call; at least 5s)")
		larkTaskComments = flag.Duration("larktask-comment-interval", 0, "how often each open task's comments are listed (default: the poll interval)")
		larkTaskList     = flag.Duration("larktask-list-interval", larktask.DefaultListInterval, "how often the tasklists are listed, to see deleted and moved tasks")
		larkTaskWarm     = flag.Duration("larktask-warm-interval", larktask.DefaultWarmInterval, "how often each open task is read in full anyway (a safety net)")
		oeURL            = flag.String("openenvelope-url", "", "OpenEnvelope base URL whose change feed (/api/agent/events) is archived, e.g. http://127.0.0.1:3101 (OpenEnvelope connector; read-only)")
		oeTokenFile      = flag.String("openenvelope-token-file", "", "private file holding an OpenEnvelope read token with the events scope")
		oeState          = flag.String("openenvelope-state", "", "OpenEnvelope cursor file (default: ~/.switchboard/openenvelope-state.json)")
		oePoll           = flag.Duration("openenvelope-poll-interval", openenvelope.DefaultPollInterval, "how often the OpenEnvelope feed is polled (at least 5s)")
		smsListen        = flag.String("sms-listen", "", "address on which the owner's phone posts text messages (POST /sms, nothing else is served there), e.g. 127.0.0.1:8718, or a private one that a reverse proxy in a container can reach; use a daemon, database and system user of their own (docs/SMS.md)")
		smsKeysFile      = flag.String("sms-keys-file", "", "private file with a line per sending device: <feed>:<member>:sha256=<hash of its token>, the phone first")
		smsState         = flag.String("sms-state", "", "text message state file (default: sms-state.json beside -db)")
		smsKeep          = flag.Duration("sms-keep", sms.DefaultKeep, "how long a text message is kept")
		gitlabTokenFile  = flag.String("gitlab-token-file", "", "private file holding a GitLab personal access token (read_api); turns on the read-only GitLab merge request connector (docs/GITLAB.md)")
		gitlabURL        = flag.String("gitlab-url", "", "GitLab instance URL, e.g. https://gitlab.example.com; required with -gitlab-token-file")
		gitlabProjects   = flag.String("gitlab-projects", "", "comma-separated GitLab project ids or paths whose merge requests are polled")
		gitlabWatch      = flag.String("gitlab-watch", "", "comma-separated <project>:<iid> merge requests to follow whatever their reviewers say (project an id or a path)")
		gitlabInterval   = flag.Duration("gitlab-interval", gitlab.DefaultPollInterval, "how often GitLab is polled")
		gitlabState      = flag.String("gitlab-state", "", "GitLab state file, the merge requests followed and the cursors (default: ~/.switchboard/gitlab-state.json)")
		granolaKeyFile   = flag.String("granola-key-file", "", "private file holding a Granola personal API key (Granola app: Connect > Personal API keys); turns on the read-only Granola connector")
		granolaOwner     = flag.String("granola-owner", "", "email of the Granola key's owner (required with -granola-key-file): the account, and the only note owner whose words are self (notes colleagues share are listed too)")
		granolaState     = flag.String("granola-state", "", "Granola cursor file (default: ~/.switchboard/granola-state.json)")
		granolaPoll      = flag.Duration("granola-poll-interval", granola.DefaultPollInterval, "how often Granola is asked for changed notes (at least 1m)")
		granolaLookback  = flag.Duration("granola-lookback", granola.DefaultLookback, "how far back the first Granola poll and a Granola backfill reach")
		gmailKeyring     = flag.String("gmail-keyring", "", "keyrings.alt PlaintextKeyring path (default: ~/.local/share/python_keyring/keyring_pass.cfg)")
		gmailState       = flag.String("gmail-state", "", "Gmail historyId cursor file (default: ~/.switchboard/gmail-state.json)")
		gmailAccts       = flag.String("gmail-accounts", "", "comma-separated allow-list of Gmail addresses (default: all gmail-scoped accounts)")
		mailHistoryDays  = flag.Int("mail-history-days", 365, "how far back each Gmail mailbox's past mail is read in the background, after its last 30 days (0 = only the last 30 days)")
		mailHistoryPace  = flag.Duration("mail-history-pace", 2*time.Second, "time between past mails read, per mailbox")

		// Google Drive comments: one or more Google accounts (read-only).
		gdriveOn    = flag.Bool("gdrive", false, "enable the Google Drive comments connector (needs -gdrive-credentials-file and -gdrive-accounts)")
		gdriveCreds = flag.String("gdrive-credentials-file", "", "private Google OAuth credentials JSON (a list of account records, or one authorized_user file) with a drive or drive.readonly scope")
		gdriveAccts = flag.String("gdrive-accounts", "", "comma-separated allow-list of Google accounts whose Drive comments are archived")
		gdriveState = flag.String("gdrive-state", "", "Drive cursor and watch-set file (default: ~/.switchboard/gdrive-state.json)")
		gdriveFiles = flag.String("gdrive-files", "", "comma-separated Drive file ids every account always watches (optional)")
		gdrivePoll  = flag.Duration("gdrive-poll-interval", gdrive.DefaultPollInterval, "how often recently active files' comments and the changes feed are polled (at least 5s)")

		// Meta (Instagram + Messenger) via the self-hosted mautrix-meta bridge +
		// Conduit homeserver on the VM. Opt-in like the others; both the
		// "instagram" and "messenger" facades register from one shared session.
		metaOn       = flag.Bool("meta", false, "enable the Meta connector (Instagram + Messenger through a mautrix-meta bridge you run)")
		metaHS       = flag.String("meta-homeserver", "http://127.0.0.1:6167", "Conduit client-server URL")
		metaUser     = flag.String("meta-user", "@sb:meta.local", "switchboard Matrix user id")
		metaToken    = flag.String("meta-token", "", "access token for the Matrix user; prefer SWITCHBOARD_META_TOKEN or -meta-token-file")
		metaTokenF   = flag.String("meta-token-file", "", "file containing the Matrix access token")
		metaState    = flag.String("meta-state", "", "room↔chat index + watermark file (default ~/.switchboard/meta-state.json)")
		metaNetworks = flag.String("meta-networks", "instagram,messenger", "comma-separated allow-list of meta networks to register")
		metaHandle   = flag.String("meta-self-handle", "", "your IG/FB handle (alias signal for the people-graph self persona)")
		metaEmail    = flag.String("meta-self-email", "", "your IG/FB email (alias signal, optional)")
		metaPhone    = flag.String("meta-self-phone", "", "your IG/FB phone (alias signal, optional)")

		// Instagram browser (#25): READ-ONLY private-web reads (profiles/stories)
		// reusing the bridge session, ALWAYS via the residential proxy + egress-verified.
		igSessionFile = flag.String("ig-session-file", "", "exported IG cookie JSON (enables the read-only IG browser; default ~/.switchboard/ig-session.json when -ig-browser set)")
		igBrowser     = flag.Bool("ig-browser", false, "enable the read-only Instagram browser endpoints (profile/stories)")
		igProxy       = flag.String("ig-proxy", "", "SOCKS5 host:port for ALL IG browser traffic (residential home-IP proxy)")
		igEgress      = flag.String("ig-expected-egress", "", "the home IP the proxy MUST egress; reads fail closed otherwise")

		// X.com (#50): read-only chronological Following timeline + profiles, reusing
		// the exported web session, ALWAYS via the residential proxy + egress-verified.
		xSessionFile = flag.String("x-session-file", "", "exported X cookie JSON (auth_token+ct0; enables the read-only X browser; default ~/.switchboard/x-session.json when -x-browser set)")
		xBrowser     = flag.Bool("x-browser", false, "enable the read-only X.com browser endpoints (following_feed/profile)")
		xProxy       = flag.String("x-proxy", "", "SOCKS5 host:port for ALL X browser traffic (residential home-IP proxy)")
		xEgress      = flag.String("x-expected-egress", "", "the home IP the proxy MUST egress; X reads fail closed otherwise")

		mediaRoot   = flag.String("media-root", "", "media blob store dir; set to enable importance-gated attachment download (e.g. ~/.switchboard/media)")
		mediaCapGB  = flag.Float64("media-cap-gb", 40, "total media blob cap in GiB (dedup-aware)")
		mediaMinGB  = flag.Float64("media-min-free-gb", 5, "media free-disk floor: never download if free space would drop below this many GiB (the larger of this and -media-min-free-pct applies)")
		mediaMinPct = flag.Float64("media-min-free-pct", 5, "media free-disk floor as a percent of the filesystem (the larger of this and -media-min-free-gb applies)")
		mediaMaxMB  = flag.Int("media-max-file-mb", 512, "per-file size ceiling in MiB; larger files are skipped")
		mediaEager  = flag.String("media-eager-platforms", "whatsapp", "comma-separated platforms whose media is downloaded for normal-importance chats too, because their servers expire it (low-importance chats stay skipped)")
		mediaTypes  = flag.String("media-types", "", "comma-separated attachment types to download (empty = all: image,video,audio,voice,document,sticker)")
		mediaRate   = flag.Int("media-rate-per-min", 30, "throttle: max media downloads per minute (0 = unlimited; gentle pace avoids platform anti-abuse)")

		// Identity matcher (#19) — off-ingest LLM adjudication. Off by default so a
		// deploy never auto-starts a multi-hour CPU sweep; flip -enable-matcher when
		// ready (stays PROPOSE-ONLY regardless until the lead gates the eval).
		enableMatcher = flag.Bool("enable-matcher", false, "enable the off-ingest LLM identity-matcher worker (propose-only)")
		ollamaURL     = flag.String("ollama-url", "", "ollama base URL for the matcher (empty → OLLAMA_URL env, optional OLLAMA_CONTAINER, else localhost)")
		ollamaModel   = flag.String("ollama-model", "qwen2.5:3b-instruct", "matcher adjudication model (a 3B model fits a small host; larger models need more memory)")
		matchInterval = flag.Duration("match-interval", 6*time.Hour, "interval between identity-match sweeps")
		matchPaceSecs = flag.Int("match-pace-seconds", 3, "min gap (s) between adjudication calls so the sweep never starves live ingest")
	)
	flag.Parse()
	if *showVersion {
		fmt.Println(Version)
		return
	}

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))

	// Every option can also come from the environment as SWITCHBOARD_<OPTION>
	// (-telegram-app-hash → SWITCHBOARD_TELEGRAM_APP_HASH). Command-line
	// arguments are readable by every local user through the process list, so
	// credentials and personal identifiers belong in the environment (for
	// example a private systemd EnvironmentFile) or in private files.
	// Check the arguments before the environment is applied: afterwards a flag
	// set from the environment looks the same as one given on the command line.
	for _, name := range commandLineSecrets(flag.CommandLine) {
		logger.Warn("credential given on the command line is visible in the process list; use the environment or a private file instead",
			"flag", "-"+name, "env", envName(name))
	}
	if err := applyEnvDefaults(flag.CommandLine, os.LookupEnv); err != nil {
		logger.Error("invalid environment option", "err", err)
		os.Exit(1)
	}
	for _, secret := range []struct {
		value *string
		file  string
		what  string
	}{
		{tgAppHash, *tgHashF, "Telegram app hash"},
		{tgBotTok, *tgBotTokF, "Telegram bot token"},
	} {
		if *secret.value != "" || secret.file == "" {
			continue
		}
		b, err := privatefs.ReadSecret(secret.file)
		if err != nil {
			logger.Error(secret.what+" file read failed", "err", err)
			os.Exit(1)
		}
		*secret.value = strings.TrimSpace(string(b))
	}

	if err := api.ValidateListenAddr(*addr); err != nil {
		logger.Error("invalid API address", "err", err)
		os.Exit(1)
	}
	adminToken, err := api.LoadOrCreateToken(*apiTokenFile)
	if err != nil {
		logger.Error("API credential setup failed", "err", err)
		os.Exit(1)
	}
	// A read-only credential always exists, so that giving an agent access
	// never requires handing it the administrator one.
	if *readTokenFile == "" {
		*readTokenFile = filepath.Join(filepath.Dir(*apiTokenFile), "read.token")
	}
	readToken, err := api.LoadOrCreateToken(*readTokenFile)
	if err != nil {
		logger.Error("read credential setup failed", "err", err)
		os.Exit(1)
	}
	if readToken == adminToken {
		logger.Error("read and admin credentials must differ")
		os.Exit(1)
	}
	flag.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "bot-token-file", "bot-rate-per-min", "bot-rate-per-day":
			logger.Warn("flag is ignored: the bot credential and /bot/* were retired; a runtime acts as its bot account (/accounts/<account>/…) with a subscriber credential", "flag", "-"+f.Name)
		}
	})
	var subscribers []api.Subscriber
	var dataClasses []store.DataClass
	var readLog *slog.Logger
	if *logReads {
		readLog = logger
	}
	if *subscribersFile != "" {
		sf, err := api.LoadSubscribersFile(*subscribersFile)
		if err != nil {
			logger.Error("subscribers", "err", err)
			os.Exit(1)
		}
		subscribers, dataClasses = sf.Subscribers, sf.OwnerOnly.Classes
		for _, sub := range subscribers {
			for _, other := range []string{adminToken, readToken} {
				if sum := sha256.Sum256([]byte(other)); other != "" && strings.EqualFold(hex.EncodeToString(sum[:]), sub.TokenSHA256) {
					logger.Error("a subscriber credential must differ from the admin and read credentials", "subscriber", sub.Name)
					os.Exit(1)
				}
			}
		}
		logger.Info("scoped subscriber credentials enabled", "subscribers", len(subscribers))
	}
	requestSigners, err := daemon.LoadBotRequestSigners(*botRequestSigners)
	if err != nil {
		logger.Error("bot request signers", "err", err)
		os.Exit(1)
	}
	var botAllow []string
	if *botAllowFile != "" {
		if botAllow, err = api.LoadBotAllow(*botAllowFile); err != nil {
			logger.Error("bot allow list", "err", err)
			os.Exit(1)
		}
		logger.Info("bots serve only the people on the allow list", "people", len(botAllow), "group_window", botGroupWindow.String(),
			"request_window", botRequestWindow.String(), "request_chat_acks", *botRequestAcksPerChat, "request_daily_acks", *botRequestAcksPerDay,
			"request_owner_chats", len(splitNonEmpty(*botRequestOwnerChats)), "request_signers", len(requestSigners))
		if *botRequestWindow > 0 && *botRequestOwnerChats == "" && len(requestSigners) == 0 {
			logger.Warn("the bot account's credential alone approves requests; set -bot-request-owner-chats or -bot-request-signers")
		}
	}
	var outbound *api.OutboundGuard
	if *allowOutbound {
		var recipients []string
		if *outboundAllow != "" {
			if recipients, err = api.LoadOutboundRecipients(*outboundAllow); err != nil {
				logger.Error("outbound allow list", "err", err)
				os.Exit(1)
			}
		}
		outbound, err = api.NewOutboundGuard(api.OutboundConfig{Recipients: recipients, PerMinute: *outboundPerMin, PerDay: *outboundPerDay})
		if err != nil {
			logger.Error("outbound limits", "err", err)
			os.Exit(1)
		}
		if outbound.Restricted() {
			logger.Info("outbound actions enabled", "recipients", len(recipients), "per_min", *outboundPerMin, "per_day", *outboundPerDay)
		} else {
			logger.Warn("outbound actions enabled for every recipient; set -outbound-allow-file to restrict who can be written to",
				"per_min", *outboundPerMin, "per_day", *outboundPerDay)
		}
	}
	var gb gbrainfeed.Client
	if *gbrainBin != "" {
		if *gbrainCLI {
			gb = gbrainfeed.NewCLIClient(*gbrainBin) // slow per-call spawn (fallback)
		} else {
			gb = gbrainfeed.NewMCPClient(*gbrainBin) // persistent server — ~30x faster
		}
	}

	media.SetMinFree(*mediaMinPct/100, int64(*mediaMinGB*1024*1024*1024))

	d, err := daemon.New(daemon.Config{
		DataClasses:           dataClasses,
		DBPath:                *dbPath,
		BotAllow:              botAllow,
		BotGroupWindow:        *botGroupWindow,
		PromiseFallback:       *promiseFallback,
		PromiseFallbackFields: fallbackFields(*promiseFallbackFields),
		PromiseFind: daemon.PromiseFind{Account: *promiseFindAccount, Subscriber: *promiseFindSubscriber, Zone: zoneOf(*promiseZone),
			AlertTarget: *promiseAlertTarget, AlertOwner: *promiseAlertOwner},
		BotRequests:         daemon.BotRequests{Window: *botRequestWindow, PerChat: *botRequestAcksPerChat, PerDay: *botRequestAcksPerDay},
		BotRequestProof:     daemon.BotRequestProof{OwnerChats: splitNonEmpty(*botRequestOwnerChats), Signers: requestSigners},
		Watch:               watchConfig(*watchOn, *jevKeyFile, *jevModel, *jevCost, *jevPrice, *watchContextDir),
		APIPolicy:           api.Policy{AdminToken: adminToken, ReadToken: readToken, AllowOutbound: *allowOutbound, Outbound: outbound, Subscribers: subscribers, ShowSensitiveToReaders: *readUnredacted, ReadLog: readLog},
		SelfIDs:             splitNonEmpty(*selfIDs),
		GBrain:              gb,
		QRDir:               *qrDir,
		Logger:              logger,
		Version:             Version,
		MediaRoot:           *mediaRoot,
		MediaCapBytes:       int64(*mediaCapGB * 1024 * 1024 * 1024),
		MediaPerFileMax:     int64(*mediaMaxMB) * 1024 * 1024,
		MediaTypes:          splitNonEmpty(*mediaTypes),
		MediaEagerPlatforms: splitNonEmpty(*mediaEager),
		MediaRatePerMin:     *mediaRate,
		Extract:             extractConfig(logger),
		ExtractTmp:          filepath.Join(filepath.Dir(*dbPath), "extract-tmp"),
		EnableMatcher:       *enableMatcher,
		OllamaURL:           *ollamaURL,
		OllamaModel:         *ollamaModel,
		MatchInterval:       *matchInterval,
		MatchPaceSeconds:    *matchPaceSecs,
	})
	if err != nil {
		logger.Error("init failed", "err", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if *slackTokenFile != "" {
		since := time.Time{}
		if *slackSince != "" {
			since, err = time.Parse(time.RFC3339, *slackSince)
			if err != nil {
				logger.Error("invalid slack-since", "err", err)
				os.Exit(1)
			}
		}
		sc, err := slack.New(slack.Config{TokenFile: *slackTokenFile, Channels: splitNonEmpty(*slackChannels), PollInterval: *slackInterval, Since: since})
		if err != nil {
			logger.Error("Slack connector setup failed", "err", err)
			os.Exit(1)
		}
		d.Register(sc)
	}
	// Register opt-in connectors. Each is wired only when configured; live auth
	// (QR / phone code / Lark token) is driven separately with the user.
	//
	// A connector that fails to init (e.g. missing/expired Lark token) is logged
	// and SKIPPED — never fatal. An always-on capture daemon must keep serving
	// the MCP/store and its other connectors rather than crash-loop on one bad
	// credential.
	if *waDB != "" {
		if wa, err := whatsapp.New(ctx, *waDB, waLog.Stdout("whatsapp", "INFO", true)); err != nil {
			logger.Error("whatsapp connector init failed — skipping", "err", err)
		} else {
			d.Register(wa)
			logger.Info("registered connector", "platform", "whatsapp", "db", *waDB)
		}
	}
	var legacyLark *lark.Connector
	if *larkDir != "" {
		if lk, err := lark.New(*larkDir); err != nil {
			logger.Error("lark connector init failed — skipping", "err", err)
		} else {
			legacyLark = lk
			d.Register(lk)
			logger.Info("registered connector", "platform", "lark", "config", *larkDir)
			if *larkMailOn {
				lm, err := larkmail.New(larkmail.Config{
					Token:   lk.UserAccessToken,
					Account: *larkMailAcct,
					Logger:  logger,
				})
				if err != nil {
					logger.Error("lark mail connector init failed — skipping", "err", err)
				} else {
					d.Register(lm)
					logger.Info("registered connector", "platform", "larkmail")
				}
			}
			if *larkDocsOn {
				lk := lk
				ld, err := larkdocs.New(larkdocs.Config{
					API:       larkDocsCaller{lk},
					AppID:     lk.AppID(),
					StatePath: *larkDocsState,
					BotOpenID: func(ctx context.Context) string {
						id, _ := lk.BotIdentity(ctx)
						return id.ID
					},
					BotName: func(ctx context.Context) string {
						id, _ := lk.BotIdentity(ctx)
						return id.Name
					},
					Name: func(ctx context.Context, openID string) string {
						ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
						defer cancel()
						if p, ok, err := lk.Enricher().EnrichOne(ctx, openID); err == nil && ok {
							return p.DisplayName
						}
						return ""
					},
					Logger: logger,
				})
				if err != nil {
					logger.Error("lark documents connector init failed — skipping", "err", err)
				} else {
					d.Register(ld)
					lk.SetDocEvents(larkdocs.EventTypes, ld.Event, func(text, sender string) { ld.FollowLinks(text, sender) })
					logger.Info("registered connector", "platform", "larkdocs", "following", len(ld.Follows()))
				}
			}
			if *larkTaskLists != "" || *larkTaskMine || *larkTaskAgent {
				var agentApps []string
				if *larkTaskAgent {
					// Tasks given to the app's bot (Lark task agents) are watched too.
					agentApps = []string{lk.AppID()}
				}
				lt, err := larktask.New(larktask.Config{
					Token:           lk.UserAccessToken,
					Tasklists:       splitNonEmpty(*larkTaskLists),
					MyTasks:         *larkTaskMine,
					AgentApps:       agentApps,
					StatePath:       *larkTaskState,
					PollInterval:    *larkTaskPoll,
					CommentInterval: *larkTaskComments,
					ListInterval:    *larkTaskList,
					WarmInterval:    *larkTaskWarm,
					Logger:          logger,
				})
				if err != nil {
					logger.Error("lark tasks connector init failed — skipping", "err", err)
				} else {
					d.Register(lt)
					if *larkTaskAgent {
						lk.SetAgentTasks(func(ev lark.AgentTaskEvent) { lt.AgentEvent(ev.EventID, ev.TaskGUID, ev.Raw) })
					}
					logger.Info("registered connector", "platform", "larktask", "tasklists", len(splitNonEmpty(*larkTaskLists)), "my_tasks", *larkTaskMine)
				}
			}
		}
	}
	if *gitlabTokenFile != "" {
		gl, err := gitlab.New(gitlab.Config{
			TokenFile:    *gitlabTokenFile,
			URL:          *gitlabURL,
			Projects:     splitNonEmpty(*gitlabProjects),
			WatchMRs:     splitNonEmpty(*gitlabWatch),
			StatePath:    *gitlabState,
			PollInterval: *gitlabInterval,
			Logger:       logger,
		})
		if err != nil {
			logger.Error("gitlab connector init failed — skipping", "err", err)
		} else {
			d.Register(gl)
			logger.Info("registered connector", "platform", "gitlab", "projects", len(splitNonEmpty(*gitlabProjects)), "following", len(gl.Follows()))
		}
	}
	if *granolaKeyFile != "" {
		gr, err := granola.New(granola.Config{
			TokenFile:    *granolaKeyFile,
			Owner:        *granolaOwner,
			StatePath:    *granolaState,
			PollInterval: *granolaPoll,
			Lookback:     *granolaLookback,
			Logger:       logger,
		})
		if err != nil {
			logger.Error("granola connector init failed — skipping", "err", err)
		} else {
			d.Register(gr)
			logger.Info("registered connector", "platform", "granola")
		}
	}
	if *oeURL != "" {
		oe, err := openenvelope.New(openenvelope.Config{
			BaseURL:      *oeURL,
			TokenFile:    *oeTokenFile,
			StatePath:    *oeState,
			PollInterval: *oePoll,
			Logger:       logger,
		})
		if err != nil {
			logger.Error("openenvelope connector init failed — skipping", "err", err)
		} else {
			d.Register(oe)
			logger.Info("registered connector", "platform", "openenvelope")
		}
	}
	if *smsListen != "" {
		statePath := *smsState
		if statePath == "" {
			statePath = filepath.Join(filepath.Dir(*dbPath), "sms-state.json")
		}
		sm, err := sms.New(sms.Config{Addr: *smsListen, KeysFile: *smsKeysFile, StatePath: statePath, Keep: *smsKeep, Archive: d.Store(), Logger: logger})
		if err != nil {
			logger.Error("sms connector init failed — skipping", "err", err)
		} else {
			d.Register(sm)
			logger.Info("registered connector", "platform", "sms")
		}
	}
	if *gmailOn {
		gm, err := gmail.New(ctx, gmail.Config{
			HistoryMax:      historyMax(*mailHistoryDays),
			HistoryPace:     *mailHistoryPace,
			CredentialsFile: *gmailCredentials,
			KeyringPath:     *gmailKeyring,
			StatePath:       *gmailState,
			Accounts:        splitNonEmpty(*gmailAccts),
			Logger:          logger,
		})
		if err != nil {
			logger.Error("gmail connector init failed — skipping", "err", err)
		} else {
			d.Register(gm)
			logger.Info("registered connector", "platform", "gmail")
		}
	}
	if *gdriveOn {
		gd, err := gdrive.New(ctx, gdrive.Config{
			CredentialsFile: *gdriveCreds,
			Accounts:        splitNonEmpty(*gdriveAccts),
			StatePath:       *gdriveState,
			Files:           splitNonEmpty(*gdriveFiles),
			PollInterval:    *gdrivePoll,
			Logger:          logger,
		})
		if err != nil {
			logger.Error("gdrive connector init failed — skipping", "err", err)
		} else {
			d.Register(gd)
			logger.Info("registered connector", "platform", "gdrive", "accounts", len(gd.Accounts()))
		}
	}
	if *tgAppID != 0 && *tgAppHash != "" {
		tg := telegram.New(telegram.Config{
			AppID:       *tgAppID,
			AppHash:     *tgAppHash,
			Phone:       *tgPhone,
			BotToken:    *tgBotTok,
			SessionPath: *tgSession,
		})
		d.Register(tg)
		logger.Info("registered connector", "platform", "telegram", "app_id", strconv.Itoa(*tgAppID))
	}
	if *metaOn {
		token := *metaToken
		if token == "" && *metaTokenF != "" {
			if b, err := privatefs.ReadSecret(*metaTokenF); err == nil {
				token = strings.TrimSpace(string(b))
			} else {
				logger.Error("meta token file read failed — skipping", "err", err)
			}
		}
		statePath := *metaState
		if statePath == "" {
			if home, err := os.UserHomeDir(); err == nil {
				statePath = home + "/.switchboard/meta-state.json"
			}
		}
		backend, err := meta.NewMautrixBackend(meta.Config{
			Homeserver: *metaHS, UserID: *metaUser, Token: token,
		})
		if err != nil {
			logger.Error("meta connector init failed — skipping", "err", err)
		} else {
			mc := meta.NewClient(meta.Config{
				Homeserver: *metaHS, UserID: *metaUser, Token: token,
				StatePath:  statePath,
				SelfHandle: *metaHandle, SelfEmail: *metaEmail, SelfPhone: *metaPhone,
				Logger: logger,
			}, backend)
			if err := mc.Load(); err != nil {
				logger.Warn("meta state load failed (continuing fresh)", "err", err)
			}
			allow := map[string]bool{}
			for _, n := range splitNonEmpty(*metaNetworks) {
				allow[n] = true
			}
			if allow[meta.PlatformInstagram] {
				d.Register(mc.Instagram())
			}
			if allow[meta.PlatformMessenger] {
				d.Register(mc.Messenger())
			}
			logger.Info("registered connector", "platform", "meta", "networks", *metaNetworks)
		}
	}
	if *accountsFile != "" {
		accs, err := accounts.Load(*accountsFile)
		if err != nil {
			logger.Error("accounts file", "err", err)
			os.Exit(1)
		}
		legacy := legacyInstances{historyMax: historyMax(*mailHistoryDays), historyPace: *mailHistoryPace, larkDir: *larkDir, lark: legacyLark, gdrivePoll: *gdrivePoll,
			tgAppID: *tgAppID, tgAppHash: *tgAppHash, tgSession: *tgSession, waDB: *waDB}
		if *larkMailOn && legacyLark != nil {
			legacy.larkmail = *larkMailAcct
		}
		if *gmailOn {
			legacy.gmail = splitNonEmpty(*gmailAccts)
			legacy.gmailAll = len(legacy.gmail) == 0
		}
		if *gdriveOn {
			legacy.gdrive = splitNonEmpty(*gdriveAccts)
		}
		registerAccounts(ctx, d, accs, legacy, logger)
	}
	if *igBrowser {
		sessFile := *igSessionFile
		if sessFile == "" {
			if home, err := os.UserHomeDir(); err == nil {
				sessFile = home + "/.switchboard/ig-session.json"
			}
		}
		igc, err := igweb.New(igweb.Config{
			SessionPath:    sessFile,
			ProxyAddr:      *igProxy,
			ExpectedEgress: *igEgress,
			EgressTTL:      60 * time.Second,
		})
		if err != nil {
			logger.Error("ig-browser init failed — skipping", "err", err)
		} else {
			d.SetIGBrowser(igc)
			logger.Info("enabled instagram browser (read-only)", "proxy", *igProxy, "egress", *igEgress, "session", sessFile)
		}
	}
	if *xBrowser {
		sessFile := *xSessionFile
		if sessFile == "" {
			if home, err := os.UserHomeDir(); err == nil {
				sessFile = home + "/.switchboard/x-session.json"
			}
		}
		xc, err := xweb.New(xweb.Config{
			SessionPath:    sessFile,
			ProxyAddr:      *xProxy,
			ExpectedEgress: *xEgress,
			EgressTTL:      60 * time.Second,
		})
		if err != nil {
			logger.Error("x-browser init failed — skipping", "err", err)
		} else {
			d.SetXBrowser(xc)
			logger.Info("enabled x.com browser (read-only)", "proxy", *xProxy, "egress", *xEgress, "session", sessFile)
		}
	}

	if err := d.Run(ctx, *addr); err != nil {
		logger.Error("daemon exited", "err", err)
		os.Exit(1)
	}
}

// historyMax is the Gmail history limit for -mail-history-days: at least the
// 30 days read first.
func historyMax(days int) time.Duration {
	return max(time.Duration(days)*24*time.Hour, 30*24*time.Hour)
}

// secretFlags carry credentials; passing them as arguments exposes them to
// every local user through the process list.
var secretFlags = map[string]bool{"telegram-app-hash": true, "telegram-bot-token": true, "meta-token": true}

// envName is the environment variable that sets a flag: SWITCHBOARD_ plus the
// flag name in upper snake case.
func envName(flagName string) string {
	return "SWITCHBOARD_" + strings.ToUpper(strings.ReplaceAll(flagName, "-", "_"))
}

// commandLineSecrets lists the credential flags that were given as arguments.
func commandLineSecrets(fs *flag.FlagSet) []string {
	var names []string
	fs.Visit(func(f *flag.Flag) {
		if secretFlags[f.Name] && f.Value.String() != "" {
			names = append(names, f.Name)
		}
	})
	return names
}

// applyEnvDefaults sets every flag that was not given on the command line from
// its environment variable, when that variable is set and not empty. An
// explicit argument always wins.
func applyEnvDefaults(fs *flag.FlagSet, lookup func(string) (string, bool)) error {
	given := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { given[f.Name] = true })
	var firstErr error
	fs.VisitAll(func(f *flag.Flag) {
		if given[f.Name] || f.Name == "version" {
			return
		}
		value, ok := lookup(envName(f.Name))
		if !ok || value == "" {
			return
		}
		if err := fs.Set(f.Name, value); err != nil && firstErr == nil {
			firstErr = fmt.Errorf("%s: %w", envName(f.Name), err)
		}
	})
	return firstErr
}

func splitNonEmpty(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func watchConfig(on bool, keyFile, model string, cost, price float64, contextDir string) *daemon.WatchConfig {
	if !on {
		return nil
	}
	return &daemon.WatchConfig{JevKeyFile: keyFile, JevModel: model, CostPerCall: cost, USDPerMTok: price, ContextDir: contextDir}
}

// larkDocsCaller makes the Lark documents connector's calls through the Lark
// connector, as the app or as its user.
type larkDocsCaller struct{ lk *lark.Connector }

func (l larkDocsCaller) Call(ctx context.Context, method, path string, query map[string]string, body any, asUser bool) (json.RawMessage, error) {
	data, err := l.lk.DocsCall(ctx, method, path, query, body, asUser)
	var ref *lark.RefusedError
	if errors.As(err, &ref) {
		return nil, &larkdocs.Refused{Code: ref.Code, Msg: ref.Msg}
	}
	return data, err
}

// fallbackFields reads -promise-fallback-fields; a bad value stops the daemon.
func fallbackFields(raw string) map[string]any {
	if raw == "" {
		return nil
	}
	var out map[string]any
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		fmt.Fprintf(os.Stderr, "-promise-fallback-fields: %v\n", err)
		os.Exit(2)
	}
	return out
}

// zoneOf reads -promise-zone; a bad name stops the daemon.
func zoneOf(name string) *time.Location {
	z, err := time.LoadLocation(name)
	if err != nil {
		fmt.Fprintf(os.Stderr, "-promise-zone: %v\n", err)
		os.Exit(2)
	}
	return z
}

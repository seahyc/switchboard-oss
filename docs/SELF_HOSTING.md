# Self-hosting

Switchboard runs on macOS or Linux. A source install requires Go 1.26 or newer. No database server, model service, gbrain, Honcho, or paid inference API is required for an empty archive or basic message capture.

Before you connect a WhatsApp or Telegram account, read the [account warning](../README.md#warning-your-whatsapp-or-telegram-account-can-be-banned). Both connectors are unofficial clients, and either company can ban the account.

## Install

From source:

```sh
git clone https://github.com/seahyc/switchboard-oss.git
cd switchboard-oss
./scripts/install-standalone.sh
```

The installer builds `switchboardd`, `switchboard`, and `switchboard-mcp` with CGO disabled. It installs binaries under `~/.local/bin` and creates the private state directory `~/.switchboard` with owner-only permissions. It does not start the daemon or connect an account.

Choose `darwin-arm64` for Apple Silicon, `darwin-amd64` for Intel Macs, `linux-amd64` for most Intel/AMD Linux hosts, or `linux-arm64` for ARM Linux. Download the matching release archive and its `.sha256` file from [GitHub Releases](https://github.com/seahyc/switchboard-oss/releases). Verify the checksum before extracting:

```sh
# macOS
shasum -a 256 -c switchboard-VERSION-OS-ARCH.tar.gz.sha256

# Linux
sha256sum -c switchboard-VERSION-OS-ARCH.tar.gz.sha256
```

Extract into a new directory, then install the prebuilt binaries without Go:

```sh
mkdir switchboard-release
tar -xzf switchboard-VERSION-OS-ARCH.tar.gz -C switchboard-release
cd switchboard-release
```

```sh
./scripts/install-standalone.sh --bin-dir .
```

Keep the bundled license files and third-party notices with the binaries. On Linux, you can also install a systemd user unit with `--systemd`; the installer does not enable or start it. It refuses to replace an existing unit unless you explicitly add `--replace-service`.

## Start an empty daemon

Run this in a terminal and leave it running:

```sh
~/.local/bin/switchboardd \
  -db "$HOME/.switchboard/switchboard.db" \
  -api-token-file "$HOME/.switchboard/api.token" \
  -qr-dir "$HOME/.switchboard"
```

The API defaults to `127.0.0.1:8717`. The daemon refuses to listen on anything but a loopback address. On first start it creates two random credentials beside each other, each readable only by you:

| File | What it allows | Who uses it |
| --- | --- | --- |
| `~/.switchboard/read.token` | Search and read the archive | The CLI and the MCP adapter, by default |
| `~/.switchboard/api.token` | Everything: connector login, backfill, people-graph changes and, if enabled, sending | You, with `--admin` |

Treat both like passwords. In another terminal, use the CLI:

```sh
~/.local/bin/switchboard list-chats
```

The default daemon has no connectors registered, so `list-chats` returns an empty list. The CLI found `read.token` by itself. A command that changes something needs the administrator token; add `--admin` to it (or set `SWITCHBOARD_ADMIN=1`):

```sh
~/.local/bin/switchboard reproject --admin
```

If your tokens are not in `~/.switchboard`, set `SWITCHBOARD_TOKEN_FILE` to the read token and `SWITCHBOARD_ADMIN_TOKEN_FILE` to the administrator token.

## Sending is off by default

The daemon refuses to send, react, start a chat, tap a button or vote in a poll until it is started with `-allow-outbound`. Sending as you on WhatsApp or Telegram is the most likely way to get an account banned, so leave it off unless you need it.

When you do turn it on:

```sh
printf '%s\n' 'whatsapp:15555550123@s.whatsapp.net' 'telegram:*' > "$HOME/.switchboard/outbound-allow.txt"
chmod 600 "$HOME/.switchboard/outbound-allow.txt"

~/.local/bin/switchboardd \
  -allow-outbound \
  -outbound-allow-file "$HOME/.switchboard/outbound-allow.txt"
```

- `-outbound-allow-file` lists the only recipients that can be written to, one per line: an exact chat id as `list-chats` prints it, or `<platform>:*` for every chat on a platform. Lines starting with `#` are comments. An empty list is an error. Without this flag every recipient is allowed and the daemon logs a warning. For `start-chat`, list the recipient as `<platform>:<handle>`.
- `-outbound-rate-per-min` (default 20) and `-outbound-rate-per-day` (default 500) cap sends across all recipients. A request over the cap is refused with HTTP 429 and a `Retry-After` header. Set a cap to 0 to remove it.
- Only the administrator token can send. A caller with the read token is refused whatever the flags say.

These limits bound mistakes. They do not replace asking the person before each send: an agent that holds the administrator token should still confirm every message.

## Answer people as a bot

A connector can have a bot of its own, separate from your account: on Lark, the app whose credentials Switchboard
uses has a bot. Messages people address to that bot (a direct chat with it, or a group message that @mentions it) are
archived like any other, as sightings of the bot's own account. An agent reads them from that account's inbox and
replies as the bot, so people talk to the agent without anything being sent as you.

### A bot account

List the app's bot in the accounts file ([ACCOUNTS.md](ACCOUNTS.md)) and give the agent a subscriber credential whose
`send_as` names the bot account ([SUBSCRIBERS.md](SUBSCRIBERS.md)), with an empty scope if it should read nothing
else. It can:

| Call | What it does |
|---|---|
| `GET /accounts/<bot>/inbox?after=<seq>&limit=<n>` | Messages addressed to the bot after `seq`, oldest first, with `last_seq`: the bot account's feed, filtered to what addresses the bot. Start with `after=-1` to learn `last_seq` without replaying older messages, then keep the `seq` of the last message handled. |
| `GET /accounts/<bot>/identity` | The bot's id and name. |
| `GET /accounts/<bot>/doc?url=<link>&chat=<chat>` | The title and text of a Lark document linked in `chat`, read as the bot's app. Refused unless the link was in that chat and the app can open the document. |
| `POST /accounts/<bot>/send` | `{chat_id, text, plain?, card?, buttons?, reply_to?, in_thread?, key?, ack_for?}`: sends `text` as the bot, as Markdown unless `plain` is set (Markdown Lark refuses is sent again as plain text). `in_thread` puts a reply in the replied-to message's thread. A retry with the same `key` within an hour does not post twice. With `card: true` the text goes as a card the bot can edit later, for a message that shows progress. `buttons` (with `card`, at most 8) are `{text, value, style?}`: `value` a flat string map, `style` `primary`, `danger` or `text` (a quiet one). A tap reaches the inbox as a `card_action` item from the person who tapped (only someone on the allow list), with `parent_id` the card and `text` the button's `value` as JSON; it needs the app's `card.action.trigger` callback on the long connection. `input` (with `buttons`) is a text box above them, `{label?, placeholder?, value?}`: a tap on any button then also carries what was typed, as `input` in the item's `text`, and `value` is what the box holds at first (at most 1000 characters). `title` (with `card`) is the card's header, and a line `---` in the text divides it. `POST /accounts/<bot>/edit` `{message_id, text, title?, buttons?, input?}` replaces the card: without `buttons` it has none. `ack_for` is below. |
| `POST /accounts/<bot>/edit` | `{message_id, text}`: replaces the Markdown of a card the bot sent. Lark allows this for 14 days. |
| `POST /accounts/<bot>/react` | `{message_id, emoji}`: the bot's reaction, a Lark `emoji_type` such as `Get` or `THUMBSUP`. |
| `POST /accounts/<bot>/file` | Multipart form: `chat_id`, optional `reply_to`, `in_thread` and `key`, and the `file` (its filename is the name people see). Sends it as the bot: an image message for an image Lark takes (up to 10 MB), otherwise a file message (up to 30 MB). |
| `POST /accounts/<bot>/request` | `{message_id, decision, at?, sig?}`: the owner's decision (`approve` or `reject`) on a request from someone off the allow list (see below). |
| `POST /accounts/<bot>/task` | `{task_guid, op, …}`: the bot's work on a task given to it (Lark task agents, see [LARKTASK.md](LARKTASK.md)): `comment` (`text`), `status` (`status` 1 to 4: not started, running, waiting for a person, done; `progress` a short line), `steps` (`steps`, the task's step log) or `report` (`state` running, blocked, completed, stopped or failed, for `execution_id`). Only a task assigned to this app and made by someone on the allow list. |

The `/bot/*` endpoints and the bot credential (`-bot-token-file`) that served one Lark app's bot were retired: the
account endpoints above replaced them. The old flags are accepted and ignored, with a warning. The table the old
endpoints read, `bot_inbox`, is kept as `bot_inbox_archive`, and a `seq` a reader kept from it still moves over to
the account's inbox by itself.

Each inbox entry has the message id, chat id and type (`dm` or `group`), the thread, root and parent ids, the sender's
id (a Lark `open_id`) and the text, with other people's mentions shown as `@Name` and the bot's own mention removed.
`reason` says why it is there: `dm`, `mention`, `thread_reply` (a group reply, without a mention, to a message the app
sent or that mentions the bot) or `thread_root` (a group message, without a mention, in a thread whose first message
is one of those); `reason_id` names that message. Only `dm` and `mention` say the message is for the bot: people in a
thread the app started may be talking to each other, and other programs may send with the same app. So a thread item
also carries `thread`, the thread's earlier messages from the archive (its first message and the latest 30 before this
one, each with sender, `from_app` and text), for the agent to judge whether the message is meant for it.
`via: "thread"` marks the same items.
`bot_thread` is true on a group message that replies to a message the bot's own app sent, or sits in a thread the app
has posted in within the last 30 days, whichever program posted it (a message that only mentions the bot does not
count). Such a message reaches the inbox even when it replies to a person. The app's own posts never arrive as events,
so Switchboard reads the thread from Lark when a person's message arrives in it and remembers the answer (read again
after 5 minutes for a day after the app's latest post, hourly for a week, then daily; at most 20 thread reads a minute).
It polls nothing. A reader can use `bot_thread` to acknowledge a message with a reaction without waking an agent.

To let the bot serve only some people, list them in a private file (mode `600`), one `<platform>:<user id>` per line
(`lark:ou_…`), and pass `-bot-allow-file` (or `SWITCHBOARD_BOT_ALLOW_FILE`). A bot account may also have its own list
in the accounts file. Then:

- the inbox returns only their direct messages to the bot; group mentions and other people's messages stay out of it
  (they are still archived).
- `send` and `file` are refused (`403`) unless `chat_id` is a direct chat in which one of them wrote to the bot in the
  last 14 days, and `edit` and `react` unless the message is in such a chat.

To serve them in group chats too, add `-bot-group-window` (`24h`, say). Then:

- the inbox also returns their group messages that @mention the bot. Group messages from anyone else, and a mention of
  everyone (@all), stay out of it.
- The bot may send, send files, edit and react in a group for that long after one of them mentioned it there (in a
  thread, by replying to the mention with `in_thread`). A group nobody on the list mentioned it in recently is
  refused like any other chat.

Without the window (the default) only direct chats are served.

To take requests from everyone else for the bot's owner to approve, add `-bot-request-window` (`2h`, say). Then:

- the inbox also returns anyone else's direct messages to the bot and group messages that @mention it, with
  `"class": "needs_approval"` on the entry. A mention of everyone (@all) is not a mention of the bot and stays out.
  The item carries `sender_name` and, for a group, `chat_name` when Lark gives them.
- Before the owner decides, `send` with `ack_for` set to the request's message id posts one short note (500 bytes at
  most, not a card) in reply to it: `reply_to` must be that message. A second one is refused (`429`), and so is one
  past `-bot-request-chat-acks` (default 3) requests acknowledged in that chat, or `-bot-request-daily-acks`
  (default 20) in all chats, in the last 24 hours.
- `request` `{message_id, decision}` records the owner's decision, once: `"approve"` lets the bot reply to that request
  (`reply_to` it, in its thread with `in_thread`) and react and edit in its chat for the window, and answers
  `open_until`; `"reject"` lets it post one closing note with `ack_for`. Nothing else reaches that chat.

Switchboard does not ask the owner: the agent that reads the inbox does, and calls `request` with the answer. On its
own that means anything holding the bot account's credential can approve a stranger. So that an approval is the
owner's, set either or both of these:

- `-bot-request-owner-chats` lists the owner's direct chats with the bot, as archived from the owner's own account
  (for example `telegram:user:<bot user id>`, or `lark:oc_…` for the owner's Lark direct chat with the bot when the
  Lark connector runs as the owner). An approval then counts only if the owner said so there: a message from
  the owner's account (`is_self`, and not sent by the bot), sent after the request and in the last 30 minutes, saying
  `approve`, `yes`, `ok`, `reply only` or `act`, in reply to a message of the bot's that contains the request's message
  id (in its text or its card). On Lark, the owner's tap on a button of that message counts too when the button's
  `value` has a `decision` saying the same and the card's text box, if any, is empty: words never approve. The agent posts its
  question to the owner with that id in it. When the owner's answer has not been archived yet, the call is refused
  (`403`), and the agent retries for a short while.
- `-bot-request-signers` is a file of Ed25519 public keys (base64, one per line). `request` with `at` (RFC 3339) and
  `sig` (base64 Ed25519 over `switchboard bot request\n<message_id>\napprove\n<at>`) by one of them also proves an
  approval, if `at` is no older than 30 minutes. Use it for an owner console that holds the private key where the bot
  cannot reach it.

A rejection needs no proof. Keep the bot account's credential away from anything the request's author could steer
anyway.

Without the file the bot can post in any chat it is in, and the inbox shows everyone; deciding whom the agent obeys is
then the agent's job alone. Set it whenever the agent's sandbox could leak its credential.

- A subscriber credential acts only as the accounts its `send_as` lists; the read token cannot act as a bot account.
- Sending as the bot does not need `-allow-outbound`, and the outbound allow list does not apply (`-bot-allow-file`
  does). Each bot account has its own rate caps (the accounts file), separate from your own sends.
- What the bot sends is archived as the bot account's message, never as yours.
- On Lark the bot receives group messages only when it is mentioned, unless the app has the permission to read every
  group message; either way only what addresses the bot reaches the inbox.

## Settings and secrets

Every `switchboardd` flag can also be set through the environment as `SWITCHBOARD_<FLAG>`, with dashes turned into underscores: `-whatsapp-db` becomes `SWITCHBOARD_WHATSAPP_DB`, and `-allow-outbound` becomes `SWITCHBOARD_ALLOW_OUTBOUND=true`. A flag on the command line wins over the environment. [`.env.example`](../.env.example) lists the common ones.

Command-line arguments are visible to every user on the machine through the process list. Keep secrets out of them:

- put a secret in a private file (mode `600`) and pass the path: `-slack-token-file`, `-telegram-app-hash-file`, `-telegram-bot-token-file`, `-meta-token-file`;
- or set it in a private environment file, for example `SWITCHBOARD_TELEGRAM_APP_HASH`.

The daemon logs a warning when a secret is passed as an argument. For a login code or password, `switchboard auth-submit` reads the value from a file (`--value-file PATH`), from standard input (`--value -`) or from `SWITCHBOARD_AUTH_VALUE`.

## Connect WhatsApp

Stop the empty daemon with Ctrl-C. Restart it with a separate WhatsApp session database:

```sh
~/.local/bin/switchboardd \
  -db "$HOME/.switchboard/switchboard.db" \
  -api-token-file "$HOME/.switchboard/api.token" \
  -qr-dir "$HOME/.switchboard" \
  -whatsapp-db "$HOME/.switchboard/whatsapp.db" \
  -media-root "$HOME/.switchboard/media"
```

`-db`, `-api-token-file` and the read token already default to `~/.switchboard`, so the first two flags are shown only to make the paths explicit.

`-media-root` enables attachment storage. Switchboard downloads attachments
automatically only when the chat's importance score allows it. The CLI or MCP
`get-media` operation can request an attachment on demand when its source
connector can still fetch it. This does not guarantee access to every old file:
the platform may no longer provide it, and the configured media size cap can
evict stored files. Switchboard does not index PDF text. An agent must open a
retrieved PDF with local PDF-reading tools to inspect its contents.

The connector starts a QR login and writes the current code to `~/.switchboard/whatsapp-qr.png`; the image refreshes while login is pending. Open that local image in an image viewer, then on your phone open WhatsApp's **Linked devices** screen and scan it. Follow [WhatsApp's linked-device help](https://faq.whatsapp.com/1317564962315842/). Switchboard identifies itself as a named desktop client. Verify the new entry's name and that `auth-status whatsapp` reports connected; a scan alone does not prove pairing finished. The name is supplied during pairing, so changing it does not rename an existing link. The pairing session is stored locally in `whatsapp.db` and reused after restart.

In the CLI terminal, check status and list chats:

```sh
~/.local/bin/switchboard auth-status whatsapp --admin
~/.local/bin/switchboard list-chats --platform whatsapp
```

`auth-status` needs the administrator token, like every other step of a connector login.

Messages become available as WhatsApp delivers live messages and any history-sync events. Do not assume every message or deletion is available in the linked-device history. You can disconnect Switchboard from the phone's Linked devices screen; local records remain until you use the documented [local purge process](PRIVACY.md).

## Other connectors

See [Connector setup and limitations](CONNECTORS.md) for Slack, Telegram, Lark, Lark Mail, Gmail, Meta, Instagram, and X. Connectors require their own credentials or sessions and are disabled unless configured. Keep every token, session, and OAuth file out of shell history and source control. Read the [privacy guide](PRIVACY.md) before enabling capture.

## Run as a Linux user service

After installing with `--systemd`, inspect `~/.config/systemd/user/switchboardd.service`, then run:

```sh
systemctl --user daemon-reload
systemctl --user enable --now switchboardd.service
journalctl --user -u switchboardd.service -f
```

The unit reads optional settings from `~/.switchboard/switchboardd.env`, a private file the installer creates. Add connector settings there, one `NAME=value` per line, instead of editing `ExecStart`:

```sh
SWITCHBOARD_WHATSAPP_DB=/home/you/.switchboard/whatsapp.db
SWITCHBOARD_MEDIA_ROOT=/home/you/.switchboard/media
```

Use absolute paths; systemd does not expand `~` or `$HOME` in this file. Restart the unit after a change.

## Update and back up

Stop the daemon before replacing binaries or copying its SQLite database and connector state. Protect backups as private message data. Install the next release, review its release notes, then restart. The installer preserves state.

An upgrade from a version that had only `api.token` creates `read.token` on the next start. From then on the CLI and the MCP adapter use the read token, so scripts that run administrative or send commands need `--admin` or `SWITCHBOARD_ADMIN=1`. A script that sets `SWITCHBOARD_TOKEN_FILE` to `api.token` keeps working unchanged.

If startup reports a port conflict, stop the existing process or choose another loopback port with `-addr 127.0.0.1:8718`. Point the CLI at it with `SWITCHBOARD_ADDR=127.0.0.1:8718`. Credential files must have mode `600`.

For agent setup using the CLI and PDF retrieval, see [Agent setup](AGENT_SETUP.md).

### Make an older archive smaller

Each event's raw payload is stored zstd-compressed with a dictionary trained on the archive itself. Archives written by older versions keep their rows uncompressed until you rewrite them; reads are the same either way. The rewrite runs while the daemon keeps ingesting, a few hundred rows per transaction, and continues where it stopped if interrupted:

```sh
switchboard compress-log --admin
```

A dictionary made by the `zstd` command-line tool compresses better than the built-in one. Make it on the machine that holds the archive, pass it on the first run, and delete the samples, which are messages:

```sh
mkdir -m 700 /tmp/sb-samples
sqlite3 -readonly ~/.switchboard/switchboard.db "SELECT body FROM event_log WHERE body != '' AND seq % 250 = 3 LIMIT 4000" \
  | python3 -c 'import sys; [open(f"/tmp/sb-samples/{i}", "w").write(l) for i, l in enumerate(sys.stdin)]'
zstd --train -r /tmp/sb-samples -o /tmp/sb.dict --maxdict=112640
rm -rf /tmp/sb-samples
switchboard compress-log --admin --dict /tmp/sb.dict && rm /tmp/sb.dict
```

The file keeps its size after the rewrite: the freed pages are reused by new messages. To give the space back, stop the daemon and rewrite the file with `sqlite3 switchboard.db "VACUUM INTO 'switchboard.new.db'"`, check the copy, and swap it in. In SQL, read an event body as `sb_body(body, body_z)` and a kept raw payload as `sb_unz(raw_z)`; both work in `query-sql`.


### WhatsApp pairing does not finish

A successful phone scan is only the first step. Confirm that `switchboard auth-status whatsapp --admin` reports `connected: true` and `needs_auth: false` before treating setup as complete. Scan the current QR file in your private QR directory; a screenshot copied earlier may have expired.

Expired codes are removed and renewed automatically. A pairing failure clears the QR and leaves its failure stage visible in `auth-status` and the daemon log. For a device-store failure, check that the configured WhatsApp database and its directory are writable by the daemon user. Preserve the database and existing linked sessions. After resolving a failure, restart the daemon to retry pairing with a fresh QR.

### A message is missing

Recent live capture and complete history are different guarantees. Before you conclude that something is broken:

1. Check the running version with `switchboardd -version`.
2. Run `switchboard observability` and look at the connector's state and newest message time. A daemon that answers does not prove every connector is ingesting.
3. Compare one message from the same account and chat, allowing for time zones. Do not copy message text or credentials into logs or issue reports.
4. Work out which stage failed: an expired login, a disconnected live session, an incomplete backfill, or a delayed projection. Fix that stage; `switchboard backfill --chat CHAT_ID --admin` asks the connector for older history where the platform still serves it.

### A Telegram message shows the text of a reply to it

Older versions applied every edit of a Telegram reply to the message it replied to. The question took the answer's text, attachments and edit time, and the answer kept its first wording. A bot that streams its answer by editing a reply did this to every question it answered. New edits are stored correctly; rows written before the fix stay wrong until you repair them.

The repair works from the archive's own log, which still holds each message's original payload and every edit with the number of the message it belongs to. It does not contact Telegram, sends nothing, and emits nothing to subscribers, webhooks or workers. Start with a dry run, which only reports:

```sh
switchboard repair-telegram-edits --admin
switchboard repair-telegram-edits --admin --apply
```

The report counts the misdirected edits per chat and what happens to each message, with a few before and after samples (`--samples N`; `--redact` prints lengths instead of text; `--chat CHAT_ID` limits the run to one chat):

| Outcome | Meaning |
| --- | --- |
| `restored` | A message that held a reply's edit gets its own content back. |
| `edit_applied` | A reply gets the edit that was meant for it. |
| `inserted` | A reply that had no row gets one, made from its edit. |
| `replaced` | A row the bug made up under a message's id is replaced with that message's own content. |
| `removed` | A row the bug made up for a message the archive never held is removed. A backfill of the chat can fetch the real message. |
| `unchanged` | The row is already right. |
| `deleted` | The message is deleted and stays blank. |
| `unrecoverable` | The log holds nothing of the message's own to restore from. The row is left alone. |

`--apply` writes in batches, one transaction each. If it stops part way, run it again; a second run after a complete one changes nothing. The log itself is never rewritten. Back up the database first (`sqlite3 switchboard.db ".backup backup.db"` works while the daemon runs).

### A Telegram message is an empty "media" message

Older versions could not read a Telegram rich message: the formatted kind a bot sends for headings, lists, tables and code blocks. Telegram delivered it to them as unsupported media with no text, so the archive holds it as kind `media` with empty text, and the logged payload has nothing to restore it from. They also filed messages with a link preview as `media`. New messages are stored as text; rows written before the fix stay as they were until you repair them.

The repair reads each unreadable message again from Telegram through the daemon's own login (`messages.getMessages`, a few calls per hundred messages, paced) and writes its text to the row. It fixes link-preview rows from the archive alone. It sends nothing, marks nothing read, and emits nothing to subscribers, webhooks or workers. A dry run already reads from Telegram, so it can report what an apply would restore:

```sh
switchboard repair-telegram-text --admin
switchboard repair-telegram-text --admin --apply
```

`--chat CHAT_ID`, `--samples N` and `--redact` work as for `repair-telegram-edits`. The report counts the unreadable rows and link previews, and what happens to each message per chat:

| Outcome | Meaning |
| --- | --- |
| `restored` | Read again from Telegram; the row now has the message's text (and any attachments or buttons). |
| `reclassified` | A link-preview message becomes kind `text`. |
| `still_empty` | Telegram still sends the message without anything to show. The row is left alone. |
| `gone` | Telegram no longer has the message (it was deleted). The row is left alone. |
| `fetch_failed` | The chat could not be read (its error is in the chat's entry). The rows are left alone; run again later. |
| `changed_meanwhile` | A live edit or deletion changed the row during the run; the newer event stands. |

A restored row keeps who sent it, when, and what it replied to, and keeps the payload it was read with inline, since the log entry under its id holds the empty one. The log is not rewritten. `--apply` writes up to a hundred messages per transaction; a run that stops part way is finished by running again, and a second complete run changes nothing.

To work on a database file without the daemon, add `--db PATH`. A dry run opens the file read-only and is safe while the daemon runs. `--db PATH --apply` needs the daemon stopped, like `purge-chat`.

Other stores that copied message text before the repair (an optional integration, an export, an agent's notes) keep what they copied.

### The WhatsApp library is out of date

WhatsApp changes its protocol often, and an old [whatsmeow](https://github.com/tulir/whatsmeow) stops pairing or syncing. Releases are built with a current version; `scripts/check-whatsmeow-current.sh` reports how far behind a source checkout is. Update to the latest release before you report a WhatsApp problem.

---
name: switchboard-read
description: Read and browse the user's unified messaging history + social feeds via the `switchboard` CLI — list chats, read threads, search/grep the firehose, run read-only SQL, look up people, and browse Instagram/X. Use whenever you need to find, read, or reason over the user's messages (WhatsApp/Telegram/Lark/Gmail/Lark Mail/Instagram/Messenger), their social feeds, or who someone is. Read-only and safe — never sends anything.
---

# switchboard-read

`switchboard` is a CLI over the local switchboard daemon (the user's unified inbox +
social ingestion across WhatsApp, Telegram, Lark, Gmail, Instagram/Messenger, and X).
It talks to the daemon's HTTP API on `127.0.0.1:8717` and prints **JSON** to stdout.

**This skill is read-only.** Sending, reacting, starting chats, tapping buttons, and voting are outside this
workflow. Do not invoke outbound commands while searching or retrieving files. The CLI presents the
daemon's read-only token unless `--admin` or `SWITCHBOARD_ADMIN=1` is given, so nothing here needs
either: do not add them.

Before first use, follow [Agent setup](../../docs/AGENT_SETUP.md) to configure the
local CLI credential and enable attachment retrieval. Run `switchboard help` for
the installed version's command usage. All commands emit JSON; pipe to `jq`.

## Output size: compact by default

Message-returning commands (`read`, `message`, `search`, `grep`, `mentions`,
`social-activity`) print a **compact** shape by default, because the full objects carry the
raw platform payload (~1 MB per 20 messages). Per message you get: `id`, `platform`,
`chat_id`, `sender` (display name, else handle/phone/email/id), `ts`, `kind`, `text`
(cut at 500 chars with `…` and `"text_truncated": true`), `reply_to` (only when set),
`attachments` as `[{media_id, type, name, mime, size}]`; `social` (feed engagement) and `ui`
(buttons/poll/card, needed for tap-button/vote-poll) appear only when present. The
top-level JSON shape is unchanged: `read`/`search`/`mentions`/`social-activity` return an
array, `message` an object, `grep` an object with `matches` (compacted), `scanned`,
`truncated`, `hint`. So `jq '.[].chat_id'` still works.

- `--full` — complete message objects (all fields: `account_id`, `sender` object, `mentions`,
  `reactions`, `thread_id`, full untruncated `text`, ...) with `raw` omitted (`"raw": null`).
- `--raw` — also fetch each message's raw platform payload. Large; use `--full --raw` only
  when you must inspect the original payload for one or two messages
  (e.g. `switchboard message <id> --full --raw`).
- To read a truncated message in full: `switchboard message <id> --full`.

## When to use

- "What did X say?", "catch me up on the <group>" → `read` / `search`
- "Find the message about <topic>" → `search` (full-text) or `grep` (regex)
- "Who is <name> / how do I reach them?" → `resolve-person`
- "What's unread / who's waiting on me?" → `list-chats`, `mentions`
- "What are my friends posting?" / "what's on X?" → `ig-following-feed`, `x-following-feed`
- Anything analytical over the history → `query-sql` (read-only SQL over the firehose)

## Core commands

```
switchboard list-chats [--platform whatsapp|telegram|lark|gmail|larkmail|slack|instagram|x] [--since 24h] [--limit 100]
switchboard read <chat_id> [--since 7d] [--before <ts>] [--limit 50] [--desc]   # --desc = newest-first
switchboard message <id>                                  # one message by full id
# every message command above also takes --full and --raw (see "Output size")
switchboard search "<query>" [--platform P] [--person NAME] [--since 7d] [--limit 50]
switchboard grep "<regex>"   [--platform P] [--person NAME] [--since 7d] [--limit 50]
switchboard query-sql "SELECT ... FROM messages WHERE ..."   # READ-ONLY
switchboard mentions [--since 7d] [--limit 50]              # messages that @-mention the user
switchboard get-media <media_id>                          # resolve a stored attachment (path/url/meta)
```

Email: `gmail` is a Gmail mailbox and `larkmail` is a Lark Mail mailbox. An email that
reached both mailboxes is stored once (keyed on its Message-ID), under whichever platform
ingested it first. Search both, or omit `--platform`, when looking for an email.

`--since` / `--before` accept an RFC3339 timestamp or a **duration-ago**: `90m`, `24h`
(Go durations), or days/weeks such as `7d`, `2w`, `1.5d`. Options may come before or after
the positional argument; put `--` before a search term that starts with a dash.

## People

```
switchboard resolve-person "<name>"        # name → canonical person + their reachable identities/chats
switchboard core-network [--tier inner|active|normal] [--limit 100]
switchboard list-proposals [--limit N] [--offset N]   # pending identity-merge proposals to review
```

## Social browse (Instagram / X — read-only)

These browse live as the user's logged-in accounts, so they need the
administrator token (`--admin`); with the read token they are refused. The
stored social log below (`social-activity`) works with the read token.

```
switchboard ig-following-feed [--limit N]   # recent posts from accounts the user follows
switchboard ig-following                    # the complete follow list (enriched)
switchboard ig-profile <handle> | switchboard ig-stories | switchboard ig-feed [--max-id M] [--limit N]
switchboard x-following-feed [--limit N]    # X following timeline
switchboard x-profile <handle> [--limit N]
switchboard x-ingest [--limit N]            # pull the X feed+trends into the log (then read via search/query-sql)
```

The unified social log (IG + X, newest-first) is also a first-class read:

```
switchboard social-activity [--platform x|instagram] [--sub post,repost,trend] [--since 24h] [--limit 100]
```

Social posts land in the canonical log as `social_activity` events (`sub` = `post` /
`repost` / `story` / `trend`) with raw engagement fields (`likes`, `retweets`, `replies`,
`quotes`, `views`; trend volume in `views`) — read + judge them yourself; switchboard does
not rank or filter them. Prefer `social-activity` over `query-sql` for the social log.

## Ops / health (read-only)

```
switchboard observability        # per-platform ingest coverage + connector health + lag
switchboard auth-status PLATFORM   # connector login/health; needs the administrator token (--admin)
switchboard group-invite --chat <chat_id>   # a group's invite link (WhatsApp); needs the administrator token (--admin): anyone with the link can join
```

## Tips

- `--addr HOST:PORT` overrides the daemon address (default `127.0.0.1:8717`).
- Everything is JSON — chain with `jq` (e.g. `switchboard list-chats | jq '.[].chat_id'`).
- `chat_id` values come from `list-chats` / `search` results; pass them to `read`.
- For "messages from <person>" use `search --person "<name>"` (it resolves the name to
  the person's identities; the raw `sender_name` is often blank by design).

## Schema for query-sql

`query-sql` runs one read-only SELECT against the `messages` table (plus `messages_fts`).
Main `messages` columns: `id` (PK, `<platform>:<msgid>`), `platform`, `account_id`,
`chat_id`, `chat_type`, `sender_id`, `sender_name`, `sender_handle`, `sender_phone`,
`sender_email`, `is_self` (0/1), `ts` (RFC3339 text, UTC), `kind`, `text`, `reply_to`,
`thread_id`, `mentions` (JSON array), `mentions_self` (0/1), `deleted` (0/1), `edited_ts`,
`source`, `body` (the canonical event JSON without the platform's `raw` payload — never
`SELECT body` in bulk).

The raw payloads are stored compressed. A message's raw payload is
`sb_unz(messages.raw_z)` when that is set (an edited message), otherwise the `raw` of its
`event_log` row: `json_extract(sb_body(e.body, e.body_z), '$.raw')` from
`event_log e WHERE e.id = <message id>`. Always read `event_log` bodies through
`sb_body(body, body_z)`; `body` alone is empty for compressed rows.

Indexes: `idx_messages_chat_ts(chat_id, ts)`, `idx_messages_platform_ts(platform, ts)`
(also `idx_messages_mentions_self(mentions_self, ts)`, `idx_messages_kind_ts(kind, ts)`, and
`idx_messages_sender(platform, sender_id, ts, ...)` for per-person reads — filter `platform` and
`sender_id` together to use it).

**Always filter by `platform` and/or `chat_id` AND a `ts` range** (e.g.
`WHERE chat_id = '...' AND ts >= '2026-06-01T00:00:00Z'`), and select only the columns you
need with a `LIMIT`. Full-table scans time out at 5 s, and results are capped at 1000 rows.

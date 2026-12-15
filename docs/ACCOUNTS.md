# Accounts and connector instances

An *account* is one identity on one platform that Switchboard reads as: your
Telegram, your personal Gmail, your work Gmail, your Lark user, a Lark app's
bot, a bot's own Google account. Every account is an equal. Each runs as a
*connector instance* with its own credentials, cursor, health and backfill, and
a platform may have several.

The per-platform flags (`-gmail`, `-gdrive`, `-lark-config`, …) configure the
first instance of their platform, as before. Further accounts come from a
private `-accounts-file` (0600):

```json
{"accounts": [
  {"id": "gmail:bot@example.com",  "platform": "gmail",  "owner": false, "credentials_file": "/private/bot-google.json"},
  {"id": "gmail:me@work.example",  "platform": "gmail",  "keyring": true},
  {"id": "gdrive:bot@example.com", "platform": "gdrive", "owner": false, "credentials_file": "/private/bot-google.json",
   "state_file": "/private/gdrive-state.json", "files": ["<file id>"]},
  {"id": "lark:other-tenant", "platform": "lark", "kind": "user", "config_dir": "/private/lark-other"},
  {"id": "lark:bot",          "platform": "lark", "kind": "bot",  "config_dir": "/private/lark-app"},
  {"id": "telegram:work",     "platform": "telegram", "state_file": "/private/telegram-work.session"},
  {"id": "whatsapp:work",     "platform": "whatsapp", "state_file": "/private/whatsapp-work.db"},
  {"id": "larkmail:me@work.example", "platform": "larkmail", "config_dir": "/private/lark-app"}
]}
```

| field | meaning |
|---|---|
| `id` | the instance name; for Gmail, Drive and Lark Mail the account id, `<platform>:<address>` |
| `platform` | `gmail`, `gdrive`, `lark`, `larkmail`, `telegram` or `whatsapp` |
| `kind` | `user` (default) or `bot` (a Lark app's bot) |
| `owner` | `false` for an account that is not yours (a bot's mailbox). It never counts as you: its address is not one of your ids, mentions of it are not your mentions, and `is_self` on its messages still means *you* sent it |
| `credentials_file` | Gmail and Drive: an `authorized_user` file or a list of account records |
| `keyring` | Gmail: use the keyrings.alt store instead (`keyring_path` to override its location) |
| `state_file` | Gmail, Drive and Lark Mail: the cursor file (default `~/.switchboard/<platform>-<address>.json`). Telegram: the session file (default `~/.switchboard/telegram-<name>.session`). WhatsApp: the session database (default `~/.switchboard/whatsapp-<name>.db`) |
| `files` | Drive: file ids this account always watches |
| `config_dir` | Lark: the app's config directory. Lark Mail: the config directory of the Lark app whose user token reads the mailbox |
| `folders` | Lark Mail: the folders read (default `INBOX` and `SENT`) |
| `allow_file` | An account a bot sends as (kind `bot`, or `owner: false`): for a bot, the people it serves (`<platform>:<user id>` per line, as `-bot-allow-file`, which applies when this is absent); for any other account, the chat ids it may write in (required to send at all) |
| `rate_per_min`, `rate_per_day` | That account's send caps (default 30 and 1000; 0 = no cap) |

An account the flags already run is skipped with a warning, so it never runs
twice. A new Gmail instance starts from now; use `POST /backfill` for history.

## Lark: a user and a bot per app

A Lark app instance reads as two accounts. Its **user** account
(`lark:<user open_id>`) sees what the user token polls. Its **bot** account
(`lark:<bot open_id>`) sees what the app's websocket delivers: direct messages
to the bot, group messages that mention it, card taps. A `"kind": "bot"` entry
with the app's `config_dir` turns the bot account on; without it, websocket
events are filed under the user, as before. A message both see is stored once
with a sighting per account. A further app or tenant is another `kind: user`
entry with its own `config_dir`.

### The bot inbox is a view of the bot's feed

With the bot account on, `GET /accounts/<bot>/inbox` reads the bot account's
feed and keeps what addresses the bot (a direct message, a group message that
mentions it, a group reply in a thread with it), decided from the archived
message by the same rules as on arrival, then applies `-bot-allow-file`,
`-bot-group-window` and `-bot-request-window`. An item's `seq` is its feed seq
plus 2^40, as the retired `GET /bot/inbox` gave it, so a reader's cursor
carries over. A `seq` a reader kept from the older bot inbox table (now
`bot_inbox_archive`, no longer written) is recognised and moved to the first
message it had not read.

### People across apps

A Lark `open_id` is per app. People are joined on `union_id` (the same under
every app of a tenant), falling back to `user_id`, looked up through whichever
app the `open_id` belongs to.

### Sending as an account

A subscriber with `send_as` sends through `POST /accounts/<account>/send`,
`/edit`, `/react` and `/file` ([SUBSCRIBERS.md](SUBSCRIBERS.md)), as a bot
account of any app or an account that is not yours, through that account's own
instance. A bot writes in a direct chat where someone it serves wrote to it in
the last two weeks, or a group where one of them addressed it within
`-bot-group-window`, judged from its own account's feed. What a bot sends is
filed under its account. The `/bot/*` endpoints and the bot credential that
served the first app's bot were retired; these replaced them.

## Lark Mail

A `larkmail:<address>` entry reads that mailbox with the user token of the Lark
app in `config_dir` (the same token the app's `lark` instance holds; if no
instance runs that app, one is started for the token alone). It only lists and
reads messages, so the token needs mail read permission and nothing more. Lark
Mail's list has no change token, so the cursor is the message ids already read,
per folder, in `state_file`: a restart refetches nothing, and after a gap a
poll pages back (up to 50 pages of 20) until it meets an id it knows. A first
run reads the newest 5 pages per folder; `POST /backfill` reaches further.
Requests are spaced and Lark's rate-limit answers are retried with backoff;
`api_calls` in the instance's health counts them. Attachments of a person's
mail or a notification are fetched (a download URL from the Mail API) and
extracted after the last week of chat attachments; bulk mail's are not.
Event ids are `larkmail:<Message-ID>`, the same as the `-larkmail` flag's, so
moving a mailbox from the flag to the accounts file keeps its history and
duplicates nothing; while the flag reads the same address, the entry is
skipped.

## Telegram and WhatsApp

Some of their ids count per account, so a further account's ids carry its own
user id or number where they do. The flags' account (`-telegram-*`,
`-whatsapp-db`) keeps bare ids, so nothing already stored changes.

| what | flags' account | a further account |
|---|---|---|
| Telegram direct chat | `telegram:user:<peer>` | `telegram:<self>/user:<peer>` |
| its message | `telegram:user:<peer>:<n>` | `telegram:<self>/user:<peer>:<n>` |
| Telegram basic group | `telegram:chat:<id>` | `telegram:chat:<id>` (the same group for every member) |
| its message | `telegram:chat:<id>:<n>` | `telegram:<self>/chat:<id>:<n>` (Telegram numbers it per account) |
| channel, supergroup, their messages | `telegram:channel:<id>[:<n>]` | the same: global |
| WhatsApp direct chat | `whatsapp:<peer jid>` | `whatsapp:<self number>/<peer jid>` |
| WhatsApp group, its messages | `whatsapp:<group jid>`, `whatsapp:<msg id>` | the same: global |

Two accounts never produce the same id for different messages, and a message
two accounts see in a shared channel, supergroup or WhatsApp group has one id:
one event, a sighting per account. A WhatsApp message id is chosen at random by
the sending device, so a direct message between two connected accounts is one
event too, seen in each account's own chat.

A further instance takes only chat ids that carry its own account, and refuses
a bare direct chat id (that conversation is the flags' account's). Telegram
accounts share the `-telegram-app-id` and app hash. Pair a further account
before adding it: its session file must already be logged in, because the
interactive login and the QR file serve the platform's first instance.

## Seeing instances

- `GET /connectors` lists every instance: name, platform, whether it is the
  platform's primary, and its account ids.
- `GET /connectors/<name>/health` is one instance's health. For a further
  instance, `newest_ts` is the newest sighting through its own accounts.
- Sends and backfills of a chat go to the instance that owns it (Gmail and Drive
  chat ids name their account, a further Telegram or WhatsApp account's
  qualified ids name it), else to the platform's primary.
- An attachment is fetched by the instance of an account that saw its event,
  with that account's credentials: its first account, then its other
  sightings. A Lark app's bot account fetches with the app's own (tenant)
  token, so files people send the bot directly download too.

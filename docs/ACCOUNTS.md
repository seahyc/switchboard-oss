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
  {"id": "lark:bot",          "platform": "lark", "kind": "bot",  "config_dir": "/private/lark-app"}
]}
```

| field | meaning |
|---|---|
| `id` | the instance name; for Gmail and Drive the account id, `<platform>:<address>` |
| `platform` | `gmail`, `gdrive` or `lark` |
| `kind` | `user` (default) or `bot` (a Lark app's bot) |
| `owner` | `false` for an account that is not yours (a bot's mailbox). It never counts as you: its address is not one of your ids, mentions of it are not your mentions, and `is_self` on its messages still means *you* sent it |
| `credentials_file` | Gmail and Drive: an `authorized_user` file or a list of account records |
| `keyring` | Gmail: use the keyrings.alt store instead (`keyring_path` to override its location) |
| `state_file` | Gmail and Drive: the cursor file (default `~/.switchboard/<platform>-<address>.json`) |
| `files` | Drive: file ids this account always watches |
| `config_dir` | Lark: the app's config directory |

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

## Telegram and WhatsApp

Their DM and basic-group ids count per account, so a second account there needs
ids qualified by account before it can share the archive. The accounts file
refuses them until then.

## Seeing instances

- `GET /connectors` lists every instance: name, platform, whether it is the
  platform's primary, and its account ids.
- `GET /connectors/<name>/health` is one instance's health. For a further
  instance, `newest_ts` is the newest sighting through its own accounts.
- Sends and backfills of a chat go to the instance that owns it (Gmail and Drive
  chat ids name their account), else to the platform's primary.

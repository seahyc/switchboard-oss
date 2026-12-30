# Subscribers: scoped credentials and the durable feed

Switchboard archives every connected account in one place. A *subscriber* is an
agent or tool that should see only part of it: a work assistant sees its own
mailbox and its own Lark bot, a family assistant sees Telegram, and neither sees
the rest. Each subscriber has its own credential, and its scope is enforced in the daemon.
A subscriber does not have to follow any instruction for the scope to hold.

## Layers

1. **Connected accounts.** Only what the daemon is connected to is archived.
2. **Scope (this document).** A subscriber credential reads only events seen
   through its accounts, on its platforms, in its chats.
3. **Filters and decisions.** A subscriber's own logic runs on what its scope
   returns. It can narrow the scope but never widen it.

## The subscribers file

`-subscribers-file` (or `SWITCHBOARD_SUBSCRIBERS_FILE`) names a private JSON
file (mode 0600):

```json
{
  "subscribers": [
    {
      "name": "work-assistant",
      "token_sha256": "<sha256 hex of the credential>",
      "scope": {
        "accounts": ["gmail:assistant@example.com", "lark:<bot account id>"],
        "platforms": [],
        "chats": [],
        "exclude_chats": []
      }
    }
  ]
}
```

- `accounts` is required. It matches the account an event was seen through
  (`GET /accounts` lists them). Use `"*"` for every account,
  `"<platform>:*"` for one platform's accounts, or the exact id for one account.
- `platforms` and `chats` narrow the scope further; an empty list means any.
  `exclude_chats` always removes chats.
- The file holds only a hash of each credential. The credential itself goes to
  the subscriber alone:

  ```sh
  umask 077
  openssl rand -hex 32 | tr -d '\n' > work-assistant.token
  sha256sum work-assistant.token | cut -d' ' -f1
  ```

A subscriber credential must differ from the administrator, read and bot
credentials. The daemon refuses to start otherwise.

### Owner-only accounts and DMs

Some events belong to the owner alone: a location feed, a personal mailbox,
direct messages. Mark them once, at the top of the file, and every credential
that is not marked `"owner": true` loses them, whatever its `accounts` say:

```json
{
  "owner_only": {
    "accounts": ["openenvelope:*", "gmail:me@example.com"],
    "dm_accounts": ["*"]
  },
  "subscribers": [
    {"name": "assistant", "owner": true, "token_sha256": "…", "scope": {"accounts": ["*"]}},
    {"name": "assistant-lane", "watch": false, "token_sha256": "…", "scope": {"accounts": ["*"]}}
  ]
}
```

- `accounts`: every event seen through these accounts is owner-only.
  `dm_accounts`: direct-message chats (`chat_type` `dm`) seen through these
  accounts are. Patterns are as in a scope.
- A non-owner credential has them excluded from every scoped read: `/feed`,
  `/events`, `/search`, `/grep`, `/mentions`, `/chats`, `/read`, `/message`,
  `/mail/thread`, `/accounts`, `/people/resolve`, `/media`, and its watchers.
  A message also seen through an account that is not owner-only (a group the owner and the
  bot are both in) stays visible as that account saw it.
- Default deny: a credential is the owner's only when the file says so.
  `/capabilities` tells a non-owner credential `owner_only_hidden`, never which
  accounts.
- `audiences` open named parts of the marking to credentials that carry
  them, for someone the owner shares a domain of his life with (a spouse
  reading his personal mailbox, say). Each grant lists patterns written
  exactly as in `accounts` or `dm_accounts`, so it can only re-open what is
  owner-only, never widen a scope; the credential's own `accounts` still
  bound what it reads. A subscriber names its audiences; an unknown one, or
  one on the owner's credential, is refused at start. `/capabilities` names
  the credential's audiences, never what they open.

  ```json
  {
    "owner_only": {
      "accounts": ["openenvelope:*", "gmail:me@example.com", "whatsapp:*"],
      "dm_accounts": ["*"],
      "audiences": {
        "spouse": {"accounts": ["gmail:me@example.com"]},
        "spouse-emergency": {"accounts": ["gmail:me@example.com", "whatsapp:*"], "dm_accounts": ["*"]}
      }
    },
    "subscribers": [
      {"name": "spouse-lane", "watch": false, "audiences": ["spouse"], "token_sha256": "…",
       "scope": {"accounts": ["gmail:me@example.com"]}}
    ]
  }
  ```
- `classes` open the marking per kind of data instead of per account: the
  owner's whereabouts, calendar or travel to a spouse's lane, never his
  money, his other mail or his DMs, though they arrive through the same
  accounts. Each class names the platforms it covers, a `match` (jq over the
  watcher view, as in WATCHERS.md: `.mail`, `.subject`, `.text`, `.chat_type`,
  …), the owner-only `accounts` and `dm_accounts` it re-opens (written
  exactly as in the marking) and its `audiences`. An event's class is the
  first, in file order, whose platforms and match take it, worked out as it
  is stored; so a class that stays the owner's (no audiences) goes before a
  shared one that could also take its events. A rule that fails on an event
  gives it no class it could be shared under. Which classes exist and who
  reads them is the file's: Switchboard names none.

  A sighting the marking hides is shown to a credential holding one of the
  class's audiences when its account is one the class re-opens; every
  exclusion that hides it must be (a chat of unknown type counts as a DM, so
  a class for such sources re-opens `dm_accounts` too, bounded by its
  platforms). The feed, `/events`, `/search`, `/grep`, `/mentions`,
  `/message`, `/mail/thread` and `/media` apply classes; reads of a whole chat
  (`/read`, `/chats`, `/accounts`) do not, so a class never opens a chat.
  Events stored before the classes, or before they changed, are classified
  in the background at start and re-open nothing until then.

  ```json
  {
    "owner_only": {
      "accounts": ["openenvelope:*", "gmail:me@example.com"],
      "dm_accounts": ["*"],
      "classes": [
        {"name": "money", "platforms": ["gmail"], "match": ".text | test(\"(?i)debited|statement\")"},
        {"name": "travel", "platforms": ["gmail"], "match": ".mail.kind == \"notification\" and (.subject | test(\"(?i)e-ticket|itinerary\"))",
         "accounts": ["gmail:me@example.com"], "dm_accounts": ["*"], "audiences": ["spouse"]},
        {"name": "whereabouts", "platforms": ["openenvelope"], "match": "true",
         "accounts": ["openenvelope:*"], "dm_accounts": ["*"], "audiences": ["spouse"]}
      ]
    },
    "subscribers": [
      {"name": "spouse-lane", "watch": false, "audiences": ["spouse"], "token_sha256": "…", "scope": {"accounts": ["*"]}}
    ]
  }
  ```
- Give each lane that acts for someone other than the owner its own
  non-owner credential, never the owner's or the read credential (which
  reads everything). `"watch": false` keeps such a credential off the watcher
  endpoints and out of the decision-model budget.

## What a subscriber can reach

| endpoint | scoped behaviour |
|---|---|
| `GET /capabilities` | `{"role":"scoped","subscriber":…,"scope":…}` |
| `GET /feed`, `POST /feed/ack`, `GET /feed/cursors` | only its sightings and its own cursors |
| `GET /events` | the live stream, only events in scope (first sightings only; use `/feed` to miss nothing) |
| `GET /chats` | only chats an account in scope has seen |
| `GET /read` | only a chat in scope; only messages seen through an account in scope |
| `GET /message` | 404 when out of scope |
| `GET /mail/thread?event=<id>` | the emails of that email's thread across mailboxes, oldest first; only those seen through an account in scope, 404 when none |
| `GET /search`, `GET /grep` | only matches in scope |
| `GET /mentions` | only mentions in scope |
| `GET /people/resolve` | a person only when an in-scope message is from them or mentions them; the card keeps only those identities, the contact details that came from them, and recent chats in scope. Directory results (the Lark organisation directory) need an account of that platform in scope and no chat filter |
| `GET /media/{id}`, `GET /media/{id}/meta` | 404 unless the attachment's message is in scope |
| `GET /accounts` | only its accounts |

A subscriber whose entry has `send_as` may also act as those accounts:
`POST /accounts/<account>/send|edit|react|file`, and for a bot account
`GET /accounts/<account>/inbox|identity` and `POST /accounts/<account>/request|task`
(bodies as in [SELF_HOSTING.md](SELF_HOSTING.md#a-bot-account)). The daemon allows only an
account a bot may send as, a bot account or one that is not the user's, with
that account's allow list and caps (see [ACCOUNTS.md](ACCOUNTS.md)). Never the
user's own accounts. What a bot account receives (its inbox) is not redacted:
it is the bot's own mail.

```json
{"name": "assistant", "token_sha256": "…", "scope": {"accounts": ["lark:*"]}, "send_as": ["lark:ou_…"]}
```

### Wakes

`wake_to` names the agents a credential may hand work to, and `wake_target`
makes a credential an agent's runtime, the one that reads that agent's wakes
(see [WAKES.md](WAKES.md)). A credential that only acts (`send_as`, `wake_to`,
`wake_target`) may leave `scope.accounts` empty: it then reads nothing, and
every read endpoint answers 403.

```json
{"name": "assistant-runtime", "token_sha256": "…", "scope": {"accounts": []}, "send_as": ["lark:ou_…"], "wake_target": "assistant"},
{"name": "task-center", "token_sha256": "…", "scope": {"accounts": []}, "wake_to": ["assistant"]}
```

A credential with `send_as` may also record what it sent, and with a
`wake_target` take a conversation of the account: see
[CONVERSATIONS.md](CONVERSATIONS.md).

### Named readers

Handing the one read credential to several clients means none of them can be
revoked or told apart. A subscriber marked `"reader": true` is a named read
credential instead: it reads exactly what the read credential reads (every
read endpoint, `/query-sql` included, with the same redaction), under its own
name. Only an owner credential whose scope is every account may be a reader,
and it only reads: no `send_as`, `wake_to`, `wake_target`, `audiences`, `budget` or `context_files`, and
`"watch": false`. The bot endpoints are 403 for it.

```json
{"name": "assistant-read", "owner": true, "reader": true, "watch": false, "token_sha256": "…", "scope": {"accounts": ["*"]}}
```

Every other endpoint answers 403 for a subscriber, including the core network,
SQL, coverage, administration, sends as the user and the bot endpoints. It stays 403 until
that endpoint applies a scope. `/query-sql` stays administrator and read
credential only: arbitrary SQL cannot be scoped.

## One message, several accounts

A message is stored once. When a second connected account sees it, for example
an email delivered to two mailboxes, the daemon records a *sighting*: that
account and the chat the message is in there. A subscriber scoped to the second
account receives the message as its own account saw it, with that account's
id and chat. It sees nothing of the first account.

## The durable feed

`GET /feed` is the replayable log. Every sighting has a monotonic `seq`.

```
GET  /feed?cursor=main                 # resume from the stored cursor (new cursor: from now)
GET  /feed?cursor=main&start=earliest  # a new cursor that replays from the beginning
GET  /feed?after=<seq>&limit=100&wait=25
POST /feed/ack {"cursor":"main","seq":<next>}
```

- Process a page, then acknowledge its `next`. After a crash the subscriber
  resumes from the last acknowledged seq and may see some entries again.
  Delivery is at least once; use the event `id` to deduplicate.
- When nothing is new, `wait` long-polls for up to 30 seconds.
- The cursor only moves forward: an acknowledgement older than the stored one
  (a late or retried request) is ignored and answered `{"seq": <stored>,
  "stale": true}`. To replay, move it back on purpose:
  `POST /feed/ack {"cursor":"main","seq":<earlier>,"replay":true}`.
- `GET /feed/cursors` shows each cursor's lag behind the head: `lag` in rows,
  and `behind_seconds`, the age of the oldest row it has not reached (0 when
  caught up). A reader that stopped shows up here within the hour.
- A cursor nothing reads any more (a reader retired or moved to watcher
  outcomes) still shows as lag. The administrator retires it:
  `DELETE /feed/cursors?subscriber=<name>&name=<cursor>`. A reader that comes
  back under that name starts again at the head, as a new cursor does.
- The feed starts when this version is first deployed. Earlier history is
  available through `/read` and `/search`.

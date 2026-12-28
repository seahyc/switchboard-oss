# Watchers and decision models

A subscriber (docs/SUBSCRIBERS.md) reads only its scope. Within that scope it
decides what deserves attention with **watchers** it writes itself, and with
**decision models** a broker inside the daemon runs for it. Every decision is
recorded, so "what would this have woken me for last week" is one call, and
every change is audited.

Start the daemon with `-watch` (and, for models, `-jev-key-file`).

```
 subscriber scope            accounts, platforms, chats            (subscribers file, administrator)
        │
 watchers                    jq match → wake | digest | drop | decide:<model>     (the subscriber)
        │
 decision models             a judge's yes/no over the event and a context recipe (the broker holds the key)
        │
 outcomes                    the audit trail and the queue readers pull wakes and digests from
```

## Watchers

A watcher is declarative JSON:

```json
{
  "description": "mail from the people I work for",
  "priority": 10,
  "source": "gmail",
  "accounts": ["gmail:*"],
  "match": "(.actor.email // \"\") | test(\"@example.com$\")",
  "transform": "{from: .actor.name, subject, text: .text[0:300]}",
  "action": "wake",
  "lane": "mail"
}
```

- Watchers run in `priority` order (then by name). **The first enabled watcher
  whose `source`, `accounts` and `match` admit the event decides.** No match is
  a digest: nothing is silently dropped unless a watcher says so.
- `match` and `transform` are jq, run embedded (gojq) with no environment
  (`$ENV` and `env` are empty), no `input`, no modules, a 100 ms limit, and
  only the event as input. A watcher can only narrow what the scope admits.
  A match that errors on an event is noted on the outcome and skipped.
- jq runs inside the daemon on every event, so it is held to limits. When
  written: at most 4000 characters, no `+=` or `*=`, no functions whose names
  start with `_`, and no literal count over 100000 (`range(1e9)`,
  `"x" * 1e9`). When run: one value may hold at most 8 MB of text and 262144
  values (a value that refers to itself counts every reference), integers at
  most 65536 bits, and a run may allocate at most 128 MB besides its 100 ms.
  Built-ins that can build values are checked after each call, except those
  that only select (`select`, `first`, `last`, `limit`, `recurse`, `getpath`,
  `values`, `objects`, …), so other functions cannot stand in a path
  expression (`del(f)`, `path(f)`, the left of `|=`).
- A watcher whose `match` or `transform` overruns (time, memory or size) three
  runs in a row is **disabled by switchboard**: a new version with
  `"enabled": false`, written `by` `switchboard` with the reason as its `note`
  (both shown by `GET /watchers`). A stored watcher that no longer passes the
  checks is disabled the same way when loaded. Disabled watchers never run;
  write the watcher again to turn it back on.
- `action` is `wake`, `digest`, `drop`, or `decide:<model>`.
- `jev` is an inline yes/no question (`{"instructions", "criteria",
  "threshold"}`): below the threshold, evaluation goes on to the next watcher.
- A wake for a message a session holds ([CONVERSATIONS.md](CONVERSATIONS.md))
  waits. If the holder answers, the decision is recorded as a digest. If it
  passes the message back, or does not answer in time, the decision is recorded
  as the wake it was. Until then there is no outcome for the event.
- An event older than 48 hours (a backfill, a replay) never wakes: it goes to
  the digest, unless the watcher sets `wake_old`.
- `lane`, `subagent` and `subagent_model` say what a wake is for, for the
  subscriber to act on; switchboard only checks their shape and puts them on
  each outcome. `lane` runs the wake in a conversation of its own.
  `subagent` names one of the subscriber's subagents (its standing
  workers): the subscriber starts a task for that subagent with the event as
  its brief, on `subagent_model` if given (a model name the subscriber knows,
  e.g. `sonnet` or `opus`). Without them a wake goes to the subscriber's main
  conversation. These keys were `role` and `role_model` until Dec 2026, then
  briefly `specialist` and `specialist_model`. A spec with an old key is
  refused with the new name; a store that has them is migrated at start.

### The event a watcher sees

```json
{
  "id": "<event id>", "seq": 123, "platform": "gmail", "source": "gmail",
  "kind": "message", "account": "gmail:me@example.com", "chat": "…", "chat_type": "email",
  "at": "2026-12-11T08:00:00Z", "age_seconds": 30, "backfill": false,
  "actor": {"id": "…", "name": "Ann", "email": "ann@example.com", "handle": "", "is_self": false},
  "subject": "…", "text": "…", "link": "…", "mentions": [], "reply_to": "", "thread_id": "", "target_id": "",
  "raw": {"account": "…", "chat": "…", "seq": 123, "…": "per platform"},
  "event": { "the canonical event, without its raw payload" }
}
```

- `source` is the platform, except Drive, whose source is `drive`.
- `kind`: `message` for mail and chat text; Drive `comment`, or the file
  activity `shared_with_me`, `modified`, `removed`; Lark Tasks `task` or
  `task_comment`; Lark documents (docs/LARKDOCS.md) `record_changed`,
  `field_changed`, `edited`, `title_changed`, `member_added`, `comment`,
  `follow`; GitLab merge requests (docs/GITLAB.md) `comment`, `system`, `push`,
  `opened`, `merged`, `closed`, `reopened`; otherwise the event's own kind (`media`, `reaction`, `edit`,
  `delete`, `system`, …).
- `subject`: a mail's subject, a Drive file's name, a task's summary.
- `raw` keeps the fields rules use: mail `to`, `cc`, `labels`, `threadId`;
  Drive `fileId`, `mimeType`, `byMe`, `author_verified`; Lark Tasks `change`,
  `changes`, `fields`, `task_guid`; Lark documents `file_token`, `table_id`,
  `record_id`, `action`, `changes` (`[{field, from, to}]`), `fields` (the
  record's current fields by name), `comment_id`, `mentioned`, `follow`;
  GitLab `project_id`, `project_path`, `mr_iid`, `mr_title`, `note_id`,
  `discussion_id`, `system`, `mentioned`, `position`, `version_id`,
  `before_sha`, `after_sha`, `state`, `merged_by`.
- `mail` (Gmail and Lark Mail only) is what the mail is, from its headers, the
  mailbox's own labels and its sender, never its body (`internal/mailclass`):
  `{"kind", "bulk", "automated", "list", "important", "labels", "reasons",
  "thread"}`. `thread` is the Message-ID the thread started with (the first
  of References, else In-Reply-To, else the mail's own), the same in every
  mailbox; `GET /mail/thread?event=<id>` lists the thread across mailboxes.
  `kind` is `person`, `notification` (a system: alerts, receipts, bookings,
  signing requests), `newsletter`, `promotion`, `social`, `spam` or `self`.
  `bulk` is true for newsletters, promotions, social digests and spam: their
  attachments are not fetched and only the first 2,000 characters of their
  text are kept. `important` is the mailbox's own mark (Gmail IMPORTANT, Lark
  Mail's smart inbox). A watcher such as `.mail.bulk` → `drop` keeps a bot
  out of bulk mail.

### Versions, dry runs, rollback

| call | does |
|---|---|
| `GET /watchers` | the subscriber's watchers in evaluation order (`?all=true` with deleted ones) |
| `PUT /watchers/<name>[?expect_version=N&note=…]` | a new version; 409 when `expect_version` is not current |
| `DELETE /watchers/<name>` | a deletion, itself a version |
| `GET /watchers/<name>/versions` | every version |
| `POST /watchers/<name>/rollback?to=N` | version N again, as a new version |
| `POST /watchers/<name>/dry-run?since=7d` | body: a draft spec; replays the scoped feed through the live set with the draft in place |
| `POST /watchers/dry-run?since=7d` | body: `{"watchers": {name: spec or {"deleted": true}}, "models": {…}, "replace": false}` |

`ids=<id>,<id>,…` (at most 200) replays only those events instead of the
feed since a time: no scan, so it is quick, and with `model_calls` the judge
runs only for them (the per-minute budget applies). Ids not in the
subscriber's scope come back in `missing`.

A dry run records nothing. It returns counts per outcome and per watcher,
samples, and the events it would decide differently from the live engine
(`changed`). Models are not run unless `model_calls=N` (at most 50, counted
against the budget); their decisions are `pending_model`.

## Decision models

```json
{
  "instructions": "Does this need YC's assistant to act or reply today?",
  "criteria": {"true": "…", "false": "…"},
  "threshold": 0.7, "above": "wake", "below": "digest",
  "recipe": {"actor": true, "chat_history": 5, "chat_relevance": true,
             "bot_context": true, "files": ["work/priorities.md"]}
}
```

`PUT /models/<name>` and the same version calls as watchers. A watcher uses a
model with `"action": "decide:<name>"`; a subscriber can also ask one directly,
`POST /decide/<name> {"event_id": …}` (the event must be in its scope).

- **The broker holds the judge's key** (TypeSafe's Jev, `-jev-key-file`). A
  subscriber never sees it.
- **The context recipe is read within the subscriber's scope**: `actor` (how
  often the sender wrote in chats in scope in 90 days, and how often the
  account owner wrote there), `chat_history` (the last n messages of the chat,
  in scope), `chat_relevance` (the subscriber's decisions in the chat in 30 days
  and how many it marked useful), `bot_context` (the note the subscriber
  publishes, `PUT /subscribers/me/context {"text"}`), and `files` from
  `-watch-context-dir`, only those the subscriber's `context_files` patterns
  admit (links are resolved and checked too).
- **Budgets per subscriber** (subscribers file, `"budget": {"calls_per_minute",
  "calls_per_day", "usd_per_day"}`; default 10, 500, $1). When a budget is
  spent the decision becomes a digest with the reason. It is never dropped.
  A call is counted at the input tokens the judge reports, at
  `-jev-usd-per-mtok` (default $0.042 per million; output is free), or at
  `-jev-cost-per-call` (default $0.00005) when it reports none; that estimate
  is also what a call is checked against the daily dollars with before it runs.
  A call that fails without an answer is not counted. Usage recorded before
  calls were counted at their tokens is counted again at the estimate for the
  day the daemon first starts with this, so old charges do not stop it.

## Outcomes, delivery, audit

Every decision is a row: event, account, chat, watcher and version, model and
version, outcome, reason, probability, cost, latency.

| call | does |
|---|---|
| `GET /watch/outcomes?cursor=<name>&outcome=wake,digest&wait=30` | decisions after the cursor (a new cursor starts at the newest; `start=earliest`); `watcher=` and `exclude_watcher=` split delivery between readers |
| `POST /watch/outcomes/ack {"cursor","id"}` | stores the reader's position |
| `POST /watch/outcomes/<id>/feedback {"useful": true}` | feeds `chat_relevance` |
| `GET /watch/audit` | every change to watchers, models, the context note, and every replay |
| `GET /watch/status` | the engine's position, dead letters, today's budget use |

An event is decided once per subscriber, whichever account in scope saw it
first. The engine starts a new subscriber at the feed head.

## Dead letters

A judge failure is retried with backoff (3 attempts). After that the event is
filed in the dead-letter queue and still goes to the digest with the reason.
`GET /watch/dlq` lists them; `POST /watch/dlq/replay {"ids": [..]}` or
`{"all": true}` decides them again with today's watchers and records the
outcome as a replay.

## Who can do what

- A subscriber credential reaches these endpoints for **its own** watchers,
  models, outcomes and note only; a `subscriber` parameter is ignored.
- The administrator acts for a named subscriber (`?subscriber=<name>`); each
  change is audited under `admin`.
- The read credential can read them (`?subscriber=`) and change nothing.

## Feed retention

Feed rows are kept 400 days, then pruned (the archive's events are kept);
decisions share that retention. A reader whose position is older than the
oldest kept row gets `"gap": true` and the oldest kept `seq`.

---
name: verify-event-feed
description: Formally verify Switchboard's event feed (GET /feed, POST /feed/ack, named cursors, sightings, scopes) with a TLA+ model checked by TLC and a randomized test of the real store. Use before merging a change to internal/store/feed.go, the feed parts of internal/store/store.go (Append, commitSighting, requeueFirst, upgradePlaceholder), internal/store/scope.go or internal/api/feed.go, or when asked whether the feed can lose, leak or reorder events.
---

# Verify the event feed

The feed's promises, each a harm if broken:

| Rule (plain words) | Harm when broken | Checked by |
|---|---|---|
| A subscriber that acknowledges what it processed never skips a row its scope admits, across crashes and restarts, including a placeholder upgraded under its old id. | A bot never sees a mail, comment or message: silent loss. | `verify/tla/Feed.tla` NoLoss; `TestFeedPropertyNoLossNoLeakUnderConcurrentWrites` |
| A subscriber never receives a row outside its credential's scope. | One person's or bot's events reach another. | `verify/tla/Feed.tla` ScopeKept; the same Go test (real SQL, random scopes) |
| The stored cursor never moves back (except an explicit replay). | Events are delivered again (duplicates, not loss). | `verify/tla/Feed.tla` CursorMonotonic; `TestFeedCursorsAndNotify`, `TestFeed` (API) |

## When a change touches this

Run the checks when a diff touches the files in the coverage table, the `event_feed` or `feed_cursors` schema, or how a subscriber is told to acknowledge (docs/SUBSCRIBERS.md).

## Run

```sh
go test ./internal/store -run TestFeedProperty -count=1   # under a minute; FEED_SEED=<seed> reproduces a failure
verify/run.sh                                            # about 2 minutes; one TLC run per rule
verify/run.sh Feed                                       # the code config only
```

`verify/run.sh` needs Java 11 or later (`JAVA`, else `java` on PATH) and fetches TLC 1.7.4 once (sha256-checked, `verify/tlc.sh`; `TLA2TOOLS` points at an existing jar). It checks each line of `verify/expected.txt` (`<config> <rule> <holds|breaks>`) and exits non-zero when any result differs; a rule that breaks leaves TLC's trace in `verify/out/`. CI runs both (`.github/workflows/ci.yml`, jobs `go` and `verify`).

Read every TLC result with the pstack `/statechart` skill: it shows each invariant violation as its shortest path in plain words and, when the rules hold, draws how the feed moves between states. Give it `verify/tla/Feed.tla` and the config.

## Reading a failure

- **The Go property test fails**: the real store lost, reordered or leaked a row for the printed seed and scope. That is a bug unless the test's oracle (rows read straight from `event_feed`, filtered by `Scope.Allows`) no longer matches the intended scope rules.
- **A `holds` rule now breaks**: replay the trace against the code, one action per step (each action's comment names its function). A step the code cannot take is a modelling error: fix the model to match the code, never by weakening the rule.
- **A `-broken-` config no longer breaks**: the model lost the ability to catch that break. Fix the model.
- **An intended change** (for example a new way rows are written): change the matching action, keep the rules, rerun, and update `expected.txt` with the reason.

## Coverage

| Model action | Code |
|---|---|
| `Ingest`, `Sight` | `internal/store/store.go` `Append`, `commitSighting`; `internal/store/feed.go` `recordSighting` (one write transaction; single writer connection, `SetMaxOpenConns(1)`) |
| `Requeue` | `store.go` `upgradePlaceholder` + `feed.go` `requeueFirst` (DELETE then INSERT in one transaction) |
| `SeqIn` | `event_feed.seq INTEGER PRIMARY KEY AUTOINCREMENT` (`feedSchema`) |
| `Read`, `ReadHead`, `PageOf` | `feed.go` `Feed` (one read transaction: head, then rows `after < seq <= head` in scope, `LIMIT`; `Next`) and `scope.go` `accountSQL`/`chatSQL` |
| `SendAck`, `ApplyAck` | `internal/api/feed.go` `handleFeedAck` -> `SetFeedCursor` (an upsert up to the head that only moves forward: `ForwardOnly`; `replay` moves back on purpose, which no modelled subscriber sends) |
| `Process`, `Crash` | a subscriber that records before it acknowledges, as pi-telegram-plugins `packages/inbox` `pollFeed` does |

**Synced at the commit that made acknowledgements forward-only (CursorMonotonic fixed).** After a change to the covered code, confirm the model still describes it, then move this commit forward. Do not move it without that check.

Bounds: 2 events, 2 accounts (scope: 1), page size 1, seq up to 4, 1 subscriber crash, at most 2 acknowledgements in flight. Not covered: the long poll's wake-up (a missed wake only delays a read), purge, several subscribers sharing one cursor name, and the subscriber's own deduplication.

## Finding (fixed)

**CursorMonotonic**: the stored cursor could move back. `SetFeedCursor` accepted any seq up to the head, so a late
acknowledgement could land after a newer one: the subscriber acknowledges seq 1 and the request times out at the
client; it reads on, processes up to seq 2 and acknowledges 2; then the delayed acknowledgement of 1 lands and the
cursor is back at 1, so seq 2 is delivered again. Nothing was lost (NoLoss held). Now an older acknowledgement is
ignored (answered `"stale": true`) and moving back needs `"replay": true`. `Feed-broken-backack` keeps the old upsert:
it must break CursorMonotonic and still hold NoLoss (delivery stays at least once either way).

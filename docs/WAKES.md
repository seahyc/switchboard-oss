# Wakes: handing work to an agent

An agent's runtime (a chat bot, an assistant) does more than answer people. Other
programs hand it work: a job finished, a task changed, a reminder came due, a
second agent asks it something, a program wants a message sent from the agent's
account so the agent knows it went out. A **wake** is one such piece of work,
and Switchboard keeps them in order for the runtime to pull.

- **Authenticated producers.** A program posts with its own subscriber
  credential, and only to the targets its `wake_to` lists. Switchboard records
  the producer from the credential, so a runtime always knows which program
  handed it the work. Nothing a wake says about who wrote it is taken on trust.
- **Durable, in order, at least once.** Each wake gets a `seq`. The runtime
  reads from its cursor, acts, and acknowledges. A crash before the
  acknowledgement delivers the wake again; the runtime makes acting idempotent
  (by the wake's `id`).
- **Kept apart from the archive.** Wakes are not archive events: readers,
  watchers, search and enrichment never see them, and a wake can never wake an
  agent through a watcher.
- **The runtime decides what a wake may do.** Switchboard does not interpret
  the body beyond its `id`. Whether a wake runs as an attended turn of a person,
  for example, is for the runtime to prove (a seal it made itself), not for the
  producer to claim.

## Credentials

In the subscribers file ([SUBSCRIBERS.md](SUBSCRIBERS.md)):

```json
{"name": "assistant-runtime", "token_sha256": "…", "scope": {"accounts": []}, "wake_target": "assistant"},
{"name": "job-runner", "token_sha256": "…", "scope": {"accounts": []}, "wake_to": ["assistant"]}
```

`wake_target` makes a credential the runtime of that target (one per target).
`wake_to` lists the targets a credential may post to. A credential that only
acts reads nothing from the archive.

## Endpoints

| call | who | what |
|---|---|---|
| `POST /wakes/<target>` | a producer (`wake_to`) | Body: a JSON object with `id` (1-128 of `[A-Za-z0-9_.:-]`), up to 256 KB. Answer: `{seq, id, target}`. The same `id` may be posted again (a retry); every post is delivered. |
| `GET /wakes?cursor=main&wait=<s>` | the runtime (`wake_target`) | `{wakes: [{seq, id, target, producer, at, event}], next, head}`, oldest first, up to 100. A runtime that never acknowledged starts at the beginning. `wait` long-polls up to 30 s. `after=<seq>` reads from a position instead. |
| `POST /wakes/ack` | the runtime | `{seq, replay?}`: what it processed. Forward only unless `replay`. Acknowledged wakes lose any `origin.seal` and `outlet.seal`. |
| `POST /wakes/result` | the runtime | `{seq, result}`: what came of a wake (a JSON object up to 16 KB), once. |
| `GET /wakes/result?target=<t>&id=<id>` | the producer of that id | `{seq, state: "pending"\|"done", result?}` for its latest wake with that id. |
| `GET /wakes/status` | administrator, readers | Per target: `head`, `cursor`, `waiting`, `behind_seconds`. |

The administrator credential may do all of these (`target=<t>` on the
runtime's calls).

Wakes are kept for 30 days.

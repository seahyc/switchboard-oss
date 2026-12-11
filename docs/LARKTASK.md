# Lark Tasks

The `larktask` connector archives Lark Tasks as events, so an agent can follow and act on tasks the same way it follows
chats: through `/feed`, `/read` and `/search`, with the same scopes.

```sh
switchboardd -lark-config ~/.lark-config \
  -larktask-tasklists <tasklist guid>[,<tasklist guid>...] \
  -larktask-my-tasks
```

- **Account**: the Lark user of `-lark-config`, as `larktask:<open_id>`. It shares that connector's user session; nothing
  else signs in.
- **Sources**: every open task in the named tasklists, and with `-larktask-my-tasks` every open task assigned to the user,
  including tasks colleagues assign.
- **Chats**: a task is a chat, `larktask:<task guid>`, of type `task`, named after the task's title.
- **Events**:

  | id | kind | what |
  |---|---|---|
  | `larktask:task:<guid>:<updated_at ms>` | `system` | A new version of the task. `text` is a readable line ("Task updated: Ship v2 (Status: Open → Stop; due: none → 2026-12-12)"). `raw.change` is `created`, `updated`, `completed` or `reopened`; `raw.changes` lists `{field, from, to}`; `raw.fields` is the whole current version (custom fields as `custom:<name>`, single and multi select options by name); `raw.task` is the task as Lark returned it. |
  | `larktask:task:<guid>:deleted` | `system` | The task was deleted, or the user can no longer see it. |
  | `larktask:comment:<comment id>` | `text` | A comment, from its author (`sender.is_self` for the user's own). A reply has `reply_to`. A changed comment is an edit of it. |

- **Who changed a task**: Lark does not say. A creation is the creator's (`sender`); any other version has no sender and
  `raw.actor` is `unknown`. In a tasklist only one person can edit, the change is theirs.
- The ids are Lark's own, which are global: two accounts that see the same task store it once, each with its own sighting.
- Read-only: Switchboard does not write to tasks. A program that does (a task controller) holds its own narrow login.

## Polling and cost

Lark offers no change feed this token can read, and a tasklist listing has neither custom fields nor an update time. Each
tick (`-larktask-poll-interval`, default 20 s) lists the sources: one call per tasklist and one for the user's tasks (100
tasks a page). A task is then read in full, and its comments listed, when:

- it is new, its listing changed, or it left the listings (completed, deleted or moved: read once);
- it is hot: it changed or got a comment in the last 30 minutes (every tick);
- otherwise every `-larktask-warm-interval` (default 2 minutes) while it is open. Comments do not change a task's
  update time, so this is also how a comment on a quiet task is found.

The listing of the user's own tasks carries the update time, so those tasks are read only when it changes. At most 25
reads a tick; changed tasks go first. With 10 open tasks in a list, about 6 calls a minute when quiet, plus 6 a minute for
each hot task. Errors back off exponentially up to 10 minutes.

The first listing of each source is remembered without emitting anything; later tasks and comments are emitted as they
appear. `POST /backfill` with a task chat (or none, for all known tasks) emits each task's current version and its
comments. State is in `-larktask-state` (default `~/.switchboard/larktask-state.json`, mode 0600).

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

A tasklist listing has neither custom fields nor an update time, and a comment does not change a task's update time.
Each tick (`-larktask-poll-interval`, default 20 s):

- asks Lark which tasks related to the user changed since a cursor (`task_v2/list_related_task`, ordered by update time;
  one call when quiet) and reads those in the sources in full (custom fields such as a status are only in the full task);
- lists each open task's comments (`-larktask-comment-interval`, default every tick), so a comment on any open task is
  seen within one tick.

Every `-larktask-list-interval` (default 2 minutes) it also lists the sources (one call per tasklist and one for the
user's tasks), to see tasks that were deleted or moved out of a tasklist (Lark keeps no change for those). Each open task
is read in full every `-larktask-warm-interval` (default 30 minutes) as a safety net. At most 80 reads a tick; changed
tasks go first. Errors back off exponentially up to 10 minutes.

Cost: about 3 + 3 × (open tasks) calls a minute when quiet (comments dominate), plus one read per change. The connector
logs `larktask: lark calls` with the measured rate every 10 minutes.

The first listing of each source is remembered without emitting anything; later tasks and comments are emitted as they
appear. `POST /backfill` with a task chat (or none, for all known tasks) emits each task's current version and its
comments. State is in `-larktask-state` (default `~/.switchboard/larktask-state.json`, mode 0600).

## Task agents

With `-larktask-agent`, the Lark app's bot is also a task agent: Lark Tasks shows it as an agent people can give tasks
to, and a task whose assignee is the app ("Owned by Agent") is work for its bot.

- Such tasks are archived wherever they live, found through the user's own task feed (the user creates them or follows
  them), so a task given to the bot is seen within a poll even when no event arrives. The task's `assignees` field
  lists the app id, and `agent_status` and `agent_progress` carry what the agent shows on it.
- The app's connection receives Lark's `task.task.update_user_access_v2` events for them (created, commented, started
  or stopped from the task). Each is archived as a `larktask` event with `raw.type` `"agent"` and the event in
  `raw.agent`, and the task is read at once. Lark gives an event to one of an app's connections: if another program
  holds a connection for the same app, it takes some events, and the poll still sees the change.
- The bot answers on the task as itself through `POST /accounts/<bot>/task` (a credential whose `send_as` names the
  bot account): comments, the agent status, the step log, and an execution's state. A task not assigned to the app, or made by someone off the bot allow list, is refused.
- Who sees these tasks is Lark's rule: the app owns the agent's list ("Owned by Agent"), the person who gave the task
  follows it, and anyone added to the task sees it.

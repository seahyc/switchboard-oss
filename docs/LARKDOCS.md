# Lark documents and Bases (`-lark-docs`)

The Lark app's bot follows documents and Bases the way a person does: someone
shares the file with it, and from then on it hears what happens there. Each
change arrives as an event in the archive, where watchers decide what deserves
the bot's attention (docs/WATCHERS.md).

## How the bot comes to follow a file

- **Shared with the bot.** When someone adds the bot to a document or Base with
  notification on (the default in Lark's share dialog), Lark sends the bot a
  direct message with the file's link (`?from=auth_notice`). Any Lark document,
  Base, sheet or wiki link in a message addressed to the bot works the same way.
- **Mentioned in a comment.** A comment that mentions the bot
  (`drive.notice.comment_add_v1`) is archived and makes the bot follow that file.
- Following is Lark's per-file subscription (`POST /open-apis/drive/v1/files/<token>/subscribe`),
  made as the app. **Lark lets the app subscribe only where it can manage the
  file** ("Can manage", code 1069603 otherwise); the connector then subscribes
  with its user's token, which works where that user can. Either way the events
  come to the app.
- Following or failing to follow is itself an event (kind `follow`), so the bot
  knows to ask for "Can manage" access instead of waiting for nothing.
- Subscriptions are renewed daily; the followed files are kept in
  `-lark-docs-state` (private).

## Events

Enable these in the app's developer console (Events and callbacks, persistent
connection), then publish a version:

| Lark event | kind | what the event carries |
|---|---|---|
| `drive.file.bitable_record_changed_v1` | `record_changed` | one event per record: changed fields by name with old and new values (select options by name), the record's current fields, its link |
| `drive.file.bitable_field_changed_v1` | `field_changed` | fields added, renamed, deleted |
| `drive.file.edit_v1` | `edited` | who edited |
| `drive.file.title_updated_v1` | `title_changed` | the new title |
| `drive.file.permission_member_added_v1` | `member_added` | who was added |
| `drive.notice.comment_add_v1` | `comment` | the comment's text, its quote, whether it mentions the bot; on a Base record, its `table_id`, `record_id` and a record link |

People in a comment's text, and the operator of every event, are named, not
shown as open_ids; a mention of the bot reads as the app's name (`bot/v3/info`),
since contacts do not know apps.

A file is a chat `larkdocs:<file token>` (chat type `doc`); the account is
`larkdocs:<app id>`. Changes the bot itself makes are `is_self`.

A watcher for "a work item moved to Done" (a status change into Done, not any
edit of a card already there):

```json
{
  "source": "larkdocs",
  "match": ".kind == \"record_changed\" and (.raw.changes // [] | any(.field == \"Status\" and .to == \"Done\" and .from != \"Done\")) and (.actor.is_self | not)",
  "transform": "{subject, link, record: .raw.record_id, table: .raw.table_id, file: .raw.file_token, fields: .raw.fields, by: .actor.name}",
  "action": "wake"
}
```

## Comment threads

Lark sends the app a comment only when it mentions the bot. A thread that a
session posted in, or holds, is also read from Lark about once a minute
(`comments/batch_query`), so replies that do not mention the bot arrive too
(docs/CONVERSATIONS.md). Each reply, the first included, is
`larkdocs:reply:<file token>:<reply id>`, whether it came as an event or was
read. Its `reply_to` is the thread, `larkdocs:comment:<file token>:<comment id>`,
and its `thread_id` is the comment id.

## Read-only

The connector never writes. A bot that comments on a record or fills in fields
does it with its own narrow tool, as the app.

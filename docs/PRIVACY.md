# Privacy and data lifecycle

Switchboard stores raw platform payloads and derived records in local state. Raw payload storage is append-only in the current design. Platform-side deletion does not erase every copy already captured by Switchboard, backups, exports, or derived indexes.

By default this data stays on the machine: the daemon talks only to the platforms you connect. Each [optional integration](INTEGRATIONS.md) that you switch on copies some of it elsewhere (a gbrain store, a Honcho server, an ollama server, or the endpoint you name for the `comprehend` smart pass). Check where each one runs before you enable it.

Keep the state directory and backups access-controlled. Avoid exporting real message content into issues, logs, or test fixtures. Connector credentials and sessions are sensitive and should be revoked at their source when no longer needed.

Stop the daemon before running the offline local purge command. The database
writer lock prevents maintenance from opening a running daemon's database:

```sh
switchboard purge-chat --db ~/.switchboard/switchboard.db \
  --chat-id 'slack:T123:C123' --confirm 'slack:T123:C123' \
  --media-root ~/.switchboard/media
```

Use the actual database and media paths from your configuration. `--media-root`
is required if the chat has stored media. The command removes that chat's event
history, message/search rows, cursors, and media references. It deletes blobs
only when no other chat references them, compacts the database, and records a
capture block so subsequent history or live messages cannot reintroduce the
chat. Repeating the exact chat ID is required before any deletion.

To remove one message instead, such as a password someone pasted, leave the
daemon running and use its id:

```sh
switchboard erase-message --admin --id 'slack:T123:C123:1700000000.000100'
switchboard erase-message --admin --id 'slack:T123:C123:1700000000.000100' --apply
```

The first command only counts the copies. With `--apply` the text and raw
payload become `[erased]` in the message, its log event, its edits and
revisions, both search indexes and the chat preview. The message keeps its
sender, time and place in the chat, and a later backfill does not bring the
text back. Attachments, and other messages that quote it, are not touched.
Lower-case fragments can stay inside the search index files, no longer
searchable, until SQLite merges them.

This is logical erasure of Switchboard's local archive. Copies already exported
to gbrain, Honcho, another agent, a backup, or platform storage need separate
removal. It is not a guarantee of forensic erasure on the underlying filesystem.
Previously discarded edit/delete events cannot be recovered by this upgrade.

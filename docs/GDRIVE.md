# Google Drive comments

The `gdrive` connector archives the comment threads on Google Drive files that one or more Google accounts can see:
Docs, Sheets, Slides, drawings and PDFs. It only reads. It cannot reply, resolve or react.

## How Drive maps to chats

| Drive | Switchboard |
| --- | --- |
| a file, seen by one account | a chat: `gdrive:<account>:<fileId>` (the chat title is the file name) |
| a comment thread | a thread: its first message is `gdrive:<account>:<fileId>:<commentId>` |
| a reply | a message `gdrive:<account>:<fileId>:<commentId>:<replyId>`, with `reply_to` and `thread_id` set to the first message |
| an edited comment or reply | an edit of that message |
| a deleted one | a delete of that message |
| resolving or reopening a thread | a `system` message ("resolved the thread") |
| `@address` or `+address` in the text | the message's mentions |

Every event carries the account that saw it (`account_id` `gdrive:<address>`). Two connected accounts on the same file
give two chats, so each account's view stays separate.

The raw payload has the file id, name and MIME type, the comment and reply ids, the text the comment is anchored to
(`quoted`), its anchor, whether the thread is resolved, and a link that opens the file at the thread.

## Who wrote a comment

Drive gives a comment's author as a display name only, and its owner chooses it: anyone can call themselves anything.
So the connector asks the Drive Activity API, which records each comment and reply with the Google account that added
it (`people/<id>`, set by Google from the signed-in account). It works on files the account owns and on files shared
with it. The lookup matches the post's own id (Activity's `legacyCommentId`), never a name.

| Sender | `sender.platform_user_id` | `sender.email` | raw `author_verified` |
| --- | --- | --- | --- |
| the connected account's own post (Drive's `author.me`) | the account's address | the account's address | true |
| an Activity record names the account | `people/<id>` | empty | true, `author_id` = `people/<id>` |
| no record (yet), several conflicting ones, or an anonymous or deleted account | `name:<display name>` | empty | false |

A new post by someone else waits up to 30 seconds for Google's record, which can lag the comment by a few seconds,
and is then stored with the sender it has. An unverified post is looked up again, at most once a minute, for 30
minutes; a late match is sent as an edit of the stored message carrying the verified sender, and the store replaces
the `name:` placeholder with it (a known sender is never replaced by an edit). A lookup error leaves posts unverified
and polling goes on.

A `people/<id>` is the same across files and accounts, so a person's comments link to one identity in the people
graph. Google does not tell the address behind it: link it to the person's other identities with a merge
(`POST /people/merge`). The one address on the file's sharing list with the author's display name is kept as
`author_email_guess` in the raw payload: a hint, never the sender. Consumers that act on who wrote a comment should
require `author_verified` (or a `people/` sender id) and map account ids to people in their own configuration.

## How it finds comments

Adding a comment does not show in Drive's changes feed, and the Drive Activity API answers about one file (or folder)
at a time, not everything an account can see, so the connector keeps a watch set for each account and polls the comments of the files in it:

- On the first run it stores a changes cursor and watches the files modified in the last 14 days (at most 200). The
  comments already on a file when it is first watched are remembered, not emitted; use backfill for history.
- The changes feed (polled with each tick) adds a file when it is edited or shared with the account. Comments made up
  to five minutes before that change are emitted, so an @mention that prompted a share is not lost.
- A file active in the last two hours is polled every tick (`-gdrive-poll-interval`, default 10 seconds), one active
  in the last 14 days every two minutes, and a quieter one is dropped until it changes again. Files listed in
  `-gdrive-files` are always polled.
- Each poll asks only for threads changed since the previous one (with two minutes of overlap); every ten minutes a
  file is listed in full.
- The cursor, the watch set and what has been emitted are kept in `-gdrive-state` (mode 0600), so a restart replays
  nothing. A cursor Drive no longer accepts is replaced, and every watched file is listed in full once.
- Quota and server errors back off per account, from the poll interval up to five minutes. A revoked grant is
  retried every ten minutes and logged as an error.

## Credentials

`-gdrive-credentials-file` is a private file (mode 0600) in one of two forms:

- a JSON list of account records, the same format as the Gmail connector's credentials file:
  `[{"email": "...", "refresh_token": "...", "client_id": "...", "client_secret": "...", "token_uri": "https://oauth2.googleapis.com/token", "scopes": ["https://www.googleapis.com/auth/drive.readonly"]}]`
- one `authorized_user` file as Google's tools write it, with an `email` field.

The grant needs `https://www.googleapis.com/auth/drive.readonly` (or `.../auth/drive`). `drive.file` is not enough:
it covers only files the app created. Verifying authors also needs `https://www.googleapis.com/auth/drive.activity.readonly`
(or `.../auth/drive.activity`); without it every sender stays unverified and a warning is logged every ten minutes. Only accounts named in `-gdrive-accounts` are used.

```sh
switchboardd ... \
  -gdrive \
  -gdrive-credentials-file "$HOME/.switchboard/gdrive-credentials.json" \
  -gdrive-accounts you@example.com
```

Each option can also be set as `SWITCHBOARD_<OPTION>`, e.g. `SWITCHBOARD_GDRIVE_ACCOUNTS`.

## Quota

A hot file costs one `comments.list` call a tick, and each account one `changes.list` call. With the defaults, 20 hot
files and one account make about 130 calls a minute, well inside Drive's per-user quota.

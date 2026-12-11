# Gmail credential file

The Gmail connector can read OAuth credentials from either the existing
`keyrings.alt` keyring or a JSON file supplied with `-gmail-credentials-file`.
When the JSON file is selected, also pass `-gmail-accounts` with the exact
mailbox addresses to enable. The connector rejects an empty allow-list and
ignores records for accounts outside it. Without `-gmail-credentials-file`,
the existing keyring configuration remains in use.

Create the OAuth credentials through a Google OAuth flow you have approved for
the account. The file must contain one JSON array of records. Keep refresh
tokens and client secrets private; create the file with mode `0600` and store it
in a directory readable only by the service account.

```json
[
  {
    "email": "mailbox@example.com",
    "refresh_token": "REDACTED_REFRESH_TOKEN",
    "client_id": "REDACTED_OAUTH_CLIENT_ID",
    "client_secret": "REDACTED_OAUTH_CLIENT_SECRET",
    "scopes": [
      "https://www.googleapis.com/auth/gmail.readonly"
    ]
  }
]
```

Each record needs a non-empty `email`, `refresh_token`, `client_id`,
`client_secret`, and at least one Gmail scope. `token_uri` is optional and
defaults to `https://oauth2.googleapis.com/token`. If supplied, it must be
`https://oauth2.googleapis.com/token` or
`https://accounts.google.com/o/oauth2/token`; other hosts and URL variations
are rejected. `expiry` is accepted for compatibility with Google credential
exports. The connector refreshes access tokens in memory and does not log token
or secret values.

For mailbox reading, request only
`https://www.googleapis.com/auth/gmail.readonly`. Limit `-gmail-accounts` to the
specific accounts whose access the user approved. Creating or importing this
file does not perform OAuth consent or contact Google's token endpoint; the
connector contacts the approved Google token endpoint when it starts using an
account.

## Volume

- **Past mail** is read in the background as backfill, so it never wakes a
  bot: each mailbox's last 30 days first, newest first, then older mail a
  30-day window at a time, one message every `-mail-history-pace` (2s), back
  to `-mail-history-days` (365). Where it got to is kept in the state file;
  a restart goes on from there.
- **Stored compactly.** The raw payload keeps the ids, labels, snippet, the
  headers rules and the mail classifier use (sender, recipients, threading,
  list and campaign headers) and the part tree without bodies. The text is in
  the event; the full message is one API call away. Bulk mail (promotions,
  newsletters, social, spam) keeps its first 2,000 characters.
- **Attachments** of a person's mail or a notification are fetched
  (`users.messages.attachments.get`, read-only) and extracted after the last
  week of chat attachments; bulk mail's are not fetched.
- **Calls** are counted: `GET /connectors/<instance>/health` reports
  `api_calls` (last minute, hour, day and the busiest minute of the last
  hour), to keep inside Gmail's per-user quota.
- **The same mail in two mailboxes** (Gmail and Lark Mail, or two Gmail
  accounts) is one event, keyed on its Message-ID, with a sighting per mailbox.
  A copy under another Message-ID (an auto-forward that rewrote it, a mail
  without one) joins the same event when its content matches exactly:
  sender, recipients, subject, the minute it was sent (a minute either side)
  and the body without quoted history or signature, compared as letters and
  digits only (`mailclass.Fingerprints`). Exact means two alerts that differ
  in a site, an amount or a link stay two events. Only a Message-ID seen for
  the first time can join another event, so re-reading a mailbox never
  orphans a stored one.
- **The same attachment** in two mails is read once: extraction reuses an
  earlier result for the same content hash.
- **Threads** read across mailboxes by the Message-ID they started with
  (`.mail.thread`, `GET /mail/thread?event=<id>`).

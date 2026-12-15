# Security

Switchboard handles private message content and account credentials. Keep the API bound to loopback, protect the state directory and token files, and do not expose the daemon directly to an untrusted network. Review connector permissions and platform terms before use.

## What the defaults protect

- The API listens only on a loopback address and rejects requests that carry a browser `Origin` header or a non-loopback `Host`.
- Every request except `/healthz` needs a bearer credential, compared in constant time. The read token can search and read the archive. Only the administrator token can log connectors in, change the people graph, start a backfill, send, fetch a group invite link, or browse Instagram and X live as your accounts. A subscriber credential acts only as the accounts its `send_as` lists (a bot account, never yours); the bot token and its `/bot/` endpoints were retired.
- `query-sql` runs on a separate SQLite connection opened read-only (`mode=ro`, `query_only`), after a check that allows a single `SELECT`/`WITH` statement without `ATTACH`, `PRAGMA` or `load_extension`. SQLite refuses extension loading.
- Responses are sent with `Cache-Control: no-store`, `nosniff` and a CSP that blocks rendering; media is always a download, whatever type the sender declared.
- An attachment whose declared size is over the per-file ceiling is not downloaded.
- The CLI and the MCP adapter present the read token unless asked for the administrator one, and never fall back to it.
- Sending is refused unless the daemon runs with `-allow-outbound`. It can then be limited to listed recipients and is capped per minute and per day.
- Responses to the read credential have one-time codes (in messages that read like a login or payment code), card numbers and NRIC/FINs replaced, so an agent that is talked into repeating what it reads cannot relay them. The administrator credential sees the archive unchanged; `-read-unredacted` turns the redaction off. A number that follows "Project" is a name and is kept. A subscriber reads its own watchers, models and context unredacted, since it wrote them and edits them in place; its outcomes, dry runs and audit rows are redacted like any other read.
- Secrets are read from private files or the environment. Credential files must have mode `600`.

## What they do not protect

- Any process running as your user can read both token files and the database. The read token is a guard against an agent doing more than you meant, not a boundary against other software on your account.
- The read token can read every stored message, including through `query-sql`. Redaction changes what is returned, not what can be matched: `query-sql`, `grep` and `search` still filter on the stored text, so a reader determined to recover a redacted code can infer it from which queries match.
- The allow list and rate caps bound a mistake. They do not decide whether a message should be sent; an agent with the administrator token should still ask you first.
- Connecting WhatsApp or Telegram with an unofficial client can get the account banned. See the [warning](README.md#warning-your-whatsapp-or-telegram-account-can-be-banned).

## Reporting

Please report suspected vulnerabilities privately through the repository's Security tab when private vulnerability reporting is available. Otherwise contact the maintainers privately; do not file a public issue with exploit details. Include the affected version, impact, and a reproducible description. Do not include real message contents, credentials, or session exports in a report.

Security fixes and releases are subject to the publication gates in [RELEASING.md](docs/RELEASING.md). A passing CI run alone does not establish release readiness.

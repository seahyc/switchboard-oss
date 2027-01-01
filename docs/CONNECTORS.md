# Connectors

The daemon starts with no connectors. Enable only accounts you intend to archive, and keep the corresponding session files, OAuth credentials, and API tokens in private local storage. Connector behavior and setup effort differ; only WhatsApp and Slack have a concise standalone path in this repository.

**Account risk.** The WhatsApp and Telegram connectors log in as you with unofficial client libraries. WhatsApp prohibits this and can permanently ban the number; Telegram limits or bans accounts whose use looks automated. The Meta, Instagram and X connectors use logged-in sessions in ways those services prohibit too. Read the [warning](../README.md#warning-your-whatsapp-or-telegram-account-can-be-banned) before you connect an account you cannot afford to lose. Gmail, Slack, Lark and Lark Mail use official APIs.

Every flag below can also be set in the environment as `SWITCHBOARD_<FLAG>` (see [settings and secrets](SELF_HOSTING.md#settings-and-secrets)).

| Connector | Enable it with | Setup and limits |
| --- | --- | --- |
| WhatsApp | `-whatsapp-db "$HOME/.switchboard/whatsapp.db"` | Unofficial linked-device client; see the account risk above. Pair from the generated QR image. The session is local and persists across restarts. See [Self-hosting](SELF_HOSTING.md) and [WhatsApp Linked devices](https://faq.whatsapp.com/1317564962315842/). |
| Slack | `-slack-token-file PATH -slack-channels ID[,ID...]` | Experimental, read-only polling. Requires a private user OAuth token and explicit channel IDs. See [Slack setup and limits](SLACK.md) and [Slack API scopes](https://docs.slack.dev/reference/scopes/). |
| Telegram | `-telegram-app-id ID -telegram-app-hash-file PATH` | Unofficial user-account client; see the account risk above. Requires an API ID and hash from [Telegram API development tools](https://my.telegram.org/apps). Keep the hash in a private file, or set `SWITCHBOARD_TELEGRAM_APP_HASH` in a private environment file, rather than passing `-telegram-app-hash` on the command line. The login flow asks for phone, code and password as needed; answer with `switchboard auth-submit --admin`, which reads the value from a file or standard input. Set `-telegram-session` to a private absolute path; the default `telegram.session` is relative to the daemon's working directory. Telegram's [API terms](https://core.telegram.org/api/terms) apply. |
| Lark / Feishu | `-lark-config DIR` | Requires a custom app ID and secret, an approved user-access token with the needed messaging/chat permissions, and local `config.yaml` plus `tokens.json` files. See [Lark Open Platform](https://open.larksuite.com/) and the [official Lark CLI](https://github.com/larksuite/cli), whose token format the connector reads. This is an advanced setup; the project does not provide a turnkey app-approval flow. |
| Lark Mail | `-larkmail -larkmail-account you@example.com` (with `-lark-config DIR`), or a `larkmail:` entry in the [accounts file](ACCOUNTS.md#lark-mail) | Read-only polling of the mailbox behind a Lark app's user session, so it needs a token with mail read permission. Each mail thread is a chat. Sending and reacting are unsupported. The accounts-file entry keeps a cursor across restarts. |
| Gmail | `-gmail -gmail-credentials-file PATH -gmail-accounts address@example.com` | Requires OAuth credentials with Gmail read access and an explicit mailbox allowlist. See [Gmail credential file setup](GMAIL.md), [Gmail API OAuth](https://developers.google.com/workspace/gmail/api/auth/web-server), and [Gmail scopes](https://developers.google.com/workspace/gmail/api/auth/scopes). |
| Google Drive comments | `-gdrive -gdrive-credentials-file PATH -gdrive-accounts address@example.com[,...]` | Read-only. Comments and replies on Docs, Sheets, Slides, drawings and PDFs the accounts can see. Needs OAuth credentials with the `drive` or `drive.readonly` scope and an explicit account allow-list. See [Google Drive comments](GDRIVE.md). |
| Lark Tasks | `-lark-config DIR -larktask-tasklists GUID[,...]` and/or `-larktask-my-tasks` | Read-only. Tasks in the named tasklists and the user's own open tasks (including ones colleagues assign): each task is a chat, each new version of it (completion, due date, assignees, custom fields such as a status) a system message with what changed, each comment a message. Shares the Lark connector's user session; needs the `task:task:read`, `task:tasklist:read` and `task:custom_field:read` scopes and comment read access. See [Lark Tasks](LARKTASK.md). |
| OpenEnvelope | `-openenvelope-url URL -openenvelope-token-file PATH` | Read-only. An [OpenEnvelope](https://github.com/seahyc/open-envelope) server's change feed (`/api/agent/events`): arrivals, departures and sampled points from the owner's phone location, and answers to questions assistants asked on the phone. Two chats of type `context`, `openenvelope:<member>:location` and `openenvelope:<member>:phone`. The token needs only the `events` scope (OpenEnvelope README, "Read-only access for assistants"). The cursor is kept in `-openenvelope-state`; Backfill re-reads the server's feed. |
| Granola | `-granola-key-file PATH` `-granola-owner EMAIL` | Read-only. Meeting notes through Granola's public API, with a personal API key created in the Granola app (Connect > Personal API keys; its plan must allow API access). Each meeting is a chat of type `meeting`, `granola:<note id>`: one message with the summary (title, time, attendees, link, AI summary, the owner's own notes) and one per speaker turn of the transcript. The account is `granola:<-granola-owner>` for every note. The key also lists notes colleagues shared with its owner: only notes the owner owns speak as self; a shared note's summary and its "me" (microphone) turns are the colleague's. Without `-granola-owner` the connector does not start. Notes are polled with `updated_after` from the last change seen, so a meeting recorded while the recording machine was offline arrives once it is summarised; a refetched note's summary, and its turns when the transcript changed, are sent as edits. State in `-granola-state`; the first poll and Backfill reach back `-granola-lookback` (30 days). |
| Instagram / Messenger | `-meta -meta-token-file PATH` | Requires a separately operated Matrix homeserver and mautrix-meta bridge. It is not bundled or configured as a standalone integration. |
| Instagram browser | `-ig-browser -ig-session-file PATH -ig-proxy HOST:PORT -ig-expected-egress IP` | Read-only, experimental session-based browsing. Requires exported session data and a proxy whose egress matches the configured address. No session or proxy is supplied. |
| X browser | `-x-browser -x-session-file PATH -x-proxy HOST:PORT -x-expected-egress IP` | Read-only, experimental session-based browsing. Requires exported session data and a proxy whose egress matches the configured address. No session or proxy is supplied. |
| Text messages (SMS) | `-sms-listen 127.0.0.1:PORT -sms-keys-file PATH` | The phone posts its texts. Read-only, and meant for a daemon of its own. See [Text messages](SMS.md). |

The documented standalone starter is [WhatsApp](SELF_HOSTING.md#connect-whatsapp). Add these exact Slack flags to the same `switchboardd` invocation as the database, API token, and media-root flags:

```sh
~/.local/bin/switchboardd \
  -db "$HOME/.switchboard/switchboard.db" \
  -api-token-file "$HOME/.switchboard/api.token" \
  -qr-dir "$HOME/.switchboard" \
  -media-root "$HOME/.switchboard/media" \
  -slack-token-file "$HOME/.switchboard/slack.token" \
  -slack-channels C12345678 \
  -slack-poll-interval 1m \
  -slack-since 2026-10-01T00:00:00Z
```

Create the Slack user token in a private file with mode `600` before starting the daemon. The channel allowlist is mandatory. Polling can miss deletions and edits outside its recent overlap; history and rate limits depend on the workspace and Slack API. `Send` and `React` are unsupported by this connector. See [the detailed Slack guide](SLACK.md) before installing an app or granting scopes.

Slack attachments are not downloaded by the connector. For agent CLI and PDF retrieval setup, see [Agent setup](AGENT_SETUP.md).

No connector enables outbound behavior by itself. Sending is disabled until the daemon is started with `-allow-outbound`, needs the administrator token, and can be limited to listed recipients and capped per minute and per day; see [sending](SELF_HOSTING.md#sending-is-off-by-default). If a caller can send messages, it must still ask before each send. Slack and Lark Mail cannot send at all.

gbrain, Honcho, the identity matcher, `comprehend` and a model server are separate [optional integrations](INTEGRATIONS.md); none is required for the default archive and CLI flow.

The Meta connector needs a Matrix homeserver and a [mautrix-meta](https://github.com/mautrix/meta) bridge that you run and log in to yourself. This repository does not ship that deployment.

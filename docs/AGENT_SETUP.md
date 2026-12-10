# Agent setup

This guide connects a local agent to a running Switchboard daemon. The agent
gets read-only access unless you decide otherwise.

## Which credential the agent uses

The daemon keeps two credentials in its state directory:

- `~/.switchboard/read.token` can search and read the archive, and nothing else.
- `~/.switchboard/api.token` is the administrator token. It can also log
  connectors in, start backfills, edit the people graph and, when the daemon
  runs with `-allow-outbound`, send messages as you.

The `switchboard` CLI and the `switchboard-mcp` adapter present the read token
unless they are told to use the administrator one. An agent that is handed
only the CLI or the adapter can therefore read your messages but cannot change
or send anything. Give an agent the administrator token only when you want it
to act for you, and read [sending](SELF_HOSTING.md#sending-is-off-by-default)
first.

## Configure the CLI

The standalone installer puts `switchboard` under `~/.local/bin`. Add that
directory to the agent's `PATH`, or use the full path in commands:

```sh
export PATH="$HOME/.local/bin:$PATH"
# Optional. Use host:port with no URL scheme.
export SWITCHBOARD_ADDR="127.0.0.1:8717"
# Optional. Only needed when the read token is not in ~/.switchboard.
export SWITCHBOARD_TOKEN_FILE="/absolute/path/to/read.token"
```

Both token files are created by `switchboardd` when it starts, with mode
`600`. Never put a token value in an agent config, a command line or an
example; point at the file.

Use these read commands to discover and inspect messages:

```sh
switchboard help
switchboard list-chats
switchboard list-chats --platform whatsapp --limit 20
switchboard search --platform whatsapp --limit 10 "project name"
switchboard read --limit 50 --desc "whatsapp:CHAT_ID"
```

Options can come before or after positional arguments. Use `--` before a
search term that starts with a dash. Message commands print a compact shape by
default; add `--full` for complete objects and `--raw` for the platform
payload.

The repository's [`switchboard-read` skill](../skills/switchboard-read/SKILL.md)
teaches an agent these commands.

### Administrative and send commands

Commands that change something need the administrator token. Add `--admin`, or
set `SWITCHBOARD_ADMIN=1` in the environment of an agent you trust with it:

```sh
switchboard auth-status whatsapp --admin
switchboard backfill --chat "whatsapp:CHAT_ID" --since 30d --admin
```

With the read token these commands fail with "administrative credential
required", and the CLI suggests `--admin`. `SWITCHBOARD_ADMIN_TOKEN_FILE`
names the administrator token when it is not `~/.switchboard/api.token`.

Send commands (`send`, `send-media`, `react`, `start-chat`, `tap-button`,
`vote-poll`) need the administrator token and a daemon started with
`-allow-outbound`. They are also subject to the daemon's recipient allow list
and rate caps.

## Retrieve an attachment or PDF

Start the daemon with a media directory, for example
`-media-root "$HOME/.switchboard/media"`. Without `-media-root`, attachment
downloads and local file retrieval are disabled. Automatic downloads are
importance-gated. Use `get-media` with the attachment ID shown in a message's
media metadata to ask the connector to retrieve it on demand:

```sh
switchboard get-media 'whatsapp:EVENT_ID#0'
```

The result includes metadata and a local path. This path is on the same machine
as the daemon. The agent must have access to that filesystem path and use a
local PDF reader or document extraction tool to inspect a PDF. Switchboard
searches message text and metadata; it does not index PDF contents. Cite the
source chat, message timestamp, and attachment name when reporting details from
a file.

Retrieval depends on the connector still being able to fetch the source file.
Platform history, file availability, the media size cap, and cleanup can limit
what remains available. A successful message search does not prove the
attachment bytes are still retrievable. Slack currently does not download file
attachments.

## Optional MCP connection

The release also includes `switchboard-mcp`, a local stdio MCP adapter. A
generic MCP client can launch it with this configuration, replacing the
executable path with the installed path on that machine:

```json
{
  "mcpServers": {
    "switchboard": {
      "command": "/absolute/path/to/switchboard-mcp"
    }
  }
}
```

With no further configuration the adapter talks to `127.0.0.1:8717`, presents
the read token from `~/.switchboard/read.token`, and lists only its search and
read tools. Set `SWITCHBOARD_ADDR` or `SWITCHBOARD_TOKEN_FILE` in the client's
`env` block if your daemon or token is somewhere else.

The adapter asks the daemon what its credential may do and lists tools to
match:

| Credential and daemon | Tools listed |
| --- | --- |
| Read token (the default) | Search, read, people lookup, media retrieval, feeds |
| Administrator token | The above, plus backfill and people-graph changes |
| Administrator token and `-allow-outbound` | The above, plus send, send media, react, start chat, tap button and vote |

To give an agent the administrator token, add `"SWITCHBOARD_ADMIN": "1"` to
the `env` block. The tool list is fixed when the adapter starts, so restart
the MCP client after you change the credential or the daemon's outbound
setting. If the adapter cannot reach the daemon when it starts, it lists the
read tools only.

`get_media` returns a local path, so the agent and daemon must share access to
that filesystem. Run `switchboard-mcp -help` for the environment it reads.

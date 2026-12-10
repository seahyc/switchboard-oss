# Optional integrations

Switchboard captures, stores and serves messages by itself. Everything on this page is extra, and every part of it is off until you configure it. With none of it configured, message text goes nowhere except your own disk.

| Integration | Turn it on with | Where message data goes |
| --- | --- | --- |
| People pages in gbrain | `switchboardd -gbrain PATH` | A gbrain store on the same machine |
| Identity matcher | `switchboardd -enable-matcher` | An ollama server you run |
| Honcho user model | `HONCHO_INGEST_ENABLED=1` | A Honcho server you run |
| `comprehend` brief and commitments | Running the `comprehend` command | An ollama server you run; a second endpoint only if you name one |

## People graph and gbrain

The daemon always keeps a small people graph in its own database: it links the identities one person has across platforms and ranks who you talk to most. `switchboard resolve-person`, `core-network` and `list-proposals` read it, and it needs nothing else installed.

With `-gbrain PATH` the daemon also writes each person as a page in [gbrain](https://github.com/garrytan/gbrain), using the gbrain binary at that path. It keeps one `gbrain serve` process open while it has pages to write and closes it when idle, so other gbrain users are not locked out. `-gbrain-cli` uses one gbrain command per write instead, which is much slower.

Proposed merges of two identities are never applied by themselves. Review them with `switchboard list-proposals` and decide with `switchboard resolve-proposal ID --decision approve|reject --admin`.

`SWITCHBOARD_EXCLUDED_PEOPLE_NAMES` (one display name per line) keeps names such as your own assistant's bot out of the ranking.

## Identity matcher

`-enable-matcher` starts a background worker that asks a local model whether two identities are the same person, and files its answers as proposals for you to review. It never merges anything.

It needs an [ollama](https://ollama.com) server:

- `-ollama-url URL`, or `OLLAMA_URL`, names it. The default is `http://127.0.0.1:11434`.
- `OLLAMA_CONTAINER=name` makes the daemon look up a Docker container's address instead, for an ollama container that is not published on the host.
- `-ollama-model` picks the model (default `qwen2.5:3b-instruct`, small enough for a modest machine).

The worker is slow on purpose: `-match-interval` and `-match-pace-seconds` keep it from competing with message capture.

## Honcho user model

Setting `HONCHO_INGEST_ENABLED=1` in the daemon's environment posts a narrow slice of messages to a [Honcho](https://github.com/plastic-labs/honcho) server: WhatsApp direct messages with the people ranked closest to you, text only.

| Variable | Default | Meaning |
| --- | --- | --- |
| `HONCHO_INGEST_ENABLED` | off | Any value except empty, `0`, `false`, `no` or `off` turns it on |
| `HONCHO_BASE_URL` | `http://127.0.0.1:8000` | The Honcho server; no authentication header is sent |
| `HONCHO_WORKSPACE` | `switchboard` | The workspace to write into; set it to the one your agent already uses |
| `HONCHO_SELF_PEER` | `self` | The peer id that stands for you |

`switchboard honcho-backfill --admin` replays existing history for the same narrow slice.

## comprehend

`comprehend` is a separate command. It opens the message database read-only and never sends anything. The release archives do not include it; build it with `go build ./cmd/comprehend`.

```sh
comprehend waiting       # who is waiting on you, and who has not answered you
comprehend brief         # a morning brief as text (or --json)
comprehend extract       # find commitments in recent messages with a local model
comprehend commitments   # list what extract found
comprehend draft         # suggest replies; they are stored, never sent
comprehend health        # check the database and the model servers
```

`waiting` and `brief` are plain database queries. `extract` and `draft` call a model.

**Local model.** `extract` and `draft` use ollama, found the same way as for the matcher (`--ollama-url`, `OLLAMA_URL`, `OLLAMA_CONTAINER`, then localhost).

**Smart pass (off by default).** A second, stronger model can re-check the messages the local model was unsure about. It is used only when you name both an OpenAI-compatible endpoint and a model:

```sh
export COMPREHEND_SMART_URL=http://127.0.0.1:8080
export COMPREHEND_SMART_MODEL=your-model-name
# Optional bearer key, read from a private file:
export COMPREHEND_SMART_API_KEY_FILE="$HOME/.switchboard/smart.key"
```

The same values can be given as `--smart-url` and `--smart-model`; `--no-smart` skips the pass for one run. There is no built-in endpoint. If you point this at a hosted service, the text of the messages it re-checks is sent to that service.

**Other settings.**

| Variable | Default | Meaning |
| --- | --- | --- |
| `SWITCHBOARD_TZ` | The machine's local zone | IANA zone for the brief's dates and for "by Friday" style due dates |
| `SWITCHBOARD_EXCLUDED_CHAT_IDS` | none | Chat ids to ignore, separated by spaces (a bot's own chat, a test chat) |
| `SWITCHBOARD_EXCLUDED_TEXT_MARKERS` | none | Markers separated by <code>&#124;</code>; a message containing one is ignored (a monitoring probe's tag) |

`--db` and `--cdb` default to `switchboard.db` and `comprehend.db` in `~/.switchboard`. Schedule the commands yourself, for example with a systemd timer; the repository ships no timer for them.

## A send gate for agent harnesses

The CLI has a backstop for harnesses that put their own approval step in front of sends. When `SWITCHBOARD_REQUIRE_SENDGATE` is set in the CLI's environment, the six send commands fail unless `SWITCHBOARD_SENDGATE_APPROVED` is also set, which the harness does only for a send a person approved. It adds to the daemon's `-allow-outbound`, allow list and rate caps; it does not replace them.

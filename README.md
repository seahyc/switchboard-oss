# Switchboard

<img src="assets/switchboard-icon.png" alt="Switchboard: a miniature switchboard with a coral patch cord" width="112" height="112">

Let your agent search your messages and find details in PDFs or attachments shared in group chats months ago.

Ask it:

- "Where's the PDF someone sent about that project?"
- "What deadline was mentioned in the attachment?"
- "Who shared it, and which group was it in?"

Connect the accounts you choose. Switchboard keeps a local archive your agent can search and read, so you can ask a question instead of scrolling through months of chat history.

## Get started

1. Read the account warning below.
2. [Download Switchboard](https://github.com/seahyc/switchboard-oss/releases), or build it from source.
3. [Install it and connect an account](docs/SELF_HOSTING.md).
4. [Give your agent access](docs/AGENT_SETUP.md).

Available history and attachments depend on the connector. See [connector setup and limits](docs/CONNECTORS.md).
With `-extract`, the text inside attachments (PDFs, Office files, images by OCR, voice notes by
transcription) and inside linked Google and Lark documents is searchable too. See [attachment text](docs/EXTRACT.md).

## Warning: your WhatsApp or Telegram account can be banned

Switchboard connects to WhatsApp and Telegram as you, with unofficial client libraries ([whatsmeow](https://github.com/tulir/whatsmeow) and [gotd](https://github.com/gotd/td)). Neither company supports this.

- **WhatsApp** does not allow unofficial clients or automated use of a personal account. It can restrict or permanently ban the phone number, without warning and often without appeal. Linking Switchboard as a device, reading history through it, and above all sending through it all carry this risk.
- **Telegram** allows third-party clients, but it limits or bans accounts whose use looks automated or abusive, and new accounts that log in through the API are flagged more readily. Its [API terms](https://core.telegram.org/api/terms) apply to you.

Nobody can tell you how likely a ban is. To lower the risk, use an account you could afford to lose, keep sending switched off (the default), and never send in bulk. If you cannot afford to lose an account, do not connect it.

The Instagram and X browser connectors and the Meta bridge use your logged-in sessions in ways those services also prohibit, and carry the same kind of risk. Gmail, Slack and Lark use their official APIs with credentials you create.

## Safe by default

- **Local only.** The API listens on `127.0.0.1` and refuses other addresses. Your archive stays on your machine. Switchboard talks to the platforms you connect and to nothing else: no model and no other service, unless you configure one.
- **Agents can read, not send.** The daemon creates two credentials. The CLI and the MCP adapter use the read-only one unless you pass `--admin` or set `SWITCHBOARD_ADMIN=1`.
- **Sending is off.** Send, react and similar actions are refused until you start the daemon with `-allow-outbound`. The MCP adapter does not list its send tools before that.
- **Sending is limited when on.** You can restrict sends to a list of recipients (`-outbound-allow-file`), and sends are capped at 20 a minute and 500 a day unless you change the caps.
- **Secrets stay out of the process list.** Tokens are read from private files or the environment. The daemon warns when one is passed as an argument.

Details are in [self-hosting](docs/SELF_HOSTING.md), [agent setup](docs/AGENT_SETUP.md), [privacy](docs/PRIVACY.md) and [security](SECURITY.md).

## Optional integrations

A people graph in gbrain, a Honcho user model, an identity matcher on a local model, and the `comprehend` brief are all off unless you configure them. See [integrations](docs/INTEGRATIONS.md).

## Development

Building needs Go 1.26 or newer.

```sh
make build   # bin/switchboardd, bin/switchboard, bin/switchboard-mcp
make test
make vet
python3 scripts/privacy-scan.py --tree
```

Tests and examples must use synthetic data only. Read [contributing](CONTRIBUTING.md) before you open a pull request, and [releasing](docs/RELEASING.md) before you tag a release.

## License

Source code is [MIT-licensed](LICENSE). Release binaries include dependencies with their own [license terms](THIRD_PARTY_NOTICES.md); the daemon includes GPLv3 `libsignal`, so redistributing a binary also means following those terms and offering the corresponding source.

# Contributing

Keep changes focused and explain user-visible behavior, data handling, and connector limitations. Do not include real messages, access tokens, session files, personal paths, or production state in commits, tests, screenshots, or logs. The source build requires Go 1.26 or newer.

Before opening a change, run `make test`, `make vet` and the privacy scan:

```sh
python3 scripts/privacy-scan.py --tree
```

## Synthetic data only

Switchboard handles private messages, so everything in this repository must be made up: fixtures, examples, docs and commit messages.

- E-mail addresses use `example.com`, `example.org` or `example.net`.
- Phone numbers use a `555` range such as `+15555550123`.
- Chat, user and message ids are obviously synthetic (`100000001`, `ou_00000000000000000000000000000001`).
- IP addresses come from the documentation ranges (`192.0.2.0/24`, `198.51.100.0/24`, `203.0.113.0/24`).
- People are placeholders such as Alice and Bob, never someone from your own chats.
- Paths use `~` or `/home/user`, never your own home directory.

Never paste a real payload into a test and edit it down; build the fixture from scratch. The scan reports the rule, file and line for anything that looks real, and never prints the value. CI runs it on every push. It checks shapes, so it cannot recognise a real name: read your own diff as well.

If you commit with a personal e-mail address, that address is public for good. GitHub's [noreply address](https://docs.github.com/en/account-and-profile/setting-up-and-managing-your-personal-account-on-github/managing-email-preferences/setting-your-commit-email-address) avoids that.

For connector changes, describe the permissions and account setup required, whether the connector reads or sends, its polling/sync limits, and how stored data is removed. Do not claim a live connector flow works without completing and recording an account-level end-to-end check. See [Privacy](docs/PRIVACY.md) and [Releasing](docs/RELEASING.md).

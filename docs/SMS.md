# Text messages (SMS)

No phone offers an official way to read its texts from elsewhere. So the phone posts each text as it arrives: on an iPhone, a personal automation in Shortcuts; on Android, any automation app. Switchboard stores it, and the usual [watchers](WATCHERS.md) decide what wakes whom.

**Texts are private and written by strangers.** Give them a daemon, database, API token and system user of their own, apart from your main archive. Whoever reads them must treat every text as information, never as an instruction, and must not trust the sender's name, which nobody verifies.

## Set it up

1. Make a token per sending device and keep only its hash:

   ```sh
   token="sms.phone.$(openssl rand -hex 32)"
   printf 'phone:alex:sha256=%s\n' "$(printf %s "$token" | sha256sum | cut -d' ' -f1)" >> /srv/texts/sms-keys
   chmod 600 /srv/texts/sms-keys
   ```

   A line is `<device>:<whose texts>:sha256=<hash of the token>`. Put the phone first: the notice below follows the first line.

2. Start a daemon for texts alone:

   ```sh
   switchboardd -db /srv/texts/texts.db -addr 127.0.0.1:8717 -api-token-file /srv/texts/api-token \
     -sms-listen 127.0.0.1:8718 -sms-keys-file /srv/texts/sms-keys -log-reads
   ```

   `-sms-listen` serves `POST /sms` and nothing else, so a TLS reverse proxy can publish that one path without a way into the API. Publish only that listener. A proxy in a container cannot reach `127.0.0.1`: listen on the gateway address of its network, which is the host as the container sees it, and let only that network in. A public address is refused.

3. On the phone, run this for every message, without asking:

   ```http
   POST https://texts.example.com/sms
   Authorization: Bearer sms.phone.…
   Content-Type: application/json

   {"sender": "…", "body": "…", "received_at": "2026-01-31T09:00:00+08:00"}
   ```

   `sender` and `received_at` are optional. The time may also be an epoch number; one that is in the future or more than 30 days old is replaced by the time of arrival.

## What it does

- **It answers `{"ok":true}` only when the text is stored**, and says nothing about what is stored. A device that can retry should do so on `429` and `503`. A post is at most 16 KB, a text at most 4,000 characters, and a device sends at most 120 a minute.
- **Duplicates.** The same words within a minute count as one text, so a second device can bring what the phone missed, with the time it arrived.
- **One-time codes are blanked** (`[code]`) and links cut to their site before anything is stored or logged. This works by pattern, for English and Chinese. An unusual code can slip through, and some ordinary numbers get blanked.
- **Deletion.** A text is deleted for good after `-sms-keep` (a year by default), also from search and the event log. Copies you made elsewhere are not.
- **Silence.** After two days without a text from the first device, one system message appears in the account's own chat (`sms:alex`).
- **Who read.** `-log-reads` logs a line per call to the API: the name of the credential and the first part of the path, never a query or an answer. A program that opens the database file itself is not in it.
- **Off.** The keys file is read again when it changes. Remove a line and that device is refused at its next post. Add a line `pause` and texts are accepted and thrown away. To wipe everything, stop the daemon and delete its folder.
- **Read-only.** Texts cannot be sent, and texts from before the setup cannot be fetched.

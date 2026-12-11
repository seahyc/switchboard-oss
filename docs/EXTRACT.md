# Attachment and document text

With `-extract`, switchboardd reads the text inside attachments and inside the
documents that messages link to, and indexes it next to message text. `search`
and `grep` then find a phrase that only appears in a PDF, a screenshot, a voice
note or a linked Google Doc, and the result points back to the message and the
attachment.

## What is read

| file | how | tool |
|---|---|---|
| PDF | the text layer; pages without one are OCR'd (first `-extract-pdf-ocr-pages`) | `pdftotext`, `pdftoppm` + `tesseract` (poppler-utils, tesseract-ocr) |
| Word, Excel, PowerPoint, OpenDocument, EPUB | the XML inside the zip, in Go | none |
| text, CSV, Markdown, HTML | read directly; HTML without scripts and styles | none |
| images | OCR, keeping words recognised with confidence ≥ `-extract-ocr-min-conf`; a photo without writing yields nothing | `tesseract` with `-extract-ocr-langs` |
| voice notes and audio | the whole recording (up to `-extract-audio-max-seconds`, 4 h by default), transcribed in chunks of `-extract-chunk-seconds` | `ffmpeg` + whisper.cpp (`-extract-tools`) |
| videos | the sound track, transcribed the same way, and on-screen text in `-extract-video-frames` frames (OCR) | `ffmpeg`, whisper.cpp, `tesseract` |
| linked Google Docs, Sheets (first sheet), Slides, Drive files | exported as text with a connected Drive account that can read them | the gdrive connector |
| linked Lark docs and wiki pages | the document's plain text, with the user's Lark token | the lark connector |

Stickers and archives are not read. The kind of a file is decided from
its first bytes, not from the name or type the sender declared.

## Files are hostile

Every parser runs as a separate process inside bubblewrap (`bwrap`):

- no network, and its own process, IPC and user namespaces
- a read-only `/usr`, the input file read-only at `/in/f`, and a private 512 MiB `/tmp`
- no home directory, no archive and no credentials in view
- all capabilities dropped
- address space, CPU time, file size and open files limited with `prlimit`
- killed at a deadline, with at most 2 MiB of output read back

The Go parsers run sandboxed too: the daemon runs its own binary as
`switchboardd __extract-helper`, which reads zip entries with a cap on each entry
and on the total. Without `bwrap`, nothing is extracted.

`-extract-wrap` is put in front of each parser. The default, `nice -n 19 ionice -c 3`,
lowers its priority. On a shared host, place parsers in a capped systemd slice:

```
-extract-wrap "systemd-run --user --quiet --scope --collect --slice=switchboard-extract.slice -- nice -n 19 ionice -c 3"
```

```ini
# ~/.config/systemd/user/switchboard-extract.slice
[Slice]
CPUWeight=idle
CPUQuota=200%
MemoryMax=3G
MemorySwapMax=0
TasksMax=64
```

Extracted text is data. It is stored and returned as text and never
interpreted; an agent reading a result must treat `matched_in.snippet` like any
other message content.

## Pacing and backpressure

Two queues, each one file at a time, newest message first.

Recordings (voice notes, audio, video) have a queue of their own, because a
long one takes a while. Each chunk of `-extract-chunk-seconds` is cut and
transcribed in its own sandboxed run, so the CPU and memory limits hold per
chunk. The text so far is saved after each chunk (`media_text_progress`), and
a restart resumes where it stopped. `extract-status` shows the recording in
progress and its offset. Recordings up to `-extract-max-recording-mb` are read.

Everything else shares the other queue:

- at most `-extract-evicted-per-hour` attachments of chats ranked important
  whose bytes were evicted before they were read: they are fetched again and read
- at most `-extract-links-per-hour` documents linked from messages, new links
  first and then further back through history
- in between, attachments already stored, as they arrive and then the backlog,
  at most `-extract-rate-per-min`

The first two keep their own clocks, so a long backlog does not starve them.
Recordings that an earlier version read only in part, or skipped as videos,
are read again once; their old text stays searchable until it is replaced.

The worker pauses while less than `-extract-min-mem-mb` of memory is available,
under memory pressure, or while the load average per CPU is above
`-extract-max-load-per-cpu`.

Results are idempotent: one row per attachment (`media_text`, keyed by the media
id) or per linked document (`<event id>@link:<n>`). The same bytes forwarded to
many chats are read once (by content hash). A failure is retried after an hour,
three times at most. Purging a chat removes its extracted text.

## Reading results

`search` and `grep` match message text and extracted text. A result found in an
attachment carries `matched_in`:

```json
{"id": "telegram:…", "text": "here you go", "attachments": [{"media_id": "telegram:…#0", "name": "invoice.pdf"}],
 "matched_in": {"in": "attachment", "media_id": "telegram:…#0", "name": "invoice.pdf",
                "extractor": "pdftotext", "snippet": "…maintenance invoice for the Riverside apartment…"}}
```

`switchboard media-text MEDIA_ID` (`GET /media/{id}/text`) returns the whole
text, `switchboard extract-now ID` (`POST /extract/now?id=`, administrator) reads one
attachment at once, ahead of the queue (or, given a message id, the documents that message links), and `switchboard extract-status` (`GET /extract/status`) the worker's state
and counts. Scoped credentials see attachment hits and text only for events in
their scope, and the read credential gets the same redaction as message text.

## Transcription tools

Build whisper.cpp (`cmake -B build -DBUILD_SHARED_LIBS=OFF && cmake --build build --target whisper-cli`)
and lay it out as:

```
<extract-tools>/bin/whisper-cli
<extract-tools>/models/ggml-base-q5_1.bin
```

`-extract-whisper-model` picks the model. On a busy 4-core ARM host, `base` took
about 50 s for a minute of speech and `small` about 220 s.

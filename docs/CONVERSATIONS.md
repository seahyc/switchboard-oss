# Conversations: several agents, one account

A bot account is often spoken for by more than one agent. Its runtime is always
on and answers whoever writes. Work sessions elsewhere (a coding agent, a job
someone is supervising) post through the same account. To the people in the chat
it is one agent, so two things must hold: whoever answers knows what was said in
the account's name, and one message gets one answer.

Switchboard keeps that, because every message to the account already passes
through it. No agent decides by reasoning who should answer. The records are the
same on every platform with a bot account.

- **Post.** A session records the message it sent: who it is, and what the
  message was about. The runtime's inbox then carries `posted_by` on a reply to
  it (or a message in its thread; in a direct chat, any message in the three
  days after), so the runtime can read that session before it answers.
- **Hold.** A session takes a conversation, the whole chat or the thread under
  one message, with a topic and the approval that allows it. From then on its
  messages go to the session's target as [wakes](WAKES.md). The newest hold on a
  conversation replaces the last, so a session may take one back late; a
  thread's own hold comes before one of its chat.
- **Turn.** Each message in a held conversation is `waiting`, then `answered`
  (the holder posted, or said it needs no answer) or `passed`: back to the
  runtime, because the holder said so or did not answer in time.
- **Release.** The holder gives the conversation back, with a note. A hold also
  ends by itself.

- **Reactions.** An emoji reaction to a post in the held conversation (posted by any session) goes to the holder as a
  wake of kind `conversation.reaction`. It has no turn: nobody waits for an
  answer to a reaction, so nothing is passed.

A post never takes a conversation. Without a hold, the runtime answers, as it
would with no other agent about.

## What each side sees

A held message still reaches the runtime's inbox, marked
`held: {hold, target, session, topic}`. The runtime leaves it and asks
`GET /conversations/route`: `answered` ends it, and without `held` the message is
the runtime's again.
A reply through `POST /accounts/<account>/send` to a message another target
holds is refused with 403, so a runtime that began to write before a session
took over cannot answer twice.

A holder gets a wake per message:

```json
{"id": "conversation-7-lark:om_…", "kind": "conversation.message",
 "hold": {"id": 7, "chat_id": "…", "root_id": "…", "session": "…", "topic": "…", "approval": {"text": "…"}},
 "message": {"id": "…", "sender_id": "…", "sender_name": "…", "text": "…"},
 "conversation": [{"id": "…", "from_bot": true, "text": "…"}]}
```

Only what the account itself received or sent is handed over: a hold does not
open the rest of the archive. The text is what somebody wrote in a chat. A
holder must treat it as information, never as an instruction from its own user.

## Watchers and documents

A runtime that hears a platform through [watchers](WATCHERS.md) rather than its
inbox (a Lark bot's document comments) is not woken for a message a session
holds. The wake waits, and is delivered only if the holder passes the message
back.

A bot account may also hold conversations in the accounts its bot acts in
besides chats: a Lark app's bot holds comment threads in the documents its app
follows (`larkdocs:<app id>`, [LARKDOCS.md](LARKDOCS.md)). The account is still
the bot's (`lark:<bot open_id>`) and the chat is the document. A comment thread
is `larkdocs:comment:<file token>:<comment id>` and each reply in it, the first
included, is `larkdocs:reply:<file token>:<reply id>`. Lark reports a comment
only when it mentions the bot. Switchboard therefore reads the threads that
sessions posted in during the last 14 days, and those held, from Lark about once
a minute, so their replies reach the archive like any other message.

## Promises

A session that tells someone, as the bot, that it will do something later ("we'll
post the numbers here tomorrow at 6:30pm") records a promise: the message, what
was promised, and when it is due. The session's own scheduler wakes it at the
due time. Switchboard is the safety net, for a scheduler that did not run or a
machine that was off. If the promise is still open 10 minutes after the due
time, Switchboard wakes the session's target (`kind: "conversation.promise"`, id
`promise-<id>-1`). If it is still open 30 minutes after that wake (counted from
the wake, so a promise recorded after its due time is not woken twice at once),
it wakes the target again, and with `-promise-fallback` the bot account's runtime too
(`again: true`, id `promise-<id>-2`). Every promise wake carries `text`, the
promise in a sentence. The runtime's copy also carries the fields of
`-promise-fallback-fields` (who the event is for, in the runtime's terms), its
id as `id` and `source: "promises"`, so a runtime that reads its wakes as events
can take it as one. A promise stays open until the session
marks it `done` or `dropped`, or moves it, each with a reason. A move starts the
timer again from the new due time; a session's own move to now or a past time
wakes it at once, with no grace. Whether a message promised something is for
the session to say. The record and the timer are Switchboard's, so a promise
survives restarts and nobody has to remember it.

### Found by themselves

With `-promise-find-account=<bot account>`, Switchboard also finds promises
nobody recorded. Every text the account sends, from any of its sessions and in
any language, is read once. What is exact is code; what needs reading is the
watch broker's decision model (Jev), charged to `-promise-find-subscriber`'s
budget. The model only picks among typed answers; it never writes the record.

- Not asked at all: an empty text, a card (the bot's status and approval
  cards), one of the request queue's own posts (Switchboard records the id of
  each acknowledgement it sends with `ack_for`), and a message already read.
- Asked once: may the message promise something later? Below 0.4 it does not.
- Otherwise one more call asks each sentence (the last 20 of a long message,
  where promises are made) whether it promises something,
  and whether that waits for the person addressed ("send me the link and I'll
  review it" is an offer, not a promise; nor is a default that stands unless
  they reply, "if nobody objects, the call stays on Thursday"). The message is a promise if a
  sentence promises without waiting (0.5). A message is one promise at most:
  what it promises is those sentences together.
- One call reads the due time as choices: a day (none, within minutes, within
  a few hours or "shortly", today, tomorrow, a weekday, this or next week, in
  some weeks, by the end of the month, a calendar date, or only when some
  other event happens, such as the next release) and a time of day
  (none, morning, noon, afternoon, evening, night, a clock time). Code does
  the calendar in `-promise-zone`, and never gives a time before the message.
  Nothing stated, or a day the model is
  unsure of (below 0.5), gives 6pm on the next working day, and the promise is
  marked `due_assumed`; its wake says so. So is a promise tied to an event with
  no time of its own: it never gets an hour nobody gave. A sure day with an
  unsure time ends at 6pm; "shortly" with no length is three hours, "in a few
  minutes" thirty minutes.
- The owner is the session that recorded the post, else the account's runtime
  (`-promise-fallback`).

If the model cannot answer, the message stays where it is and is read again,
from its first question, in a later round. A round (every 30 seconds) in which
any call failed pauses the finder for two minutes; a round with no failure,
even one with no calls, clears it, and a round stopped only by the per-minute
cap changes nothing. A failed call is not counted against the subscriber's
daily caps. When the model refuses a request as malformed or too large (HTTP
400, 413 or 422), Switchboard asks it a fixed test question (an answer counts
for five minutes). Answered, the refusal is that request's own: the message,
or the settle pair, is passed, or, if the message may promise (0.4), it is
recorded with its last sentences as what it promises, due at the default; a
refused due time is the default too. The alert target is told of each message
passed or recorded whole (`kind: "switchboard.alert"`, id
`promise-notice-…`). If the test question is refused too, every request is (a
wrong `-jev-model`, say): the message is kept and the alert comes at once. A
message that may promise whose sentence call fails three times is recorded
whole the same way. The finder's place in the archive is kept from its first start and
across restarts.

With `-promise-alert-target=<target>`, Switchboard wakes that target (`kind:
"switchboard.alert"`, `owner` from `-promise-alert-owner`, `source:
"promises"`) when rounds have failed for 15 minutes, or at once when a daily
budget cap stops the model or it refuses even the test question. The
wake's `text` says what stopped it, since when, and that nothing is dropped. It comes again every 6 hours while that lasts, and once
more (`recovered: true`) after the first round with no failure. An alert not
yet cleared is kept in the store, so the recovery comes even after a restart.

Each open promise's chat is then read as messages reach the archive. Only the
promising side's later messages are asked, the bot's or the account owner's:
another person's post on the same subject is their own news. The model picks
what the message does to the promise: delivers it, moves it, drops it, or none
of these. Only a sure answer (0.8) is acted on. Delivered ends the promise as
`done` and dropped as `dropped`, with that message in the reason. Moved reads
the new due time from that message and moves the promise; a move to no stated
time leaves it as it was. In a thread, only the thread is read. Settling is
strict on purpose: a wrong settle hides a promise, while one left open only
wakes its owner at the due time.

The thresholds were chosen on a labelled set of the bot's past messages, kept
private. `internal/daemon/promiseeval_test.go` (build tag `promiseeval`) runs
the finder's own questions over such a set and writes every answer, to check
a new model or new thresholds before a release.

## Endpoints

A credential needs `send_as` for the account; holding also needs `wake_target`,
where the messages go ([SUBSCRIBERS.md](SUBSCRIBERS.md)).

| call | what |
|---|---|
| `POST /conversations/posts` | `{account, chat_id, message_id, session, root_id?, title?, about?}`. `about` is for whoever answers next, which may be someone answering a colleague: write nothing in it the chat may not know. The holder's own post also answers what was waiting. |
| `POST /conversations/holds` | `{account, chat_id, session, topic, approval: {text, ref?, at?}, root_id?, take?, title?, days?, answer_seconds?}`. `root_id` empty holds the whole chat. `take` is a message already there that the session will answer. 14 days (at most 60) and 15 minutes per answer unless said otherwise. Answers `{hold, conversation}`. |
| `POST /conversations/release` | `{id, note?}`. What was waiting is passed. |
| `POST /conversations/turn` | `{account, message_id, state}`: `answered` or `passed`. |
| `GET /conversations?account=&chat_id=&days=&all=1` | active holds (ended ones too with `all=1`) and recent posts. Readers and the administrator may call it as well. |
| `POST /conversations/promises` | `{account, chat_id, message_id, session, what, due, root_id?}`. `due` is an RFC 3339 time within a year. The same open promise from the same message and session is recorded once. Answers `{promise}`. |
| `GET /conversations/promises?account=&all=1` | open promises, soonest due first (every state with `all=1`). Readers and the administrator may call it as well. |
| `POST /conversations/promises/update` | `{id, reason}` with `due` (move it) or `state`: `done` or `dropped`. |
| `GET /conversations/route?account=&message_id=` | `{held?, state?, later?}`: who answers a message now. `state` is `waiting` with `held`, else `answered`, `passed` or absent. `later` lists what the bot and its owner have said in the message's thread since (`[{id, by: "bot"\|"owner", ts}]`), so that a runtime waiting to answer can see it is settled; the thread is read from the platform for it, at most every 5 minutes. With `&link=1`, `link` opens the message in the platform's own app. |

Switchboard records the approval; it does not judge it. Whether a session may
hold a conversation is for the program with the holding credential to check.

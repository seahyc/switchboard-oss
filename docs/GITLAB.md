# GitLab merge requests (`-gitlab-token-file`)

The connector follows GitLab merge requests (MRs) the way a person does: it acts
as the user the token belongs to (the "bot"), and from the moment the bot is
asked to look at an MR it hears what happens there. Each change arrives as an
event in the archive, where watchers decide what deserves the bot's attention
(docs/WATCHERS.md).

It is **read-only**. `send` and `react` are refused: replying, approving and
merging go through the owner's GitLab broker, never through this connector.

## What it follows

An MR is followed when any of these holds:

- the bot is one of its **reviewers** or **assignees**;
- the bot's username is **@mentioned** in its description or in a comment;
- it is on the **watch list** (`-gitlab-watch`, or `FollowMR` from code).

A followed MR stays followed until it is merged or closed, then for 7 days more
so late comments still arrive, then it is dropped. At most 500 are followed.
Only MRs in the projects listed in `-gitlab-projects` are searched for new
reasons to follow; a watched MR in another project is polled by its iid.

An MR is a chat `gitlab:<project id>:mr:<iid>` (chat type `doc`); the account is
`gitlab:<bot username>` (from `GET /user`). The event's `subject` is the MR's
title and its `link` the MR's web URL.

## Events

All events are idempotent on their id.

| `kind`    | id                                          | what |
|-----------|---------------------------------------------|------|
| `comment` | `gitlab:note:<note id>`                     | a person's comment; `thread_id` is the discussion id when GitLab sends it |
| `system`  | `gitlab:note:<note id>`                     | GitLab's own note ("approved this merge request", "added 2 commits", …) |
| `push`    | `gitlab:push:<project>:<iid>:<version id>`  | a new version of the MR (a push) |
| `opened` / `merged` / `closed` / `reopened` | `gitlab:mr:<project>:<iid>:<state>:<updated_at unix>` | a change of state seen since the last poll |

`actor` is the note's author, the MR author for a push (GitLab's versions list
does not say who pushed), and whoever merged or closed for a state change.
`is_self` is true for the bot's own notes. `mentions` lists the lowercased
usernames @mentioned in a comment.

What a watcher matches in `raw`:

- comments and system notes: `project_id`, `project_path`, `mr_iid`, `mr_title`,
  `note_id`, `discussion_id`, `system`, `mentioned` (the note mentions the bot),
  `position` (a note on a line of the diff);
- pushes: `project_id`, `mr_iid`, `mr_title`, `version_id`, `before_sha`,
  `after_sha`;
- state changes: `project_id`, `mr_iid`, `mr_title`, `state`, `merged_by`
  (username, on `merged`).

For example, wake only when someone asks the bot directly:
`.kind == "comment" and .raw.mentioned and (.actor.is_self | not)`.

Some GitLab versions (19.4 among them) omit `discussion_id` from `/notes`, so
`thread_id` and `raw.discussion_id` can be empty. To reply inside a discussion,
read it through the broker (`GET /projects/<id>/merge_requests/<iid>/discussions`)
and find the discussion holding the note id.

## Configuration

Each flag also reads `SWITCHBOARD_<FLAG>` (upper snake case).

| flag | meaning |
|------|---------|
| `-gitlab-token-file` | private (0600) file with a personal access token (`read_api`); turns the connector on |
| `-gitlab-url` | instance URL, e.g. `https://gitlab.example.com` or `https://gitlab.com`; required, there is no default |
| `-gitlab-projects` | comma-separated project ids or paths (`group/app`) to poll |
| `-gitlab-watch` | comma-separated `<project>:<iid>` MRs to follow whatever their reviewers say |
| `-gitlab-interval` | poll interval, default 60s |
| `-gitlab-state` | state file (follows and cursors, private), default `~/.switchboard/gitlab-state.json` |

The token is read from its file at the start of every tick and never logged. A
missing, open (group/other readable) or refused token shows as `needs auth` in
the connector's status; polling resumes by itself once the token works. If the
connector cannot start, the daemon logs it and carries on without it.

## Call budget

Per tick, for P configured projects:

- P list calls (`GET /projects/<p>/merge_requests?updated_after=<cursor>`, one
  page of 100, oldest first);
- for each MR whose `updated_at` moved: 1 notes call (unfollowed MRs only when
  they have comments), and 1 versions call only when its head sha changed;
- 1 `GET /user` at start and after an auth failure; 1 call for each watch-list
  entry the first time.

An idle bot costs P calls a tick. A tick makes at most 60 calls; what is left
waits for the next tick, and cursors move only past events the archive stored.
HTTP 429 pauses polling for the `Retry-After` (else 30s doubling to 10 minutes);
401 and 403 set `needs auth`.

The first poll of a project reads the last hour. A newly followed MR emits only
what happened since the last poll; older history is available with backfill
(`since` bounds notes and versions; `chat` is one MR or empty for all followed).

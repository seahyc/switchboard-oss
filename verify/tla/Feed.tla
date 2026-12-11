------------------------------- MODULE Feed -------------------------------
(***************************************************************************)
(* Switchboard's event feed and one subscriber that reads it with a named  *)
(* cursor, across crashes of the subscriber.                               *)
(*                                                                         *)
(* Code (switchboard-oss):                                                 *)
(*  internal/store/store.go Append / commitSighting: one write transaction *)
(*    per event on the single writer connection; it inserts the event's    *)
(*    feed row (recordSighting) or, for an upgraded placeholder,           *)
(*    requeueFirst: DELETE the first row, INSERT it again. event_feed.seq  *)
(*    is INTEGER PRIMARY KEY AUTOINCREMENT: never reused.                  *)
(*  internal/store/feed.go Feed: one read transaction: head = MAX(seq),    *)
(*    then rows with after < seq <= head that the scope admits, LIMIT n;   *)
(*    next = the last row's seq when the page is full, else head.          *)
(*  internal/api/feed.go handleFeed (cursor -> after) and handleFeedAck    *)
(*    (SetFeedCursor: any seq up to the head, backwards included).         *)
(* Subscriber (pi-telegram-plugins packages/inbox pollFeed, PR #8): read   *)
(*  a page from the cursor, decide and record its events (deduplicated by  *)
(*  event id), then POST /feed/ack {next}. The ack is an HTTP call: it can  *)
(*  time out at the client and still land later.                           *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Events,        \* events the daemon ingests
    Accounts,      \* accounts that see them
    Scope,         \* the subscriber's accounts (its credential's scope)
    Limit,         \* page size
    MaxSeq,        \* bound on seq (keeps the model finite)
    MaxCrashes,
    Autoincrement, \* TRUE in the code: a deleted seq is never given out again
    OneSnapshot,   \* TRUE in the code: head and rows come from one read transaction
    ForwardOnly    \* TRUE in the code: SetFeedCursor ignores an acknowledgement older than the stored
                   \* cursor (moving back needs an explicit replay, which no subscriber here sends)

VARIABLES
    rows,      \* event_feed: set of [seq, ev, acc, ver]
    hiwater,   \* sqlite_sequence for event_feed (AUTOINCREMENT's high-water mark)
    ver,       \* content version of each event (a placeholder upgrade makes a new one)
    cursor,    \* feed_cursors row of the subscriber
    pc,        \* subscriber: "idle", "read", "process", "ack"
    page,      \* the page in hand: a set of rows
    next,      \* the page's next
    processed, \* <<ev, ver>> the subscriber decided and recorded (durable)
    inflight,  \* acks sent and not yet applied by the server
    maxAck,    \* highest cursor ever stored (history)
    crashes

vars == <<rows, hiwater, ver, cursor, pc, page, next, processed, inflight, maxAck, crashes>>

HeadOf(S) == IF S = {} THEN 0 ELSE CHOOSE s \in {r.seq : r \in S} : \A r \in S : r.seq <= s
Head == HeadOf(rows)
\* The seq SQLite gives a row inserted into `S`: past every seq ever used with AUTOINCREMENT,
\* else one past the largest rowid in the table at that moment.
SeqIn(S) == IF Autoincrement THEN hiwater + 1 ELSE HeadOf(S) + 1
NewSeq == SeqIn(rows)
Seqs(S) == {r.seq : r \in S}

Init ==
    /\ rows = {} /\ hiwater = 0 /\ ver = [e \in Events |-> 0]
    /\ cursor = 0 /\ pc = "idle" /\ page = {} /\ next = 0
    /\ processed = {} /\ inflight = {} /\ maxAck = 0 /\ crashes = 0

Write(newRows, seq) ==
    /\ seq <= MaxSeq
    /\ rows' = newRows
    /\ hiwater' = IF seq > hiwater THEN seq ELSE hiwater

\* Append: a new event's first row (recordSighting, first = 1).
Ingest(e, a) ==
    /\ ver[e] = 0
    /\ ver' = [ver EXCEPT ![e] = 1]
    /\ Write(rows \cup {[seq |-> NewSeq, ev |-> e, acc |-> a, ver |-> 1]}, NewSeq)
    /\ UNCHANGED <<cursor, pc, page, next, processed, inflight, maxAck, crashes>>

\* commitSighting: the same event through another account (UNIQUE(event_id, account_id)).
Sight(e, a) ==
    /\ ver[e] > 0
    /\ ~\E r \in rows : r.ev = e /\ r.acc = a
    /\ Write(rows \cup {[seq |-> NewSeq, ev |-> e, acc |-> a, ver |-> ver[e]]}, NewSeq)
    /\ UNCHANGED <<ver, cursor, pc, page, next, processed, inflight, maxAck, crashes>>

\* upgradePlaceholder + requeueFirst: the event's first row is deleted and inserted again
\* at the end, with the new content.
Requeue(e) ==
    /\ ver[e] = 1
    /\ \E r \in rows :
         /\ r.ev = e /\ r.ver = 1
         /\ ver' = [ver EXCEPT ![e] = 2]
         /\ LET seq == SeqIn(rows \ {r})   \* DELETE, then INSERT: the new seq is chosen after the delete
            IN Write((rows \ {r}) \cup {[seq |-> seq, ev |-> e, acc |-> r.acc, ver |-> 2]}, seq)
    /\ UNCHANGED <<cursor, pc, page, next, processed, inflight, maxAck, crashes>>

\* GET /feed?cursor=...: Feed(after = cursor). With OneSnapshot the head and the rows are
\* read at once; without, the head is read in a second statement (ReadHead).
InScope(S, from, to) == {r \in S : r.seq > from /\ r.seq <= to /\ r.acc \in Scope}
Lowest(S, n) == {r \in S : Cardinality({q \in S : q.seq < r.seq}) < n}

PageOf(from, head) ==
    LET cand == InScope(rows, from, head)
        got == Lowest(cand, Limit)
    IN <<got, IF Cardinality(got) = Limit THEN (CHOOSE s \in Seqs(got) : \A t \in Seqs(got) : t <= s) ELSE head>>

Read ==
    /\ pc = "idle"
    /\ IF OneSnapshot
         THEN /\ page' = PageOf(cursor, Head)[1]
              /\ next' = PageOf(cursor, Head)[2]
              /\ pc' = "process"
         ELSE \* rows read up to MaxSeq now; the head read afterwards (ReadHead)
              /\ page' = Lowest(InScope(rows, cursor, MaxSeq), Limit)
              /\ pc' = "read"
              /\ UNCHANGED next
    /\ UNCHANGED <<rows, hiwater, ver, cursor, processed, inflight, maxAck, crashes>>

ReadHead ==
    /\ pc = "read"
    /\ next' = IF Cardinality(page) = Limit
                 THEN CHOOSE s \in Seqs(page) : \A t \in Seqs(page) : t <= s
                 ELSE Head
    /\ pc' = "process"
    /\ UNCHANGED <<rows, hiwater, ver, cursor, page, processed, inflight, maxAck, crashes>>

\* The inbox decides and records the page's events (store.saveState).
Process ==
    /\ pc = "process"
    /\ processed' = processed \cup {<<r.ev, r.ver>> : r \in page}
    /\ pc' = "ack"
    /\ UNCHANGED <<rows, hiwater, ver, cursor, page, next, inflight, maxAck, crashes>>

\* POST /feed/ack {next}: the request leaves; the subscriber goes on (or times out and goes on).
SendAck ==
    /\ pc = "ack"
    /\ Cardinality(inflight) < 2
    /\ inflight' = inflight \cup {next}
    /\ pc' = "idle" /\ page' = {} /\ next' = 0
    /\ UNCHANGED <<rows, hiwater, ver, cursor, processed, maxAck, crashes>>

\* handleFeedAck: seq <= head, SetFeedCursor (an upsert that only moves forward with ForwardOnly).
ApplyAck(s) ==
    /\ s \in inflight
    /\ cursor' = IF ForwardOnly /\ s < cursor THEN cursor ELSE s
    /\ maxAck' = IF s > maxAck THEN s ELSE maxAck
    /\ inflight' = inflight \ {s}
    /\ UNCHANGED <<rows, hiwater, ver, pc, page, next, processed, crashes>>

\* The subscriber dies mid-page and starts again from the stored cursor.
Crash ==
    /\ crashes < MaxCrashes /\ pc # "idle"
    /\ pc' = "idle" /\ page' = {} /\ next' = 0
    /\ crashes' = crashes + 1
    /\ UNCHANGED <<rows, hiwater, ver, cursor, processed, inflight, maxAck>>

Next ==
    \/ \E e \in Events, a \in Accounts : Ingest(e, a) \/ Sight(e, a)
    \/ \E e \in Events : Requeue(e)
    \/ Read \/ ReadHead \/ Process \/ SendAck \/ Crash
    \/ \E s \in inflight : ApplyAck(s)

Spec == Init /\ [][Next]_vars

----------------------------------------------------------------------------
\* RULE: nothing in the subscriber's scope is skipped: every row at or below its stored
\* cursor has been processed, with the content that row carries.
NoLoss == \A r \in InScope(rows, 0, cursor) : <<r.ev, r.ver>> \in processed

\* RULE: the subscriber never receives anything outside its scope.
ScopeKept == \A r \in page : r.acc \in Scope

\* RULE: the stored cursor never moves back.
CursorMonotonic == cursor = maxAck
=============================================================================

# Shared context service

FastAPI service for the team's reusable findings and work claims. The shared
context design is inspired by [DeLM](https://github.com/yuzhenmao/DeLM).
The service is the only client of [RelataDB](https://www.relatadb.dev), the project's only database. It
holds the team's state in memory (the notes, the direct messages, each worker's
event queue, cursors and session IDs) and records every change; it answers a
request once the changes it depends on are durable. Every admitted gist is kept, and a recent
in-memory view supports prompt delivery. The service checks text
deterministically, without running the verification commands an agent reports.

| File | Purpose |
|---|---|
| `main.py` | HTTP routes, membership checks, snapshots and notice acknowledgements |
| `relata_store.py` | RelataDB client and the ordered writer: changes are committed in the order they were made, up to 64 to an atomic bundle |
| `team_state.py` | Notes, direct messages, event queues (pending, sending, sent, with bounded retries), cursors and session IDs, in memory and recorded through the store |
| `shared_lessons.py` | Recent view, claim expiry, patch replacement/status, deduplication and rendering |
| `verifier.py` | Normalizes/caps notes and rejects placeholder patch evidence |
| `gquery.py` | Parses boolean text searches and matches notes against them |
| `unfold.py` | Resolves `G<number>` labels to optional full stored details |
| `Dockerfile`, `requirements.txt` | Service image and pinned Python dependencies |

The workers' side is [`core/agent/mcp/board.cjs`](../agent/mcp/board.cjs): single-board stdio MCP
tools for read, write, send_message, grep, unfold and worker retirement (`BOARD_IDS` must name exactly one board).

`FACT`, `OBSERVED`, `FAIL` and `CLAIM` content is capped at 100 characters;
`PATCH_SUMMARY` and `SUGGESTION` at 300. A `SUGGESTION` holds a suggested
improvement for an area owned by others, written as `change= | evidence=`, and
renders in its own section addressed to that area's owner. The board rejects a
`PATCH_SUMMARY` or a `SUGGESTION` without an `evidence=` field, or whose evidence
is a placeholder such as `tbd`, `pending` or `unverified`. Claims are hidden from live reads and turn-start
snapshots after one hour by default. The recent view holds at most 2,000 entries
and replaces an author's earlier patch summary
with the same `delegation_id` work label. A matching `FAIL` invalidates that
author's latest candidate; notes without a label are linked to none. Two notes
are folded into one (`(x2)`) when their text is the same, or when they name the
same code anchors (a file with a symbol, line or test, or an error with one of
those); a test's name alone is no anchor. A note's `detail` is at most 1 MiB, and
text the database cannot store (invalid UTF-8) is refused. All admitted revisions are retained for grep.

ONBOARD and RETIRE are distinct lifecycle events, retained even when their
text repeats. The bridge publishes ONBOARD after accounts are ready (once, and
best-effort: when the board cannot be reached, the session starts without the
note); the worker's `retire` tool records RETIRE, which the board publishes to the
worker's bridge (`<turn>.retire.json`), and that ends its session. A PATCH_SUMMARY
or RETIRE that carries another generation's turn ID is rejected
(`stale-worker-session`); other notes are not checked against the turn. The MCP tools bind the single board
internally and require no board ID argument. Claims retain internal expiry
without an expiry countdown in their rendered text.

`GET /snapshot` returns unread context across requested boards and advances
the viewer's cursors when fetched, past every note it considered (one folded into
another, or an expired claim, is not news at the next turn). `GET /board/{board_id}/read` renders the
full live view; `GET /board/{board_id}/read_all` returns the raw retained
memory window, including expired claims. `GET /board/{board_id}/grep` searches
persisted history using `&`, `|` and parentheses (at most 32 deep; a backslash
makes the next character part of a term), and renders it under history headings
(a claim there may have expired, a summary been replaced). Its default/max return window
is 500 matches; the response also reports the total match count and truncation.
`POST /board/{board_id}/note` admits a note (the tools' `board_write` and `retire`);
`POST /board/{board_id}/message` sends a direct message from one member to others
(by worker ID): each gets it inside its current turn, or as its next one (the
tool is `send_message`). `POST /board/{board_id}/lifecycle` writes the board's lifecycle summary for the runner.
`GET /board/{board_id}/unfold` retrieves details behind short gists.

Fresh-session snapshots use `fresh=true` to include notes already delivered to
the previous conversation. Current run-phase reminders remain pinned beyond
the recent-entry window and have a separate delivery cursor. Pinning a phase
also queues a `run_phase` event for each board member that has started a
turn, so an idle worker's router starts a turn whose shared context
carries it. The event is never a mid-turn notice: once the member is shown the
phase, by the shim or at a turn start, the event is recorded as shown and its
router drops it.

`GET /pending/{agent}` leases new direct-message posts, urgent events, the harness's notices
(those bound to the worker's current account or to none) and unread peer gists
to the [MCP shim](../agent/mcp/notice_shim.cjs). Gist notices use raw
retained entries rather than the live-read expiry/deduplication filter.
`POST /shown/{agent}` records emitted event notices and advances board cursors.
Both answer 403 for a name that is neither a board member nor one of `SYSTEM_AGENTS`.
Message edits/deletions and reactions stay on the normal queued-turn path.
The `/system/` endpoints are the harness's, for its
[skills](../../skills/README.md), and take the internal secret
(`X-Internal-Auth`):

| Endpoint | Purpose |
|---|---|
| `POST /system/events` | Queues a notice for workers (`SYSTEM_AGENTS`): what a skill presents by direct message. The notice names its kind (required; the skills runtime sends `skill` unless a skill names another, and the board's own kinds, `dm` and `run_phase`, are refused) and may be bound to one worker account (`raw.worker_account`), so a later generation does not get it, from its router or mid-turn. With `raw.prompt` it is never shown mid-turn: it becomes the worker's next prompt |
| `POST /system/kickoff` | Starts a worker account's session with its task, as a direct message from the operator bound to that account; sent once per `turn_id` (a repeat answers as the first did) |
| `GET /system/events/counts` | How many events each agent has in each state, for the runner's status report (internal secret, or the operator inside the container) |
| `POST /router/{agent}/{operation}` | The router's event queue, cursors and session IDs (the router's `state.ts` is its client; internal secret) |
| `GET /system/queue/{agent}` | How many events are still to be delivered to the worker's current account: a worker with none, and no turn running, is idle |
| `GET /system/board/{board}/newest?thread=` | The number of the newest note a worker has on the board: whether a turn left one |
| `GET /system/board/{board}/entries?after=` | The entries the board received after one, oldest first: they trigger skills (`on board.entry`) |

`RELATA_URL` is required, with `RELATA_TOKEN_FILE` (or `RELATA_TOKEN`) for the
node's key; at startup the board waits up to `RELATA_START_SECONDS` (default 120)
for RelataDB, then loads what it holds. When a change cannot be recorded the
service exits, and on restart reloads the last durable state. Compose supplies `BOARD_MEMBERS_JSON`, port 8660 and
`MCP_BOARD`, what the workers' harness puts before the board's tool names
(`board-` or `mcp__board__`), so that its renders name the board's tools as the
workers call them; `BOARD_OPERATOR` defaults to `harness`.

**Identities.** A member's identity is the caller's word within the private
network: the board checks that the name is a member of the board, not that the
caller is that member, so one worker can still write or read as a peer. The
operator identity is different: on every endpoint that takes an identity it is
accepted only with the internal secret (`X-Internal-Auth`, as the skills' relay
sends) or from a caller inside the board's own container (loopback, as the
runner's `docker exec` is). Forwarding headers are ignored. A worker therefore
cannot post as the harness, pin a run phase, or read the operator's view.

**Storage.** The state lives in RelataDB tables written by `relata_store.py`
(a longer text field is stored in pieces) and is read in full at startup. The
text fields that are never searched in the database (`piece`, `detail`, `payload`,
`content`, `last_error`) are stored under a name that starts with `_`, which
RelataDB does not index for full-text search; indexing them cost far more than the
write itself. Rows written under the plain names are still read. The writer keeps
one connection to RelataDB open and, if it was closed, opens another and repeats the
commit under the same idempotency key.

**What a request waits for.** A change is queued when it is made and committed in
order, up to 64 to a bundle. A call waits only for the changes its answer depends on:
the state keeps for each worker the number of its last change (`TeamState._seq`, set
after each event, cursor or value of that worker) and each note carries its own number.
`/pending` (when it has notices), `/shown`, `/snapshot` and `/router/*` wait up to the
worker's own number and the notes they show; an idle `/pending` waits for nothing, so a
stalled commit of another worker does not hold it. An event that someone else adds for a
worker (a message, a system event, a kickoff, a run phase) counts as that worker's change.
A repeated call waits for the first call's change, because it waits for the worker's last
number. Writes that change several workers or the board (`/note`, `/message`,
`/system/event`, `/system/kickoff`) wait for everything made so far. The rule that
no answer may rest on something that is not durable is covered by the `Durability` tests.

**Tests.** `core/board-service/tests` runs against a private RelataDB node:
`RELATA_BIN=<relata binary> python3 -m unittest discover -s core/board-service/tests`.
`Rendering` checks that the keys a note keeps for rendering change nothing that is shown.
`test_router.py` also exercises the router's event store; it needs `ROUTER_DIST`,
the router's build (`npm run build` in `core/mini-router`).

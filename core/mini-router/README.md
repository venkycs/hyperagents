# Per-worker event router

One TypeScript sidecar per worker connects Gitea activity to the
selected harness over ACP. Routing and retry are infrastructure behavior; agents
choose and coordinate their work through the shared services and prompts.

| Path | Purpose |
|---|---|
| [src/](src/) | Gitea listener, the board-backed event store, serialized dispatcher and ACP client |
| `package.json`, `package-lock.json` | Runtime dependencies, locked versions and build/typecheck commands |
| `tsconfig.json` | Strict TypeScript settings; emits ES modules under `dist/` |
| `Dockerfile`, `.dockerignore` | Two-stage build with runtime code/dependencies only |

The listener normalizes Gitea activity into unified event messages and ingests
them into the worker's event queue on the board service, with per-agent
deduplication. The dispatcher serializes turns, adds
unread board context, calls ACP and acknowledges the batch when the turn
finishes. Failed prompts retry with backoff, except a prompt the agent had
already started on: its batch is acknowledged and the reloaded session is told
to continue, so a reset never replays events. Startup reconciles completed turns
from durable receipts and delivers uncertain ones again with a notice (below). A
router restart continues the open
worker generation. A session's first prompt is its kickoff (below). Team generation changes clear both
ordinary and fast-notice queues, retaining terminal audit rows. Nothing is
replayed: what a fresh worker should be told again is for a
[harness skill](../../skills/README.md) to decide (`@config.on('session.begin')`, as
the tester skill's welcome does). Worker listeners restart with
rotated credentials. ACP opens a fresh conversation and fetches the complete
recent board after ONBOARD; it does not restore an ended worker's conversation.

A turn lasts as long as the agent works: the router sets no limit on a quiet
one. Ending a turn that has gone silent is a skill's job
(the `silence_watchdog` skill, [`skills/library/silence_watchdog.py`](../../skills/library/silence_watchdog.py)), done through the worker's bridge. What a
skill tells a worker (`ctx.dm(...)`) is a `system` event in the worker's queue,
put there by the board service: the dispatcher delivers it at a turn boundary,
or as the worker's next prompt when the skill asks for one, and the shim shows
it during a turn.

The MCP shim ([`core/agent/mcp/notice_shim.cjs`](../agent/mcp/notice_shim.cjs))
runs inside the agent, separately from the sidecar image. It
leases new direct-message posts, the harness's notices and unread peer gists
from the board service,
adds them to infrastructure `tools/call` results as a text block of their own, then reports them shown.
The wrapper also enforces the shared MCP allowlist before advertising or
forwarding tools; it blocks unreviewed upstream additions by default.
Reviewed description overrides also remove instructions to call unavailable
tools while preserving their parameter schemas. Results reach the harness as
text only, with no output schema declared, so that the notices added to them
are what every harness shows the model; only what was put there is reported
shown.

For local development, use Node.js 20.10 or newer and run `npm ci`, then
`npm run build` (or `npm run typecheck`) in this folder. The image runs
Node 22.23.5 on Alpine 3.24. CI builds on Node 22 as well as the minimum
supported Node version (`20.10.0`) and `lts/*` (`router-compat`).
[`core/tools/gen_compose_prod.py`](../tools/gen_compose_prod.py) supplies service
URLs, identity and socket mounts. `/healthz` on port 8645
reports Gitea SSE connectivity. SIGTERM stops the router at once, also while it
is starting or waiting for a retired worker's replacement, with exit status 0; a
loop that ends on its own is fatal (exit status 1).

### The kickoff comes first

A session that has had no prompt yet gets its kickoff first and alone: the
direct message with the task that the runner sends each worker through the
board's `POST /system/kickoff` (for a replacement account, the wake the identity
service sends the same way). Everything else that arrives before it is held:
Gitea events and the harness's notices follow as the next prompt, in arrival
order. The kickoff is the direct message marked as such (`raw.kickoff`).
The wait is bounded by `KICKOFF_WAIT_MS` (default 300000, counted from the
account's queue reset, so restarts do not extend it; `0` turns the rule off):
when it runs out the router logs `no kickoff arrived within 300s; delivering
queued events without it` and delivers what is queued. A kickoff whose delivery
failed is still the first prompt: the queue stays held while it waits for its
retry, whatever the wait. Events are claimed for a prompt only once the worker's
socket answers, so a worker that cannot be reached yet does not use up their
attempts.

## Runtime and event delivery

| Source | Responsibility |
|---|---|
| `src/main.ts` | Configuration, tokens, loop startup, retries and health endpoint |
| `src/state.ts` | The board's HTTP client for the event queue: event states, deduplication, retry claims, cursors, session IDs and generation queue resets |
| `src/dispatcher.ts` | Serialized delivery, shown-event reconciliation and board context |
| `src/delivery_receipts.ts` | Durable completed-turn evidence before the board acknowledgement |
| `src/acp_socket_channel.ts` | Fresh ACP sessions and lifecycle/recovery detection |
| `src/board_client.ts` | Board snapshots and read fallback, each given 30 seconds: a board that does not answer delays a prompt by a minute at most, and the prompt then says so |
| `src/gitea_form_auth.ts` | Browser-form authentication and cached SSE cookies |
| `src/uem.ts`, `src/uem_render.ts` | Event shape and run-relative prompt summaries |
| `src/runtime.ts` | Error formatting, abort-aware delays and the retry schedule for failed reads |

Delivery follows `pending → sending → sent`. Failed attempts enter `failed`,
then `retrying` when due, with at most five recorded attempts. Interrupted
`sending` rows are reconciled as described below, not blindly returned to
`pending`. Retry backoff (1s, 5s, 30s, 120s) is measured on the router's
monotonic clock, so wall-clock jumps or a frozen clock cannot strand or hasten
a retry. The wall-clock `next_retry_at` is still persisted, but it cannot prove
how much real time has passed. So a router that did not record the failure
itself (after a restart, or when another router failed the row) waits one full
backoff, and the stored deadline only decides which due row goes first. A
stored deadline further ahead than one backoff is rebased, and a `retry clock`
warning is logged. Normal delivery and retries share one serialization chain. Each
worker generation's ACP session ID is stored under `acp_session:<turn_id>` in
the board's per-agent values, so a reconnect reloads that conversation; if the harness cannot
reload it, a new session starts with a notice to re-read the task. Ended
generations are never reloaded: generation markers bind retirement to the
originating session, and native rollouts are archived from worker HOME before
each refresh.
`AGENSH_RUN_START_MS` aligns event timestamps across workers, otherwise router
startup supplies the time origin.

### Completion receipts and uncertain deliveries

Each claimed batch has a `delivery_id` (its stored `batch_id`) included in the
ACP prompt. Stable per-event `event_id` values remain in the payload. After ACP
reports a completed turn, the router atomically stores a completion receipt under
`/opt/data/delivery-receipts`, a volume of the router's own. The receipt contains only its batch ID, exact event-row IDs and
completion time. The router acknowledges the batch on the board afterward and removes the receipt
once that succeeds.

On POSIX, each record first seals the receipt directory and its visible ancestor
chain through the filesystem namespace root, even if those directories already
exist. This covers concurrent creators, repeated calls and retries after a failed
provisioning attempt without relying on an in-memory "already durable" cache.
The receipt file is then synced and renamed, and its containing directory synced
again before success. Provisioning errors propagate before a receipt is written;
a final post-rename sync error may leave readable evidence but does not report a
durable success. Windows retains file syncing only, without directory-durability
guarantees. This assumes a stable path during a write and does not validate the
host's backing-volume provisioning or physical crash/power-loss behavior.

On startup, a valid matching receipt lets the router acknowledge a completed
batch without prompting it again. Without matching evidence, the router cannot
know whether a turn or its tools executed. Such rows are delivered again by the
retry sweep (their `last_error` begins `delivery outcome uncertain after
restart;`), and the next prompt begins with a notice that they may already have
been handled. A kickoff among them is still the session's first prompt: a
session counts as started only once a prompt was delivered.

### Connection deadlines

`ACP_INIT_TIMEOUT_MS` (default 60000) bounds the complete dial, initialize,
session load/create and session-store sequence, not just initialization. A
timed-out setup closes its socket; late callbacks cannot publish a connection,
and conditional session-ID writes cannot overwrite a subsequently stored
session. Opaque storage operations may still finish late, so their
conditional-write result is checked. Reconnect backoff is abort-aware and does
not sleep after the last exhausted attempt.

Gitea listeners under `src/listeners/gitea/` use cookie-authenticated
`/user/events` SSE as a wakeup for token-authenticated notification fetches.
A fetch also runs on every (re)connection of the stream, and one that fails is
repeated after 1, 2, 5, 15 and then every 30 seconds without waiting for another
wakeup. A fetch keeps one `since` bound across up to 20 pages of 50 items, persists
the cursor after ingestion and retains wakeups received during a fetch.

## Configuration

The stack generator ([`core/tools/gen_compose_prod.py`](../tools/gen_compose_prod.py))
sets these; the defaults are the router's.

| Variable | Meaning |
|---|---|
| `AGENT_NAME` | The worker slot the router serves (required) |
| `GITEA_HOST` | Gitea's URL (required) |
| `SECRET_SERVICE_URL`, `SECRET_SERVICE_INTERNAL_AUTH` | The identity service and its internal credential (required) |
| `BOARD_SERVICE_URL` (required), `BOARD_IDS` | The shared board, which also holds the router's event queue, and the boards the worker reads |
| `ACP_SOCKET_PATH` | The worker's ACP socket (default `/var/run/acp/agent.sock`) |
| `AGENT_WORKSPACE` | The worker's workspace, as the ACP session's `cwd` (default `/work`) |
| `MINI_ROUTER_PORT` | The health endpoint's port (default 8645; 0 takes a free one) |
| `RETRY_SWEEP_MS` | How often failed deliveries are looked at (default 30000, at least 100) |
| `KICKOFF_WAIT_MS` | How long a fresh session waits for its kickoff (above) |
| `HUMAN_USERNAME` | The product owner: their Gitea comments that a notification is about are urgent |
| `EVENT_CONTEXT` | `inline`: Gitea events carry the latest comment's author and opening text, and replies their thread's start |
| `AGENSH_RUN_START_MS` | The run's start, for event times relative to it |
| `ACP_INIT_TIMEOUT_MS` | The ACP connection deadline (above) |
| `ACP_LOG_CHUNKS` | `1`: log the size of every chunk the worker's socket sends (never its content) |

A tick that fails (the board, or a rotation the identity service refuses, whose
answer is logged) is tried again after 1 second, doubling up to a minute. The
stack sets no log rotation: the DeepSWE runner reads the model proxy's usage
from the stack's logs at the end of an attempt.

## Storage

The router keeps no database of its own. Its event rows, source cursors and
per-agent values are held by the board service (`core/board-service`), which
records them in RelataDB; `state.ts` reaches them through `POST
/router/{agent}/{operation}` with the internal secret. The completion receipts
are the router's only local state.

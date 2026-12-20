# bench_board: OLD (MySQL) against NEW (RelataDB behind the board)

Repeatable benchmark of the coordination layer: the board service, the router's event store and the database
under each. OLD is commit `b1b4a11` (board with aiomysql, router `state.ts` with mysql2, MySQL 8.4). NEW is the
working tree (the board is the only writer of RelataDB, `state.ts` is an HTTP client of the board).

**It measures the coordination layer only.** No model, no worker, no Gitea, no whole run: model quality, task
success and end-to-end run time are not measured, and the per-worker rates of the mixed load are assumptions where
stated below.

```
python3 core/scripts/bench_board/bench_board.py            # full run, about 30 minutes
python3 core/scripts/bench_board/bench_board.py --reps 2   # about 22 minutes
python3 core/scripts/bench_board/bench_board.py --smoke    # 2-3 minutes, tiny load, only checks the harness
python3 core/scripts/bench_board/bench_board.py --cleanup-only   # remove what an interrupted run left behind
```

Needs docker, node (>= 20), npm, git and python 3.9+ (standard library only). Output, in `<work>/results/`
(`--work`, default `<tmp>/agensh-bench-board`, with `<tmp>` from Python's `tempfile.gettempdir()`): `bench-board-<id>.json` (every raw cell, check and
measurement; rewritten after each lifecycle) and `bench-board-<id>.md` (the tables). Run it on an otherwise idle
machine: the numbers are only as clean as the machine, and the JSON records the load average and how many other
containers were running.

## What it does

* Takes the sources into the work directory: OLD with `git archive b1b4a11`, NEW as a copy of the working tree's
  `board-service`, `mini-router` and `docker/relata` (hashes of every file are in the JSON). Nothing is written to
  the repository.
* Builds both boards from their own Dockerfiles, and both routers outside the repo (`npm ci` with the lockfile,
  `tsc`; npm uses its own default cache unless `NPM_CACHE` is set). The driver loads each version's real
  built `dist/state.js` `EventStore`.
* For every repetition and every version it starts a fresh stack on a network of its own: the database container
  and the board container (names `agensh-bench-<run>-...`, label `agensh-bench=<run>`), runs the phases, and
  removes containers, network and volume. The order of OLD and NEW alternates by repetition. Secrets (database
  passwords, internal secret, RelataDB admin token) are random per run and go in mode-0600 env files, never on a
  command line.
* The load generator (`driver.mjs`, Node, no dependencies) runs on the host outside the containers, through the
  forwarded loopback ports, with the same code and the same request streams for both versions.

### Fairness

| | OLD | NEW |
|---|---|---|
| database | `mysql:8.4`, `--innodb-use-native-aio=0 --max-connections=1000 --innodb-buffer-pool-size=134217728` (the settings of `gen_compose_prod.py` at `b1b4a11`); MySQL's durable defaults (`innodb_flush_log_at_trx_commit=1`, `sync_binlog=1`) | `openworkbench/relata-db:v3.0.1-rc.4` with the new generator's settings (`RELATA_MEMORY_BUDGET_MB=2048`, plaintext, no encryption at rest; RelataDB's defaults otherwise; `relata-token` creates the board's key with the repo's `token.sh`) |
| board | its own Dockerfile (`python:3.13-slim`, one uvicorn process) | its own Dockerfile (same base) |
| limits | database: 2 CPUs, 4 GB; board: 2 CPUs, 4 GB (memory and swap) | the same |
| data | a named volume (a copy of a MySQL data directory initialised once per run) | a fresh named volume |

* The same agents are members of the same boards in both (`BOARD_MEMBERS_JSON`), so `/pending` looks at one board per
  agent, as in a real team.
* Warm-up before every measurement window (discarded); several repetitions; median and [min-max] reported; a ratio
  is marked `~` when under 10 % or when the ranges of the two versions overlap, `NEW WORSE` when it is worse by
  more than that.
* Both versions are asked for the same things, in the same order of cells; failed requests are counted, never
  dropped. `docker stats`-style memory is read inside the containers (`VmRSS` of every process, cgroup
  `memory.current`), CPU from the cgroup's `usage_usec` between the start and end of each measurement window.
* The generator's own CPU is recorded for every cell (`gen_cpu_cores`); if it approaches 1 core the cell is
  generator-bound, not board-bound.

Known limits: Docker Desktop runs the containers in a VM and `fsync` there is not the host's: absolute durability
cost differs from a Linux server with a local disk, the same for both. The router's `EventStore` runs in one Node
process per cell with one store per agent (a real router is one process per agent). Node on the host is
v26 where the images use Node 22. The 50,000-note stage keeps long `detail` out of the seed (every 20th note has
2 KB) so that memory differences are about notes, not blobs.

## Phases, and how each is checked

1. **Note writes**, `POST /board/w/note`, 1/8/32/128 workers, with no `detail` and with a 64 KiB `detail`
   (log-like text, different for every note; `--detail-kind random` uses random base64 instead). Checks: the
   number of notes the board stores (`grep` total) and the rows in the database equal the number acknowledged
   (plus failed requests, whose outcome is unknown); one large detail is read back whole through `/unfold`.
2. **Reads** on a board of 100, 5,000 and 50,000 notes (seeded through the API): `/pending/{agent}` with nothing new,
   `/snapshot`, `/snapshot?fresh=true`, `/board/{id}/read`, `/board/{id}/grep` (8 workers). Checks: no notices
   for a caught-up agent, grep total equals the known number of matching notes, no errors.
3. **Router event cycle**, 1/8/32/128 agents, each looping `ingest`, `nextPendingBatch`, `markBatchSending`,
   `claimShown`, `markBatchSent` through the real `EventStore`. Checks, per cycle: the batch holds exactly the
   ingested event, `markBatchSending` claimed 1, `claimShown` retired nothing; per run: a repeated event is
   refused, and the database/`/system/events/counts` holds every agent's events as `sent` exactly the number of
   times it was delivered and nothing open. **Idle polling**: 8 and 128 agents running the dispatcher's idle loop
   (one `nextPendingBatch` per second per agent) with nothing to deliver; reported with the CPU the board and
   the database use.
4. **Mixed load**, 4/32/128 workers, per worker: the dispatcher polls every 1 s and the retry sweeper runs every 30 s
   (both from `dispatcher.ts` and `main.ts`); `GET /pending` follows every MCP tool call (`notice_shim.cjs`; one call
   per 4 s assumed) and `POST /shown` when it had notices; a note every 30 s (10 % with 8 KiB detail); a turn every
   45 s (snapshot + event cycle); grep every 2 min; board read every 5 min. Everything after the first two is an
   assumption about how fast a model works, and is exponentially distributed; `--mix-human-scale 3` makes a busier
   team. Operations with fewer than 20 samples are marked.
5. **Startup and memory** at 5,000 and 50,000 notes: time from `docker start` to `/healthz` for a board restart
   (database up) and a stack restart (both stopped, database first), the time to stop, and resident memory of
   board and database after the reads and after a restart; empty-stack start. Checks: every note is still there
   after both restarts. **Crash test** (first repetition): 300 acknowledged notes, then `docker kill` of board and
   database, restart, every one must be found.

A cell that fails a check is flagged in the Markdown and the exit status is 1. A fast wrong answer is a failure.

## Reading the result

`bench-board-<id>.md` has one table per phase. In the JSON: `runs[]` (one per version, repetition and
`fresh`/`scale` stack) each with `cells[]` (`result.ops.<operation>` has `n`, `errors`, `per_s`, `p50`, `p95`,
`p99`, `mean`, `max`; `cpu` is cores used by board and database during the window), `checks[]` and `errors[]`.

## Paired mode (`--paired`)

The sequential run above varied by 10x or more between repetitions of the same configuration on a busy machine, so
most cells decided nothing. `--paired` brings up OLD, BASE (`bc700f7`, the migration as committed, from `git archive`)
and NEW (the working tree) together with the same limits (2 CPUs, 4 GB each, durable writes), loads **one at a time**,
and repeats every cell in short rounds with the order rotated (reversed every third round, so each version meets
each position). What is compared is the ratio inside one round, which a slow minute of the machine hits alike.

```
python3 core/scripts/bench_board/bench_board.py --paired            # 7 rounds, under 40 minutes
python3 core/scripts/bench_board/bench_board.py --paired --rounds 9
python3 core/scripts/bench_board/bench_board.py --paired --smoke    # 2 rounds, tiny load: checks the harness
```

Boards of 100, 5,000 and 50,000 notes are seeded once on every stack; the reads are rounds on them, and startup
and memory are measured by restarting each stack in rotated order. The three stacks need about 24 GB of
container memory at the limit (in practice a fraction). If they do not fit, lower `LIMITS`, for all three alike.

**The rule that calls a difference** (fixed before any result was read): a ratio is oriented so that above 1 means
the first of the pair is better. `BETTER` when at least 85 % of the rounds are above 1.05 and the median is above 1.10;
`WORSE` when at least 85 % are below 1/1.05 and the median is below 1/1.10; anything else is `no verdict` (rounds disagree,
or the difference is under 10 %); fewer than 5 usable rounds is `n/a`. Each cell shows the median ratio, its range, and
how many rounds lie on the median's side. The correctness checks of the sequential run are kept (notes stored ==
acknowledged, events delivered exactly once, details read back whole, crash survival, no OOM kill).

## Where NEW looked slow from reading the code (before the performance work)

Read from `core/board-service` at `bc700f7`; the paired run says what was fixed. The first, unpaired run pointed at the
`router_poll` and the 50,000-note restart; the paired run kept the first (fixed by the per-worker wait) and the second
(NEW still takes about twice as long as OLD, 1.6 s against 0.8 s), and it overturned the unpaired run's headline
numbers: the sequential run saw NEW 11.9x faster than OLD for small notes with 128 writers, but in 7 rotated rounds OLD
was 5x faster (957 against 185 requests/s, `WORSE` in 7 of 7), and the unpaired medians for 1 writer and large details
were noise as much as signal. Trust only the verdicts of a paired run.

* The writer committed on a new HTTP connection each time; it now keeps one open.
* `TeamState.durable()` waited for everything made so far; it now waits for the calling worker's own changes.
* Text fields that are never searched in the database were indexed for full-text search; they are now stored
  under `_`-prefixed names, which RelataDB does not index.
* Every render of a board worked out the dedupe and semantic keys of every note again (five regular expressions);
  each note now keeps them.
* Startup read the text of every piece of every long detail only to learn their names; it now reads their ids.
* An update replaces the row in RelataDB, so only changed fields cannot be sent; every state change of an event
  still rewrites its row.
* Startup paged each table with `WHERE id > $1 ORDER BY id LIMIT n`. RelataDB charges such a read for the whole
  table whatever its LIMIT, and a node restarted after a crash (rows on disk) refuses it with `503 memory-pressure`
  when the table is bigger than `RELATA_QUERY_INFLIGHT_MAX_BYTES` (1/8 of RAM by default): the board then could not
  start again. It now pages with `ORDER BY id LIMIT n AFTER <cursor>`, which is not charged. The benchmark runs the
  stack's real database settings, with no override.

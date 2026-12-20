# Serve shared context, the workers' messages and their event queues over HTTP.
# The state is held in memory (team_state.py) and recorded in RelataDB (relata_store.py), of which this
# service is the only writer: a request is answered once what it changed is durable.
# Turn-start snapshots and MCP notices share delivery cursors; the recent board is a view of the newest
# notes, while grep searches the complete history.

from __future__ import annotations

import asyncio
import hashlib
import ipaddress
import json
import os
import re
import secrets
import stat
import time
from contextlib import AsyncExitStack
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

from fastapi import FastAPI, Header, HTTPException, Query, Request
from pydantic import BaseModel, Field

from relata_store import RelataClient, RelataStore
from shared_lessons import SharedLessons, VALID_TYPES
from team_state import TeamState
from verifier import verify_note
import unfold as unfold_mod
import gquery

RELATA_URL = os.environ["RELATA_URL"]
LISTEN_PORT = int(os.environ.get("BOARD_LISTEN_PORT", "8660"))
_MEMBERS_ENV = os.environ.get("BOARD_MEMBERS_JSON", "").strip()
BOARD_MEMBERS: Dict[str, set] = {}
if _MEMBERS_ENV:
    try:
        BOARD_MEMBERS = {k: set(v) for k, v in json.loads(_MEMBERS_ENV).items()}
    except Exception as e:
        raise SystemExit(f"invalid BOARD_MEMBERS_JSON: {e}")

# Agents the harness may send notices to (POST /system/events): what its skills present to a worker.
SYSTEM_AGENTS = set(filter(None, os.environ.get('SYSTEM_AGENTS', '').split(',')))
# A notice names its own kind, shown to the agent; these are the board's own.
SYSTEM_EVENT_KIND = re.compile(r'[a-z][a-z0-9_]{0,31}')
RESERVED_EVENT_KINDS = ('dm', 'run_phase')

BOARD_OPERATOR = os.environ.get("BOARD_OPERATOR", "harness")

_GREP_DEFAULT_LIMIT = int(os.environ.get("BOARD_GREP_DEFAULT_LIMIT", "500"))
_GREP_MAX_LIMIT = int(os.environ.get("BOARD_GREP_MAX_LIMIT", "500"))
_GREP_MAX_TERMS = int(os.environ.get("BOARD_GREP_MAX_TERMS", "50"))

CLAIM_TTL_SECONDS = float(os.environ.get("BOARD_CLAIM_TTL_SECONDS", "3600"))

PENDING_LEASE_SECONDS = 30.0


def _relata_token() -> str:
    path = os.environ.get("RELATA_TOKEN_FILE")
    return Path(path).read_text().strip() if path else os.environ.get("RELATA_TOKEN", "")


def _storage_failed(error: BaseException) -> None:
    # Memory is ahead of the database: the next start reads what the database has.
    print(f"[board] FATAL: a change could not be recorded: {error}", flush=True)
    os._exit(1)


class State:
    # The recent view is rebuilt from the recorded notes at startup.
    def __init__(self) -> None:
        self.team: TeamState = None  # type: ignore[assignment]  # set at startup
        self.boards: Dict[str, SharedLessons] = {}
        self.run_phases: Dict[str, Dict[str, Any]] = {}
        # One short lease per agent keeps its concurrent MCP wrappers from showing the same notices.
        self.leases: Dict[str, Tuple[str, float]] = {}

    def board(self, board_id: str) -> SharedLessons:
        b = self.boards.get(board_id)
        if b is None:
            b = SharedLessons(
                task_id=board_id,
            )
            self.boards[board_id] = b
        return b

    async def snapshot_many(
        self, board_ids: List[str]
    ) -> Tuple[Dict[str, List[Dict[str, Any]]], float]:
        ordered = sorted(set(board_ids))
        # Acquire board locks in a fixed order to avoid multi-board deadlocks.
        boards = [self.board(bid) for bid in ordered]
        snaps: Dict[str, List[Dict[str, Any]]] = {}
        async with AsyncExitStack() as stack:
            for b in boards:
                await stack.enter_async_context(b._lock)
            at = time.time()
            for bid, b in zip(ordered, boards):
                snaps[bid] = list(b._entries)
                phase = self.run_phases.get(bid)
                if phase and all(_gist_id(e) != _gist_id(phase) for e in snaps[bid]):
                    snaps[bid].append(phase)
        return snaps, at

    def hydrate(self) -> None:
        # Replay admission rules so patch replacement and failure status survive restarts.
        earliest: Dict[str, float] = {}
        for gist in self.team.gists:
            board_id = gist["board_id"]
            earliest[board_id] = min(earliest.get(board_id, float("inf")), gist["ts_epoch"])
            entry = {
                "ts": gist["ts_epoch"],
                "thread_id": gist["thread_id"],
                "type": gist["type"],
                "content": gist["content"],
                "delegation_id": gist.get("delegation_id"),
                "_expires_at": gist.get("expires_at"),
                "_label": f"G{gist['id']}",
                "_has_detail": bool(gist.get("detail")),
            }
            self.board(board_id)._admit(entry)
            if _is_run_phase(entry):
                self.run_phases[board_id] = entry

        for bid, ts0 in earliest.items():
            b = self.boards.get(bid)
            if b is not None:
                b._start_time = min(b._start_time, ts0)


STATE = State()


class NoteIn(BaseModel):
    thread_id: str = Field(..., description="Agent identity, e.g. 'pbench-worker3'")
    type: str = Field(..., description="A note (FACT/OBSERVED/FAIL/CLAIM/PATCH_SUMMARY/SUGGESTION) or a worker lifecycle event")
    turn_id: Optional[str] = Field(None, max_length=96)
    content: str
    delegation_id: Optional[str] = Field(None, max_length=128)
    ttl_seconds: Optional[float] = None
    # Kept in memory for the run and relayed to the skills whole: bounded well inside their 16 MiB.
    detail: Optional[str] = Field(None, max_length=1 << 20)


class SystemEventIn(BaseModel):
    event_id: str = Field(..., min_length=1, max_length=255)
    agents: List[str]
    kind: str
    summary: str
    # raw.prompt: the notice is the agent's next prompt, alone and as written, never shown mid-turn.
    raw: Dict[str, Any] = Field(default_factory=dict)


class MessageIn(BaseModel):
    thread_id: str = Field(..., description="The sender's agent identity")
    to: List[str] = Field(..., min_length=1, max_length=16)
    content: str = Field(..., min_length=1, max_length=16_000)
    message_id: Optional[str] = Field(None, min_length=1, max_length=96, pattern=r"^[A-Za-z0-9._:-]+$")


class KickoffIn(BaseModel):
    agent: str
    account: str = Field(..., min_length=1, max_length=128)
    turn_id: str = Field(..., min_length=1, max_length=96)
    content: str = Field(..., min_length=1, max_length=1 << 20)


class NoteOut(BaseModel):
    status: str
    reason: Optional[str] = None
    gist_id: Optional[int] = None
    label: Optional[str] = None


def _same_secret(given: str, expected: str) -> bool:
    # As bytes: compare_digest refuses text outside ASCII, which a header may carry.
    return secrets.compare_digest(given.encode(), expected.encode())


def _system_auth(x_internal_auth: str) -> None:
    auth = os.environ.get('SECRET_SERVICE_INTERNAL_AUTH')
    if not auth or not _same_secret(x_internal_auth, auth):
        raise HTTPException(status_code=401, detail='system authentication required')


def _operator_auth(request: Request, x_internal_auth: str) -> None:
    """The operator identity belongs to the harness alone. Its skills hold the internal secret (they
    reach the board through the relay in the identity service's container), and a caller inside
    this container is the host's operator. Workers have neither."""
    client = request.client.host if request.client else ''
    try:
        local = ipaddress.ip_address(client).is_loopback
    except ValueError:
        local = False
    if not local:
        _system_auth(x_internal_auth)


def _authorize(agent: str, board_id: str, request: Request, x_internal_auth: str = '') -> None:
    # A member's identity is the caller's word within the private service network; the operator's is not.
    if agent == BOARD_OPERATOR:
        _operator_auth(request, x_internal_auth)
        return
    if not BOARD_MEMBERS:
        return
    members = BOARD_MEMBERS.get(board_id)
    if members is None:
        raise HTTPException(status_code=404, detail=f"unknown board {board_id}")
    if agent not in members:
        raise HTTPException(
            status_code=403,
            detail=f"agent {agent!r} is not a member of board {board_id!r}",
        )


def _is_run_phase(entry: Dict[str, Any]) -> bool:
    return (entry.get('thread_id') == BOARD_OPERATOR
            and entry.get('type') == 'FACT'
            and entry.get('delegation_id') == 'run-phase')


def _run_phase_text(board_id: str, entry: Dict[str, Any]) -> str:
    gist = STATE.team.gist(_gist_id(entry))
    return (gist or {}).get("detail") or entry["content"]


def _with_run_phase(board_id: str, rendered: str, phase: Optional[Dict[str, Any]]) -> str:
    if not phase:
        return rendered
    return ('==== RUN PHASE ====\n' + _run_phase_text(board_id, phase)
            + '\n==== END RUN PHASE ====\n\n' + rendered)


def _phase_cursor_key(board_id: str) -> str:
    # Reuse durable cursor storage with a separate namespace. A pinned phase
    # must never advance past ordinary notes omitted by the render window.
    return 'phase-' + hashlib.sha256(board_id.encode()).hexdigest()[:32]


def _queue_run_phase(board_id: str, entry: Dict[str, Any]) -> None:
    """Queue a newly pinned phase for the board's started members, so an idle worker's router starts a turn.

    A member that has not started a turn, its kickoff still ahead, is not woken by the phase. /pending
    never lists these events: the shim shows the pinned phase itself, and showing it,
    mid-turn or at a turn start, retires them (TeamState.retire_run_phase).
    """
    now = int(time.time() * 1000)
    event_id = f"run-phase:{_gist_id(entry)}"
    summary = (entry["content"] + ". The reminder is pinned under RUN PHASE at the top of "
               f"the shared context and of {unfold_mod.MCP_BOARD}board_read.")
    for agent in sorted(BOARD_MEMBERS.get(board_id, ())):
        if STATE.team.started(agent):
            payload = dict(event_id=event_id, source='system', target_agent=agent, kind='run_phase',
                summary=summary, observed_at=now, raw=dict(board_id=board_id, gist_id=_gist_id(entry)))
            STATE.team.add_event(agent, 'system', event_id, payload, now)


def _publish_marker(marker: Path, value: Dict[str, Any]) -> None:
    """Write a small record into a worker's socket directory. That directory is the worker's, so the
    record is created under an unused name and renamed into place: a link the worker left at either
    name is replaced, never followed."""
    directory = os.open(marker.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        temporary = f".{marker.name}.{secrets.token_hex(4)}.tmp"
        descriptor = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o644,
                             dir_fd=directory)
        try:
            with os.fdopen(descriptor, "w") as output:
                json.dump(value, output)
            os.replace(temporary, marker.name, src_dir_fd=directory, dst_dir_fd=directory)
        except BaseException:
            try:
                os.unlink(temporary, dir_fd=directory)
            except FileNotFoundError:
                pass
            raise
    finally:
        os.close(directory)


# The turn record is small; the file is the worker's, so more than this is not one.
TURN_FILE_LIMIT = 1 << 16


def _current_turn(agent: str) -> Optional[Dict[str, Any]]:
    """The worker's current turn, else None. The file is in the worker's own directory and read on the board's
    only event loop: it is opened without following a link and without waiting, and only a small regular
    file holding a turn is one."""
    root = Path(os.environ.get('BOARD_ACP_ROOT', '/data/acp')).resolve()
    worker = root / agent
    if worker.parent != root:
        raise HTTPException(status_code=400, detail='invalid worker identity')
    try:
        descriptor = os.open(worker / 'current-turn.json', os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except OSError:
        return None
    try:
        if not stat.S_ISREG(os.fstat(descriptor).st_mode):
            return None
        data = os.read(descriptor, TURN_FILE_LIMIT + 1)
    except OSError:
        return None
    finally:
        os.close(descriptor)
    try:
        current = json.loads(data) if len(data) <= TURN_FILE_LIMIT else None
    except ValueError:
        return None
    if not isinstance(current, dict) or not isinstance(current.get('turn_id'), str):
        return None
    return current


def _gist_id(entry: Dict[str, Any]) -> int:
    lab = entry.get("_label")
    if isinstance(lab, str) and lab.startswith("G") and lab[1:].isdigit():
        return int(lab[1:])
    return 0


def _notice_gist(notice: Dict[str, Any]) -> int:
    """The note a notice shows ("g12" or "p12"), 0 for an event's or an index's."""
    ident = str(notice["id"])
    return int(ident[1:]) if ident[:1] in ("g", "p") and ident[1:].isdigit() else 0


def _agent_boards(agent: str) -> List[str]:
    if not BOARD_MEMBERS:
        return list(STATE.boards.keys())
    return [bid for bid, members in BOARD_MEMBERS.items() if agent in members]


def _require_queue(agent: str) -> None:
    # Only a board's members and the harness's recipients have notices; no other name has a queue.
    known = SYSTEM_AGENTS.union(*BOARD_MEMBERS.values())
    if known and agent not in known:
        raise HTTPException(status_code=403, detail=f"agent {agent!r} has no notice queue")


def _claim_pending_lease(agent: str) -> Optional[str]:
    # One short lease prevents simultaneous MCP wrappers from draining the same notices.
    now = time.monotonic()
    held = STATE.leases.get(agent)
    if held is not None and held[1] > now:
        return None
    token = secrets.token_hex(16)
    STATE.leases[agent] = (token, now + PENDING_LEASE_SECONDS)
    return token


def _release_pending_lease(agent: str, token: str) -> None:
    # An expired holder cannot release a newer wrapper's lease.
    if STATE.leases.get(agent, ("", 0.0))[0] == token:
        del STATE.leases[agent]


app = FastAPI(title="agensh-board", version="0.1.0")


@app.on_event("startup")
async def _startup() -> None:
    client = RelataClient(RELATA_URL, _relata_token())
    until = time.monotonic() + float(os.environ.get("RELATA_START_SECONDS", "120"))
    while not await asyncio.to_thread(client.ready):
        if time.monotonic() > until:
            raise SystemExit(f"board: RelataDB at {RELATA_URL} is not ready")
        await asyncio.sleep(0.5)
    store = RelataStore(client, _storage_failed)
    team = TeamState(store)
    await asyncio.to_thread(team.load)
    STATE.team = team
    STATE.hydrate()
    store.start()


@app.on_event("shutdown")
async def _shutdown() -> None:
    if STATE.team is not None:
        await STATE.team.store.close()


@app.post("/system/events")
async def post_system_event(event: SystemEventIn, x_internal_auth: str = Header('')) -> Dict[str, Any]:
    # A system notice joins each recipient's durable event queue: its router delivers it between turns, and the
    # notice shim mid-turn through /pending. Only the harness holds the internal secret.
    _system_auth(x_internal_auth)
    if not event.agents or set(event.agents) - SYSTEM_AGENTS:
        raise HTTPException(status_code=400, detail='unknown system event recipient')
    if SYSTEM_EVENT_KIND.fullmatch(event.kind) is None or event.kind in RESERVED_EVENT_KINDS:
        raise HTTPException(status_code=400, detail='unsupported system event kind')
    now = int(time.time() * 1000)
    for agent in sorted(set(event.agents)):
        payload = dict(event_id=event.event_id, source='system', target_agent=agent,
            kind=event.kind, summary=event.summary, observed_at=now, raw=event.raw)
        STATE.team.add_event(agent, 'system', event.event_id, payload, now)
    await STATE.team.durable()
    return {'queued': len(set(event.agents))}



@app.post("/system/kickoff")
async def post_system_kickoff(kickoff: KickoffIn, x_internal_auth: str = Header('')) -> Dict[str, Any]:
    """Start a worker account's session with its task. The message is bound to the account, so that it waits
    for a router that is still to start for it; a repeated call answers as the first did."""
    _system_auth(x_internal_auth)
    _require_queue(kickoff.agent)
    event_id = f"kickoff:{kickoff.account}:{kickoff.turn_id}"
    now = int(time.time() * 1000)
    payload = dict(event_id=event_id, source='board', target_agent=kickoff.agent, kind='dm', observed_at=now,
        summary=f"{BOARD_OPERATOR}: {kickoff.content}", raw=dict(kickoff=True, worker_account=kickoff.account))
    payload['raw']['from'] = BOARD_OPERATOR
    if STATE.team.add_event(kickoff.agent, 'board', event_id, payload, now) is not None:
        STATE.team.set_value(kickoff.agent, event_id, event_id, now)
    await STATE.team.durable()
    recorded = STATE.team.value(kickoff.agent, event_id)
    return {'event_id': event_id, 'created_at': recorded[1] if recorded else now}


@app.get("/system/events/counts")
async def get_system_event_counts(request: Request, x_internal_auth: str = Header('')) -> Dict[str, Any]:
    """How many events each agent has in each state, for the runner's status report."""
    _operator_auth(request, x_internal_auth)
    return {'counts': STATE.team.counts()}


@app.get("/system/queue/{agent}")
async def get_system_queue(agent: str, x_internal_auth: str = Header('')) -> Dict[str, Any]:
    """How many events are still to be delivered to an agent's current account, for the harness."""
    _system_auth(x_internal_auth)
    account = (_current_turn(agent) or {}).get('username')
    return {'agent': agent, 'pending': STATE.team.waiting(agent, account)}


@app.get("/system/board/{board_id}/newest")
async def get_system_newest(board_id: str, thread: str = Query(...), x_internal_auth: str = Header('')) -> Dict[str, Any]:
    """The number of the newest note an agent has on a board (0 without one), for the harness."""
    _system_auth(x_internal_auth)
    newest = next((gist["id"] for gist in reversed(STATE.team.gists)
                   if gist["board_id"] == board_id and gist["thread_id"] == thread), 0)
    return {'board_id': board_id, 'thread': thread, 'gist_id': newest}


@app.get("/system/board/{board_id}/entries")
async def get_system_entries(board_id: str, after: int = 0, limit: int = 200,
                             x_internal_auth: str = Header('')) -> Dict[str, Any]:
    """The entries a board received after one, oldest first, for the harness: they trigger its skills."""
    _system_auth(x_internal_auth)
    wanted, rows = max(1, min(500, int(limit))), []
    gists = STATE.team.gists
    for gist in gists[max(0, int(after) + 1 - gists[0]["id"]) if gists else 0:]:
        if gist["board_id"] == board_id:
            rows.append(dict(id=gist["id"], thread=gist["thread_id"], type=gist["type"], content=gist["content"],
                             detail=gist.get("detail"), at_ms=int(gist["ts_epoch"] * 1000)))
            if len(rows) == wanted:
                break
    return {'board_id': board_id, 'entries': rows}


@app.get("/pending/{agent}")
async def get_pending(agent: str, limit: int = 50) -> Dict[str, Any]:
    # Only new DM posts, the harness's notices and peer gists use this path; edits/reactions stay queued,
    # and so does a notice that is to be the agent's next prompt (raw.prompt).
    _require_queue(agent)
    lease_token = _claim_pending_lease(agent)
    if lease_token is None:
        return {"agent": agent, "notices": []}

    account = (_current_turn(agent) or {}).get('username')
    cursors = {bid: STATE.team.board_cursor(agent, bid) for bid in _agent_boards(agent)}
    now_ts = time.time()
    notices: List[Dict[str, Any]] = [
        {"id": f"e{event['id']}", "text": str(event["payload"]["summary"])}
        for event in STATE.team.unshown(agent, account, max(1, min(200, int(limit))))
        if event["payload"].get("summary")]

    for bid, cursor in cursors.items():
        try:
            snap = list(STATE.board(bid)._entries)
        except Exception:
            continue
        fresh = [e for e in snap if not _is_run_phase(e)
                 and _gist_id(e) > cursor and e.get("thread_id") != agent]
        phase = STATE.run_phases.get(bid)
        if phase and _gist_id(phase) > STATE.team.board_cursor(agent, _phase_cursor_key(bid)):
            fresh.append(phase)
        fresh.sort(key=_gist_id)
        b = STATE.board(bid)
        rendered: List[Dict[str, Any]] = []
        for e in fresh:
            try:
                line = _run_phase_text(bid, e) if _is_run_phase(e) else b.format_entry_line(e, now_ts)
            except Exception:
                break
            prefix = "p" if _is_run_phase(e) else "g"
            notices.append({"id": f"{prefix}{_gist_id(e)}", "text": line})
            rendered.append(e)

        try:
            idx = unfold_mod.render_index(rendered)
        except Exception:
            idx = ""
        if idx:
            notices.append({"id": f"bx-{bid}", "text": idx})

    if not notices:
        _release_pending_lease(agent, lease_token)
        return {"agent": agent, "notices": []}
    # What is shown is durable first: the agent's own events, and the notes (a crash must not take back what was read).
    await STATE.team.durable(agent, [number for number in map(_notice_gist, notices) if number])
    return {"agent": agent, "notices": notices, "lease_token": lease_token}


@app.post("/shown/{agent}")
async def post_shown(agent: str, body: Dict[str, Any]) -> Dict[str, Any]:
    """Record which notices the shim rendered into a tool result.

    Fire-and-forget from the shim's side: a lost ack costs one duplicate
    notice, whereas blocking the tool call would cost the agent a step.
    A retried report changes nothing.
    """
    _require_queue(agent)
    raw = (body or {}).get("ids", [])
    lease_token = (body or {}).get("lease_token")
    if not isinstance(lease_token, str) or re.fullmatch(r"[0-9a-f]{32}", lease_token) is None:
        lease_token = None
    # The id is namespaced so one report can carry both sources:
    #   "e123" -> an events row, marked as shown, which the router's tick retires
    #   "g456" -> a board gist, retired by advancing this agent's board cursor
    #   "p789" -> a pinned run phase, with its independent delivery cursor
    # Bare digits are accepted as event ids for compatibility with older shims.
    event_ids: List[int] = []
    gist_ids: List[int] = []
    phase_ids: List[int] = []
    for i in raw:
        s = str(i)
        if s.startswith("p") and s[1:].isdigit():
            phase_ids.append(int(s[1:]))
        elif s.startswith("g") and s[1:].isdigit():
            gist_ids.append(int(s[1:]))
        elif s.startswith("e") and s[1:].isdigit():
            event_ids.append(int(s[1:]))
        elif s.lstrip("-").isdigit():
            event_ids.append(int(s))
    if not event_ids and not gist_ids and not phase_ids:
        return {"recorded": 0}
    STATE.team.mark_shown(agent, event_ids)
    # Gist ids are global, but cursors are per board. Resolve each ack to its
    # actual board rather than pushing every board to the global maximum;
    # otherwise a temporarily unreadable board can lose lower-numbered gists.
    allowed = set(_agent_boards(agent))
    for number in gist_ids + phase_ids:
        gist = STATE.team.gist(number)
        if gist is None or gist["board_id"] not in allowed:
            continue
        bid = gist["board_id"]
        if _is_run_phase(gist):
            STATE.team.advance_board_cursor(agent, _phase_cursor_key(bid), number)
            STATE.team.retire_run_phase(agent, bid, number)
        elif number in gist_ids:
            STATE.team.advance_board_cursor(agent, bid, number)
    await STATE.team.durable(agent, gist_ids + phase_ids)
    if lease_token is not None:
        # Token matching protects a newer post-expiry owner.
        _release_pending_lease(agent, lease_token)
    return {"recorded": len(event_ids) + len(gist_ids) + len(phase_ids)}



@app.get("/healthz")
async def healthz() -> Dict[str, Any]:
    return {"ok": True, "boards": list(STATE.boards.keys())}


@app.post("/board/{board_id}/note", response_model=NoteOut)
async def post_note(board_id: str, note: NoteIn, request: Request, x_internal_auth: str = Header('')) -> NoteOut:
    _authorize(note.thread_id, board_id, request, x_internal_auth)
    clean, status = verify_note({"type": note.type, "content": note.content})
    if clean is None:
        return NoteOut(status="rejected", reason=status)
    try:
        # Text the database cannot store (a lone surrogate, say) would fail every later read of the board.
        clean["content"].encode("utf-8")
        (note.detail or "").encode("utf-8")
    except UnicodeEncodeError:
        return NoteOut(status="rejected", reason="invalid-text")
    marker = None
    if clean["type"] in ("PATCH_SUMMARY", "RETIRE"):
        root = Path(os.environ.get('BOARD_ACP_ROOT', '/data/acp')).resolve()
        worker = root / note.thread_id
        if worker.parent != root:
            raise HTTPException(status_code=400, detail="invalid worker identity")
        current = _current_turn(note.thread_id)
        if current:
            turn_id = current["turn_id"]
            if note.turn_id is not None and note.turn_id != turn_id:
                return NoteOut(status="rejected", reason="stale-worker-session")
            if not re.fullmatch(r"[A-Za-z0-9.-]+", turn_id):
                raise HTTPException(status_code=400, detail="invalid worker turn")
            # A RETIRE is published to the worker's bridge, which ends the generation on it.
            if clean["type"] == "RETIRE":
                marker = worker / (turn_id + ".retire.json")
        elif clean["type"] == "RETIRE":
            return NoteOut(status="rejected", reason="no-active-worker-session")
    b = STATE.board(board_id)
    # Admission, the number and the view change in one step of the event loop, so notes keep one order.
    entry = b.prepare(
        thread_id=note.thread_id,
        type=clean["type"],
        content=clean["content"],
        delegation_id=note.delegation_id,
        ttl_seconds=(
            note.ttl_seconds
            if note.ttl_seconds is not None
            else (CLAIM_TTL_SECONDS if clean["type"] == "CLAIM" else None)
        ),
    )
    if entry is None:
        return NoteOut(status="rejected", reason="admission-filter")
    gid = STATE.team.add_gist(board_id, entry, note.detail)
    entry["_label"] = f"G{gid}"
    entry["_has_detail"] = bool(note.detail)
    b._admit(entry)
    if _is_run_phase(entry):
        STATE.run_phases[board_id] = entry
        _queue_run_phase(board_id, entry)
    await STATE.team.durable()
    if marker:
        _publish_marker(marker, {"gist_id": gid, "board_id": board_id, "admitted_at_ms": int(time.time() * 1000)})
    return NoteOut(status="admitted", gist_id=gid, label=f"G{gid}")


@app.post("/board/{board_id}/message")
async def post_message(board_id: str, message: MessageIn, request: Request,
                       x_internal_auth: str = Header('')) -> Dict[str, Any]:
    """A direct message to members of the board: each gets it inside its current turn, or as its next one."""
    _authorize(message.thread_id, board_id, request, x_internal_auth)
    members = BOARD_MEMBERS.get(board_id, set())
    unknown = sorted(set(message.to) - members)
    if unknown:
        raise HTTPException(status_code=400, detail=f"not members of the board: {', '.join(unknown)}")
    if message.thread_id in message.to:
        raise HTTPException(status_code=400, detail="a message to yourself reaches nobody")
    try:
        message.content.encode("utf-8")
    except UnicodeEncodeError:
        raise HTTPException(status_code=400, detail="invalid text")
    now = int(time.time() * 1000)
    event_id = f"message:{message.thread_id}:{message.message_id or secrets.token_hex(12)}"
    for agent in sorted(set(message.to)):
        payload = dict(event_id=event_id, source='board', target_agent=agent, kind='dm', observed_at=now,
            summary=f"{message.thread_id} in DM: {' '.join(message.content.split())}", raw={'from': message.thread_id})
        STATE.team.add_event(agent, 'board', event_id, payload, now)
    await STATE.team.durable()
    return {"status": "sent", "to": sorted(set(message.to))}


@app.get("/board/{board_id}/read")
async def get_read(
    board_id: str,
    request: Request,
    viewer: str = Query(..., description="Agent identity of the reader"),
    x_internal_auth: str = Header(''),
) -> Dict[str, Any]:
    _authorize(viewer, board_id, request, x_internal_auth)
    board = STATE.board(board_id)
    entries = [e for e in await board.read() if not _is_run_phase(e)]
    rendered = board.format_for_prompt(entries)
    index = unfold_mod.render_index(entries)
    if index:
        rendered += "\n\n" + index
    return {"board_id": board_id, "rendered": _with_run_phase(board_id, rendered, STATE.run_phases.get(board_id))}


@app.post("/board/{board_id}/lifecycle")
async def post_lifecycle(board_id: str, request: Request, viewer: str = Query(...),
                         x_internal_auth: str = Header('')) -> Dict[str, Any]:
    _authorize(viewer, board_id, request, x_internal_auth)
    out_dir = Path(os.environ.get("BOARD_LIFECYCLE_DIR", "/data/lifecycle"))
    path = out_dir / f"{board_id}.jsonl"
    root = os.path.realpath(out_dir)
    # Resolve symlinks before creating anything so exports stay under the configured root.
    destination = os.path.realpath(path)
    if destination == root or not destination.startswith(os.path.join(root, "")):
        raise HTTPException(status_code=400, detail="lifecycle path outside export directory")
    out_dir.mkdir(parents=True, exist_ok=True)
    await STATE.board(board_id).write_lifecycle_summary(Path(destination))
    return {"board_id": board_id, "path": str(path)}


@app.get("/board/{board_id}/read_all")
async def get_read_all(board_id: str, request: Request, viewer: str = Query(...),
                       x_internal_auth: str = Header('')) -> Dict[str, Any]:
    _authorize(viewer, board_id, request, x_internal_auth)
    b = STATE.board(board_id)
    entries = await b.read_all()
    return {"board_id": board_id, "count": len(entries), "entries": entries}


@app.get("/board/{board_id}/grep")
async def get_grep(
    board_id: str,
    request: Request,
    viewer: str = Query(..., description="Agent identity of the reader"),
    words: str = Query(
        "",
        description="Optional boolean expression: '|' OR, '&' AND, '()' grouping. "
                    "e.g. (parser|lexer)&crash. Omit to filter by type alone; "
                    "at least one of words/types is required.",
    ),
    limit: int = Query(_GREP_DEFAULT_LIMIT, ge=1, le=_GREP_MAX_LIMIT),
    types: str = Query("", description="Optional type filter, '|' separated (e.g. FAIL|FACT)"),
    x_internal_auth: str = Header(''),
) -> Dict[str, Any]:
    _authorize(viewer, board_id, request, x_internal_auth)

    node = None
    if (words or "").strip():
        try:
            node = gquery.parse(words)
        except gquery.QueryError as e:
            raise HTTPException(status_code=400, detail=f"bad `words` expression: {e}")
        n_terms = gquery.count_terms(node)
        if n_terms > _GREP_MAX_TERMS:
            raise HTTPException(
                status_code=400,
                detail=f"`words` has {n_terms} terms; the limit is {_GREP_MAX_TERMS}",
            )

    try:
        type_filter = gquery.parse_type_list(types, VALID_TYPES)
    except gquery.QueryError as e:
        raise HTTPException(status_code=400, detail=f"bad `types` filter: {e}")

    if node is None and not type_filter:
        raise HTTPException(
            status_code=400,
            detail="provide words and/or types; both empty would return the whole board",
        )

    matches = [gist for gist in STATE.team.gists
               if gist["board_id"] == board_id and (not type_filter or gist["type"] in type_filter)
               and (node is None or gquery.matches(node, gist["content"]))]
    total = len(matches)
    rows = matches[-int(limit):]

    entries = [
        {
            "id": int(r["id"]),
            "label": f"G{int(r['id'])}",
            "thread_id": r["thread_id"],
            "type": r["type"],
            "content": r["content"],
            "delegation_id": r.get("delegation_id"),
            "ts_epoch": float(r["ts_epoch"]) if r.get("ts_epoch") is not None else None,
        }
        for r in rows
    ]

    b = STATE.board(board_id)
    render_entries = [
        {
            "ts": float(r["ts_epoch"]) if r.get("ts_epoch") is not None else 0.0,
            "thread_id": r["thread_id"],
            "type": r["type"],
            "content": r["content"],
            "delegation_id": r.get("delegation_id"),
            "_expires_at": None,
            "_label": f"G{int(r['id'])}",
            "_has_detail": bool(r.get("detail")),
        }
        for r in rows
    ]
    try:
        rendered = b.format_for_prompt(render_entries, history=True)
        idx = unfold_mod.render_index(render_entries)
        if idx:
            rendered = rendered + "\n\n" + idx
    except Exception:
        rendered = ""
    out: Dict[str, Any] = {
        "board_id": board_id,
        "words": words,
        "total": total,
        "returned": len(entries),
        "truncated": total > len(entries),
        "rendered": rendered,
        "entries": entries,
    }
    return out


@app.get("/snapshot")
async def get_snapshot(
    request: Request,
    viewer: str = Query(..., description="Agent identity of the reader"),
    boards: str = Query(..., description="Comma-separated board ids"),
    fresh: bool = Query(False, description="Include previously delivered notes for a fresh session"),
    x_internal_auth: str = Header(''),
) -> Dict[str, Any]:
    board_ids = [b.strip() for b in (boards or "").split(",") if b.strip()]
    if not board_ids:
        raise HTTPException(status_code=400, detail="boards must be non-empty")
    for bid in board_ids:
        _authorize(viewer, bid, request, x_internal_auth)

    snaps, at = await STATE.snapshot_many(board_ids)
    # Turn starts consume unread gists; explicit board_read returns the live view.
    out: Dict[str, Any] = {}
    shown: List[int] = []
    for bid in board_ids:
        b = STATE.board(bid)
        phase = STATE.run_phases.get(bid)
        snap = [e for e in snaps[bid] if not _is_run_phase(e)]
        if not fresh:
            _cur = STATE.team.board_cursor(viewer, bid)
            snap = [e for e in snap if _gist_id(e) > _cur]
        entries = b._select_entries(snap)
        rendered = b.format_for_prompt(entries)
        idx = unfold_mod.render_index(entries)
        if idx:
            rendered = rendered + "\n\n" + idx
        out[bid] = {"rendered": _with_run_phase(bid, rendered, phase)}

        # Past every note this snapshot considered: one it folded into another or left out as an
        # expired claim is not news at the next turn either.
        newest = max((_gist_id(e) for e in snap), default=0)
        shown.append(newest)
        STATE.team.advance_board_cursor(viewer, bid, newest)
        if phase:
            shown.append(_gist_id(phase))
            STATE.team.advance_board_cursor(viewer, _phase_cursor_key(bid), _gist_id(phase))
            STATE.team.retire_run_phase(viewer, bid, _gist_id(phase))
    # The viewer's cursor and the notes it passes are durable before the answer: a crash cannot give a number
    # again to another note that the cursor would then skip.
    await STATE.team.durable(viewer, shown)
    return {"viewer": viewer, "snapshot_at": at, "boards": out}


@app.get("/board/{board_id}/unfold")
async def get_unfold(
    board_id: str,
    request: Request,
    viewer: str = Query(...),
    labels: str = Query(..., description="Comma-separated gist labels, e.g. G12,G7"),
    x_internal_auth: str = Header(''),
) -> Dict[str, Any]:
    _authorize(viewer, board_id, request, x_internal_auth)
    requested = [label for label in labels.split(",") if label.strip()]
    if not requested:
        raise HTTPException(status_code=400, detail="labels must be non-empty")
    details: Dict[int, str] = {}
    for label in requested:
        gist = STATE.team.gist(unfold_mod.parse_label(label) or 0)
        if gist is not None and gist["board_id"] == board_id and gist.get("detail"):
            details[gist["id"]] = gist["detail"]
    return {"board_id": board_id, **unfold_mod.unfold(requested, details)}


# ---- The routers' store: each worker's router queues its events here and records their delivery. ----

def _events_out(events: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    return [dict(id=event["id"], payload=event["payload"], state=event["state"]) for event in events]


def _value_in(value: Any) -> Optional[Tuple[str, int]]:
    return None if value is None else (str(value["value"]), int(value["updated_at"]))


def _value_out(value: Optional[Tuple[str, int]]) -> Optional[Dict[str, Any]]:
    return None if value is None else dict(value=value[0], updated_at=value[1])


def _ids(call: Dict[str, Any]) -> List[int]:
    return [int(number) for number in call["ids"]]


def _started(agent: str, now: int) -> Dict[str, Any]:
    started, age_ms = STATE.team.session_started(agent, now)
    return dict(started=started, age_ms=age_ms)


# operation -> (agent, its arguments, the time in ms) -> result
ROUTER_OPERATIONS: Dict[str, Callable[[str, Dict[str, Any], int], Any]] = {
    "ingest": lambda agent, call, now: STATE.team.add_event(
        agent, str(call["event"]["source"]), str(call["event"]["event_id"]), dict(call["event"]), now),
    "next_batch": lambda agent, call, now: _events_out(STATE.team.next_batch(agent, call.get("account"), int(call["limit"]))),
    "direct_messages": lambda agent, call, now: _events_out(STATE.team.direct_messages(agent)),
    "sending": lambda agent, call, now: STATE.team.mark_sending(agent, _ids(call), str(call["batch_id"])),
    "sent": lambda agent, call, now: STATE.team.mark_sent(agent, str(call["batch_id"]), int(call["sent_at"])),
    "failed": lambda agent, call, now: STATE.team.mark_failed(agent, _ids(call), str(call["error"]), now),
    "claim_shown": lambda agent, call, now: STATE.team.claim_shown(agent, _ids(call), now),
    "claim_retries": lambda agent, call, now: _events_out(
        STATE.team.claim_retries(agent, call.get("account"), int(call["limit"]))),
    "in_flight": lambda agent, call, now: STATE.team.in_flight(agent),
    "deliver_again": lambda agent, call, now: STATE.team.deliver_again(agent, _ids(call), str(call["reason"]), now),
    "reset": lambda agent, call, now: STATE.team.reset_queue(
        agent, str(call["account"]), int(call["since_ms"]), [str(board) for board in call["boards"]], now),
    "session": lambda agent, call, now: _started(agent, now),
    "get_cursor": lambda agent, call, now: STATE.team.cursor(agent, "source:" + str(call["source"])),
    "set_cursor": lambda agent, call, now: STATE.team.set_cursor(agent, "source:" + str(call["source"]), str(call["cursor"])),
    "get_value": lambda agent, call, now: _value_out(STATE.team.value(agent, str(call["name"]))),
    "replace_value": lambda agent, call, now: STATE.team.replace_value(
        agent, str(call["name"]), str(call["value"]), _value_in(call.get("previous")), now),
}


@app.post("/router/{agent}/{operation}")
async def post_router(agent: str, operation: str, call: Dict[str, Any], x_internal_auth: str = Header('')) -> Dict[str, Any]:
    _system_auth(x_internal_auth)
    _require_queue(agent)
    run = ROUTER_OPERATIONS.get(operation)
    if run is None:
        raise HTTPException(status_code=404, detail=f"unknown operation {operation!r}")
    try:
        result = run(agent, call, int(time.time() * 1000))
    except (KeyError, TypeError, ValueError) as error:
        raise HTTPException(status_code=400, detail=f"bad {operation} call: {error!r}")
    # Only this agent's changes (and the earlier ones the queue holds before them): an idle poll waits for no one.
    await STATE.team.durable(agent)
    return {"result": result}


if __name__ == "__main__":
    import uvicorn
    # No proxy stands in front of the board: the peer address is the caller's, whatever headers it sends.
    uvicorn.run(app, host="0.0.0.0", port=LISTEN_PORT, log_level="info", proxy_headers=False)

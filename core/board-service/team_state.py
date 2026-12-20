# The team's coordination state: each worker's event queue, cursors and small values, and the board's notes.
#
# It is held in memory and recorded in RelataDB (relata_store.py). Every method changes memory and queues the
# rows in one step of the event loop, so no two requests see or make half a change; the caller awaits
# durable() before it answers. Events move pending -> sending -> sent, with bounded retries after failures.

from __future__ import annotations

import json
import time
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple

from relata_store import BLOB_TABLE, RelataStore

EVENTS, GISTS, CURSORS, VALUES = "AgenshEvent", "AgenshGist", "AgenshCursor", "AgenshValue"
MAX_ATTEMPTS = 5
RETRY_BACKOFF_MS = (1_000, 5_000, 30_000, 120_000)
_EVENT_FIELDS = ("agent", "source", "dedup_key", "state", "attempts", "created_at", "sent_at", "acked_at",
                 "batch_id", "next_retry_at", "last_error")


def retry_backoff_ms(attempts: int) -> int:
    return RETRY_BACKOFF_MS[min(max(int(attempts), 1), len(RETRY_BACKOFF_MS)) - 1]


def _key(number: int) -> str:
    # Zero-padded, so that the order of the keys is the order of the numbers.
    return f"{number:016d}"


def _raw(payload: Dict[str, Any]) -> Dict[str, Any]:
    raw = payload.get("raw")
    return raw if isinstance(raw, dict) else {}


def is_prompt(event: Dict[str, Any]) -> bool:
    """A notice the harness sends as the agent's next prompt: delivered alone, before other events."""
    return event["source"] == "system" and _raw(event["payload"]).get("prompt") is True


def is_for(event: Dict[str, Any], account: Optional[str]) -> bool:
    """Whether an event is for the account that holds its slot: one bound to another account is not."""
    bound = _raw(event["payload"]).get("worker_account")
    return not bound or not account or bound == account


class TeamState:
    def __init__(self, store: RelataStore, monotonic: Callable[[], float] = time.monotonic) -> None:
        self.store = store
        # The number of the last queued change of each agent's events, cursors and values, whoever made it: what an
        # answer about that agent waits for. A note carries its own number in gist["_seq"].
        self._seq: Dict[str, int] = {}
        self._monotonic = monotonic
        self.gists: List[Dict[str, Any]] = []
        self._last_gist = 0
        self._last_event = 0
        # The events still to be delivered, by agent and number. A sent one is only in the database.
        self._open: Dict[str, Dict[int, Dict[str, Any]]] = {}
        self._known: set = set()
        self._last_sent: Dict[str, int] = {}
        self._sent_count: Dict[str, int] = {}
        self._cursors: Dict[Tuple[str, str], Any] = {}
        self._values: Dict[Tuple[str, str], Tuple[str, int]] = {}
        # When a failed event may be retried, on this process's monotonic clock: (attempts, deadline).
        self._deadlines: Dict[int, Tuple[int, float]] = {}

    def _touch(self, agent: str) -> None:
        self._seq[agent] = self.store.made

    async def durable(self, agent: Optional[str] = None, gists: Iterable[int] = ()) -> None:
        """Return once what an answer rests on is durable. Without arguments: every change made so far, for a call
        that changes things of several agents or of the board. For one agent: that agent's own events, cursors
        and values (whoever changed them, so a repeated call whose answer was lost waits for the first call's
        change), and the notes numbered in `gists` (a cursor that passes a note, or a notice that shows it, must not
        outlive it). Other agents' changes are not waited for: the queue commits in order, so waiting for a number
        is enough. A reader never exposes, and never rests on, a change that a crash could still take back."""
        if agent is None:
            return await self.store.flush()
        upto = self._seq.get(agent, 0)
        for number in gists:
            gist = self.gist(number)
            if gist is not None:
                upto = max(upto, gist.get("_seq", 0))
        await self.store.flush(upto)

    def load(self) -> None:
        """Read the recorded state. Blocking: at startup, before the writer runs."""
        for key, row in self.store.load(GISTS):
            row["id"] = int(key)
            row.setdefault("content", "")
            self.gists.append(row)
            self._last_gist = int(key)
        for key, row in self.store.load(EVENTS):
            number = int(key)
            self._last_event = number
            self._known.add((row["agent"], row["dedup_key"]))
            if row["state"] == "sent":
                self._count_sent(row["agent"], row.get("sent_at"))
                continue
            event = {name: row.get(name) for name in _EVENT_FIELDS}
            event.update(id=number, payload=json.loads(row["payload"]), shown=bool(row.get("shown")))
            self._open.setdefault(event["agent"], {})[number] = event
        for _, row in self.store.load(CURSORS):
            self._cursors[(row["agent"], row["name"])] = row["position"]
        for _, row in self.store.load(VALUES):
            self._values[(row["agent"], row["name"])] = (row.get("value", ""), int(row["updated_at"]))
        self.store.learn_keys(BLOB_TABLE)      # The store learns which long texts it holds.

    # ---- the board's notes ----

    def add_gist(self, board_id: str, entry: Dict[str, Any], detail: Optional[str]) -> int:
        self._last_gist += 1
        gist = dict(id=self._last_gist, board_id=board_id, thread_id=entry["thread_id"], type=entry["type"],
                    content=entry["content"], ts_epoch=float(entry["ts"]), expires_at=entry.get("_expires_at"),
                    delegation_id=entry.get("delegation_id"), detail=detail or None)
        self.gists.append(gist)
        self.store.put(GISTS, _key(gist["id"]), {k: v for k, v in gist.items() if k != "id"})
        gist["_seq"] = self.store.made
        return gist["id"]

    def gist(self, number: int) -> Optional[Dict[str, Any]]:
        # Numbers are given in order without gaps from the first note kept.
        if not self.gists:
            return None
        at = number - self.gists[0]["id"]
        return self.gists[at] if 0 <= at < len(self.gists) else None

    # ---- cursors and values ----

    def cursor(self, agent: str, name: str) -> Any:
        return self._cursors.get((agent, name))

    def set_cursor(self, agent: str, name: str, position: Any) -> None:
        if self._cursors.get((agent, name)) == position:
            return
        self._cursors[(agent, name)] = position
        self.store.put(CURSORS, f"{agent}/{name}", dict(agent=agent, name=name, position=position))
        self._touch(agent)

    def board_cursor(self, agent: str, board_id: str) -> int:
        return int(self.cursor(agent, "board:" + board_id) or 0)

    def advance_board_cursor(self, agent: str, board_id: str, number: int) -> None:
        # Concurrent snapshots and acknowledgements never move a cursor back.
        if number > self.board_cursor(agent, board_id):
            self.set_cursor(agent, "board:" + board_id, int(number))

    def value(self, agent: str, name: str) -> Optional[Tuple[str, int]]:
        return self._values.get((agent, name))

    def set_value(self, agent: str, name: str, value: str, updated_at: int) -> None:
        self._values[(agent, name)] = (value, updated_at)
        self.store.put(VALUES, f"{agent}/{name}", dict(agent=agent, name=name, value=value, updated_at=updated_at))
        self._touch(agent)

    def replace_value(self, agent: str, name: str, value: str, previous: Optional[Tuple[str, int]], now: int) -> bool:
        """Set a value only if it is still the one the caller read: a setup that finishes late does not
        replace what a newer connection recorded."""
        current = self.value(agent, name)
        if current != previous:
            # Set already by this call, when its answer was lost and it is repeated.
            return current is not None and current[0] == value
        self.set_value(agent, name, value, now if previous is None else max(previous[1] + 1, now))
        return True

    # ---- events ----

    def _record(self, event: Dict[str, Any]) -> None:
        row = {name: event.get(name) for name in _EVENT_FIELDS}
        row["payload"] = json.dumps(event["payload"], ensure_ascii=False)
        row["shown"] = event["shown"] or None
        self.store.put(EVENTS, _key(event["id"]), row)
        self._touch(event["agent"])

    def _count_sent(self, agent: str, sent_at: Optional[int]) -> None:
        self._sent_count[agent] = self._sent_count.get(agent, 0) + 1
        if sent_at is not None:
            self._last_sent[agent] = max(self._last_sent.get(agent, 0), int(sent_at))

    def _finish(self, event: Dict[str, Any], sent_at: Optional[int]) -> None:
        event.update(state="sent", sent_at=sent_at)
        self._record(event)
        self._count_sent(event["agent"], sent_at)
        self._deadlines.pop(event["id"], None)
        del self._open[event["agent"]][event["id"]]

    def _events(self, agent: str, *states: str) -> List[Dict[str, Any]]:
        # In order of their numbers: they are added in that order, and a change keeps an event's place.
        return [event for event in self._open.get(agent, {}).values() if event["state"] in states]

    def _pick(self, agent: str, ids: List[int]) -> List[Dict[str, Any]]:
        mine = self._open.get(agent, {})
        return [mine[number] for number in dict.fromkeys(ids) if number in mine]

    def add_event(self, agent: str, source: str, dedup_key: str, payload: Dict[str, Any], now: int) -> Optional[int]:
        """Queue an event; None for one the agent was already sent (a repeated live event, a catch-up's result)."""
        if (agent, dedup_key) in self._known:
            return None
        self._known.add((agent, dedup_key))
        self._last_event += 1
        event = {name: None for name in _EVENT_FIELDS}
        event.update(id=self._last_event, agent=agent, source=source, dedup_key=dedup_key, payload=payload,
                     state="pending", attempts=0, created_at=now, shown=False)
        self._open.setdefault(agent, {})[event["id"]] = event
        self._record(event)
        return event["id"]

    def next_batch(self, agent: str, account: Optional[str], limit: int) -> List[Dict[str, Any]]:
        pending = [event for event in self._events(agent, "pending") if is_for(event, account)]
        prompt = next((event for event in pending if is_prompt(event)), None)
        return [prompt] if prompt else pending[:max(1, min(1000, limit))]

    def direct_messages(self, agent: str) -> List[Dict[str, Any]]:
        """The direct messages still to be delivered, where a session's kickoff is looked for."""
        return [event for event in self._events(agent, "pending", "failed", "retrying")
                if event["payload"].get("kind") == "dm" and (event["state"] == "pending" or self._retriable(event))]

    @staticmethod
    def _retriable(event: Dict[str, Any]) -> bool:
        return event["attempts"] < MAX_ATTEMPTS and event["next_retry_at"] is not None

    def waiting(self, agent: str, account: Optional[str]) -> int:
        """How many events are still to be delivered to the account."""
        return sum(1 for event in self._open.get(agent, {}).values()
                   if is_for(event, account) and (event["state"] != "failed" or self._retriable(event)))

    def started(self, agent: str) -> bool:
        """Whether the agent has a turn in flight or was delivered one."""
        return agent in self._last_sent or bool(self._events(agent, "sending"))

    def counts(self) -> Dict[str, Dict[str, int]]:
        out: Dict[str, Dict[str, int]] = {agent: {"sent": count} for agent, count in self._sent_count.items()}
        for agent, events in self._open.items():
            for event in events.values():
                states = out.setdefault(agent, {})
                states[event["state"]] = states.get(event["state"], 0) + 1
        return out

    def mark_sending(self, agent: str, ids: List[int], batch_id: str) -> int:
        # A call repeated because its answer was lost finds the batch it made: it is the batch's still.
        mine = [event for event in self._pick(agent, ids) if event["state"] in ("pending", "retrying")
                or (event["state"] == "sending" and event["batch_id"] == batch_id)]
        for event in mine:
            if event["state"] != "sending":
                event.update(state="sending", attempts=event["attempts"] + 1, last_error=None, batch_id=batch_id)
                self._record(event)
        return len(mine)

    def mark_sent(self, agent: str, batch_id: str, now: int) -> int:
        done = [event for event in self._events(agent, "sending") if event["batch_id"] == batch_id]
        for event in done:
            self._finish(event, now)
        return len(done)

    def mark_failed(self, agent: str, ids: List[int], error: str, now: int) -> None:
        for event in self._pick(agent, ids):
            if event["state"] != "sending":
                continue
            backoff = retry_backoff_ms(event["attempts"])
            final = event["attempts"] >= MAX_ATTEMPTS
            event.update(state="failed", last_error=error, next_retry_at=None if final else now + backoff)
            self._record(event)
            if not final:
                # Elapsed time, not the wall clock, decides when this process retries.
                self._deadlines[event["id"]] = (event["attempts"], self._monotonic() + backoff / 1000)

    def claim_retries(self, agent: str, account: Optional[str], limit: int) -> List[Dict[str, Any]]:
        now = self._monotonic()
        due = []
        for event in self._events(agent, "failed", "retrying"):
            if not self._retriable(event) or not is_for(event, account):
                continue
            attempts, deadline = self._deadlines.get(event["id"], (None, 0.0))
            if attempts != event["attempts"]:
                # Unknown since a restart: how much time has passed cannot be told, so wait a full backoff.
                deadline = now + retry_backoff_ms(event["attempts"]) / 1000
                self._deadlines[event["id"]] = (event["attempts"], deadline)
            if deadline <= now:
                due.append((deadline, event["id"], event))
        picked = sorted((event for _, _, event in sorted(due)[:max(1, min(1000, limit))]), key=lambda e: e["id"])
        for event in picked:
            if event["state"] != "retrying":
                event["state"] = "retrying"
                self._record(event)
        return picked

    def mark_shown(self, agent: str, ids: List[int]) -> None:
        for event in self._pick(agent, ids):
            if not event["shown"]:
                event["shown"] = True
                self._record(event)

    def claim_shown(self, agent: str, ids: List[int], now: int) -> List[int]:
        """Retire the pending events the agent was already shown mid-turn, and name them. One that is no longer
        open is named too: an earlier call, whose answer was lost, retired it."""
        gone = [number for number in ids if number not in self._open.get(agent, {})]
        shown = [event for event in self._pick(agent, ids) if event["shown"]]
        for event in shown:
            if event["state"] == "pending":
                self._finish(event, now)
        return gone + [event["id"] for event in shown]

    def unshown(self, agent: str, account: Optional[str], limit: int) -> List[Dict[str, Any]]:
        """The pending events an agent may be shown mid-turn: messages to it and the harness's notices, but not
        a kickoff or a notice that is to be its next prompt."""
        def wanted(event: Dict[str, Any]) -> bool:
            payload = event["payload"]
            return (payload.get("kind") == "dm" or payload.get("urgent") is True
                    or (event["source"] == "system" and payload.get("kind") != "run_phase" and not is_prompt(event))) \
                and not _raw(payload).get("kickoff")
        return [event for event in self._events(agent, "pending")
                if not event["shown"] and is_for(event, account) and wanted(event)][:limit]

    def retire_run_phase(self, agent: str, board_id: str, gist_id: int) -> None:
        """The agent saw the board's phase: its router must not start a turn just to show it again."""
        self.mark_shown(agent, [event["id"] for event in self._events(agent, "pending")
                                if event["payload"].get("kind") == "run_phase"
                                and _raw(event["payload"]).get("board_id") == board_id
                                and int(_raw(event["payload"]).get("gist_id") or 0) <= gist_id])

    # ---- a worker's session ----

    def reset_queue(self, agent: str, account: str, since_ms: int, boards: List[str], now: int) -> int:
        """Clear what an earlier account of the slot left, once per account. An event bound to the new account
        (its kickoff, which may be there first) stays."""
        current = self.value(agent, "queue_account")
        if current is not None and current[0] == account:
            return 0
        stale = [event for event in self._open.get(agent, {}).values()
                 if _raw(event["payload"]).get("worker_account") != account]
        for event in stale:
            event.update(acked_at=now, last_error="cleared on worker session refresh", batch_id=None, next_retry_at=None)
            self._finish(event, None)
        # Earlier notes are in the new session's full snapshot, not replayed as a mid-turn backlog.
        for board_id in boards:
            self.advance_board_cursor(agent, board_id, max(
                (gist["id"] for gist in reversed(self.gists) if gist["board_id"] == board_id), default=0))
        if since_ms > 0:
            at = time.gmtime((since_ms - 1) / 1000)
            self.set_cursor(agent, "source:gitea",
                            time.strftime("%Y-%m-%dT%H:%M:%S", at) + f".{(since_ms - 1) % 1000:03d}Z")
        self.set_value(agent, "queue_account", account, now)
        return len(stale)

    def session_started(self, agent: str, now: int) -> Tuple[bool, int]:
        """Whether the current account had a prompt since its queue was reset, and how long ago that was."""
        reset = self.value(agent, "queue_account")
        if reset is None:
            return False, 0
        return self._last_sent.get(agent, 0) > reset[1], max(0, now - reset[1])

    def in_flight(self, agent: str) -> List[Dict[str, Any]]:
        """The batches a stopped router left in delivery: [{batch_id, ids}]."""
        groups: Dict[Optional[str], List[int]] = {}
        for event in self._events(agent, "sending"):
            groups.setdefault(event["batch_id"], []).append(event["id"])
        return [dict(batch_id=batch, ids=ids) for batch, ids in groups.items()]

    def deliver_again(self, agent: str, ids: List[int], reason: str, now: int) -> int:
        """A crash cannot tell whether the turn ran: its events are due again at once."""
        events = [event for event in self._pick(agent, ids) if event["state"] == "sending"]
        for event in events:
            # The attempt that may have run does not use up the event's last one, which would lose it.
            event.update(state="failed", next_retry_at=now, last_error=reason,
                         attempts=min(event["attempts"], MAX_ATTEMPTS - 1))
            self._record(event)
            self._deadlines[event["id"]] = (event["attempts"], self._monotonic())
        return len(events)

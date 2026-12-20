"""The board service as it runs, against a RelataDB node. RELATA_BIN names the `relata` binary."""
import asyncio, json, os, signal, subprocess, sys, tempfile, time, unittest, urllib.error, urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from relata_node import Node, _free_port
import gquery
from team_state import MAX_ATTEMPTS, TeamState

SECRET, BOARD, A, B = "test-internal-secret", "team", "t-worker1", "t-worker2"


class MemoryStore:
    made = 0
    def put(self, *_): self.made += 1
    async def flush(self, upto=None): pass


class State(unittest.TestCase):
    """Delivery rules that need a clock."""
    def setUp(self):
        self.clock = 100.0
        self.team = TeamState(MemoryStore(), monotonic=lambda: self.clock)

    def add(self, key, source="gitea", **payload):
        return self.team.add_event(A, source, key, dict(event_id=key, source=source, **payload), 1)

    def test_retries_back_off_and_end(self):
        number = self.add("a")
        for attempt in range(1, MAX_ATTEMPTS + 1):
            self.assertEqual(self.team.mark_sending(A, [number], f"b{attempt}"), 1)
            self.team.mark_failed(A, [number], "no", 10**12)
            self.assertEqual(self.team.claim_retries(A, None, 16), [])
            self.clock += 121
            due = self.team.claim_retries(A, None, 16)
            self.assertEqual([e["id"] for e in due], [number] if attempt < MAX_ATTEMPTS else [])
        self.assertEqual(self.team.waiting(A, None), 0)

    def test_uncertain_delivery_is_made_again_at_once(self):
        number = self.add("a")
        self.team._open[A][number]["attempts"] = MAX_ATTEMPTS - 1
        self.team.mark_sending(A, [number], "b")
        self.assertEqual(self.team.deliver_again(A, [number], "restart", 5), 1)
        self.assertEqual([e["id"] for e in self.team.claim_retries(A, None, 16)], [number])

    def test_prompt_goes_alone_and_accounts_are_kept_apart(self):
        self.add("x"); prompt = self.add("p", "system", raw=dict(prompt=True))
        self.add("other", raw=dict(worker_account="someone-else"))
        self.assertEqual([e["id"] for e in self.team.next_batch(A, A, 32)], [prompt])
        self.team.mark_sending(A, [prompt], "b"); self.team.mark_sent(A, "b", 2)
        self.assertEqual([e["dedup_key"] for e in self.team.next_batch(A, A, 32)], ["x"])

    def test_repeated_calls_change_nothing(self):
        first, second = self.add("a"), self.add("b", "system")
        self.team.mark_shown(A, [second])
        self.assertEqual([self.team.claim_shown(A, [first, second], 1) for _ in range(2)], [[second]] * 2)
        self.assertEqual([self.team.mark_sending(A, [first], "b1") for _ in range(2)], [1, 1])
        self.assertEqual(self.team._open[A][first]["attempts"], 1)
        self.assertEqual(self.team.mark_sending(A, [first], "other"), 0)
        self.assertEqual([self.team.replace_value(A, "s", "one", None, 5) for _ in range(2)], [True, True])
        self.assertFalse(self.team.replace_value(A, "s", "two", None, 6))

    def test_grep(self):
        for words, text, found in (("(parser|lexer)&crash", "LEXER did Crash", True), ("parser&crash", "lexer crash", False),
                                   ("100%", "100 files", False), ("cafe", "Café", True), (r"a\&b", "xa&by", True)):
            self.assertEqual(gquery.matches(gquery.parse(words), text), found, words)


class Durability(unittest.IsolatedAsyncioTestCase):
    """An answer waits for the changes it depends on, and for no others (TeamState.durable)."""
    async def asyncSetUp(self):
        from relata_store import RelataStore
        from test_relata_store import Recording
        self.client = Recording(); self.client.gate.clear()      # every commit is stalled until the gate opens
        self.store = RelataStore(self.client, lambda error: None); self.store.start()
        self.team = TeamState(self.store)
        self.addCleanup(self.client.gate.set)
        self.addCleanup(lambda: self.store._task.cancel())

    def event(self, agent, key):
        return self.team.add_event(agent, "gitea", key, dict(event_id=key, source="gitea", target_agent=agent), 1)

    async def waits(self, *args):
        """True when the call is still waiting after a while."""
        task = asyncio.ensure_future(self.team.durable(*args))
        await asyncio.sleep(0.3)
        done = task.done()
        if not done:
            self.client.gate.set(); await task; self.client.gate.clear()
        return not done

    async def test_idle_poll_does_not_wait_for_another_agents_commit(self):
        self.event(B, "b-event")
        self.assertFalse(await self.waits(A))
        self.assertEqual(self.team.next_batch(A, None, 32), [])

    async def test_poll_waits_for_its_own_queued_event(self):
        self.event(A, "a-event")
        self.assertTrue(await self.waits(A))

    async def test_event_added_by_someone_else_counts_as_the_agents_change(self):
        self.event(B, "b-event"); self.event(A, "message from B")
        self.assertTrue(await self.waits(A))
        self.assertFalse(await self.waits(A))            # durable now

    async def test_repeated_call_waits_for_the_first_calls_change(self):
        number = self.event(A, "a"); self.client.gate.set(); await self.team.durable(A); self.client.gate.clear()
        self.assertEqual(self.team.mark_sending(A, [number], "b1"), 1)       # the first call; its answer is lost
        self.assertEqual(self.team.mark_sending(A, [number], "b1"), 1)       # repeated: changes nothing now
        self.assertTrue(await self.waits(A))

    async def test_cursor_does_not_pass_a_note_that_is_not_durable(self):
        gist = self.team.add_gist("team", dict(thread_id=B, type="FACT", content="c", ts=1.0), None)
        self.assertFalse(await self.waits(A))
        self.assertTrue(await self.waits(A, [gist]))

    async def test_crash_before_the_commit_never_exposes_the_event(self):
        self.event(A, "a-event")
        answer = asyncio.ensure_future(self.team.durable(A))
        await asyncio.sleep(0.3)
        self.assertFalse(answer.done())                  # nothing was answered, so nothing was shown
        self.assertEqual(self.client.bundles, [])        # and nothing was recorded: after the crash it is as if
        restarted = TeamState(MemoryStore())             # the event had never been made
        self.assertEqual(restarted.add_event(A, "gitea", "other", dict(event_id="other"), 1), 1)   # its number is
        # given again, to an event nobody saw
        answer.cancel()


@unittest.skipUnless(os.environ.get("RELATA_BIN"), "RELATA_BIN is not set")
class Rendering(unittest.TestCase):
    """The keys a note keeps for rendering (its dedupe key and semantic key) must change nothing in what is shown."""

    def board(self):
        import random
        import shared_lessons as sl
        rng = random.Random(7)
        b = sl.SharedLessons("t")
        b._start_time = 1000.0
        types = ["FACT", "OBSERVED", "FAIL", "CLAIM", "PATCH_SUMMARY", "SUGGESTION", "ONBOARD", "RETIRE"]
        for i in range(600):
            t = rng.choice(types) if i % 3 else "FACT"
            f = rng.choice(["a.py", "pkg/b.py", "c.py"])
            content = rng.choice([
                f"{f} line {rng.randrange(5)} raises ValueError in def run_{rng.randrange(3)}",
                f"test_case_{rng.randrange(4)} fails in {f}:{rng.randrange(4)} TimeoutError",
                f"  duplicate   note {rng.randrange(30)}  ", f"parser {rng.choice(['x', 'lexer'])} {i % 40}", f"plain {i % 90}"]).strip()
            b._admit(dict(ts=1000.0 + i * 3.7, thread_id=f"w{rng.randrange(5)}", type=t, content=content,
                          delegation_id=rng.choice([None, None, "d1", "d2"]),
                          _expires_at=(4e9 if rng.random() < .5 else 1.0) if t == "CLAIM" else None,
                          _label=f"G{i + 1}", _has_detail=(i % 7 == 0)))
        return b

    def shown(self, b, entries):
        import unfold
        return [b.format_for_prompt(entries), unfold.render_index(entries), b.format_for_prompt(entries, history=True)]

    def test_cached_keys_change_nothing_that_is_shown(self):
        import copy
        b = self.board()
        bare = copy.deepcopy(b._entries)
        first = self.shown(b, b._select_entries(list(b._entries)))
        again = self.shown(b, b._select_entries(list(b._entries)))      # now every note holds its keys
        self.assertTrue(any("_dk" in e for e in b._entries))
        for e in bare:
            self.assertNotIn("_dk", e)
        fresh = self.board()                                              # same notes, keys worked out from scratch
        for e in fresh._entries:
            e.pop("_dk", None); e.pop("_sk", None)
        self.assertEqual(first, again)
        self.assertEqual(first, self.shown(fresh, fresh._select_entries(list(fresh._entries))))
        self.assertEqual(first[0].count("\n") > 50, True)


class Service(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.node = Node(); cls.addClassCleanup(cls.node.close)
        cls.work = tempfile.TemporaryDirectory(); cls.addClassCleanup(cls.work.cleanup)
        cls.board = None; cls.addClassCleanup(lambda: cls.stop())
        cls.start()

    @classmethod
    def start(cls):
        cls.port = _free_port()
        env = dict(os.environ, RELATA_URL=cls.node.url, RELATA_TOKEN=cls.node.token, BOARD_LISTEN_PORT=str(cls.port),
                   BOARD_MEMBERS_JSON=json.dumps({BOARD: [A, B]}), SYSTEM_AGENTS=f"{A},{B}", BOARD_ACP_ROOT=cls.work.name,
                   SECRET_SERVICE_INTERNAL_AUTH=SECRET, PYTHONDONTWRITEBYTECODE="1")
        cls.log = open(Path(cls.work.name) / "board.log", "ab")
        cls.board = subprocess.Popen([sys.executable, str(Path(__file__).resolve().parent.parent / "main.py")], env=env,
                                     stdout=cls.log, stderr=cls.log)
        until = time.monotonic() + 60
        while True:
            try:
                urllib.request.urlopen(f"http://127.0.0.1:{cls.port}/healthz", timeout=2).close(); return
            except OSError:
                if cls.board.poll() is not None or time.monotonic() > until:
                    raise RuntimeError("the board did not start:\n" + Path(cls.log.name).read_text()[-4000:])
                time.sleep(0.05)

    @classmethod
    def stop(cls, sig=signal.SIGKILL):
        if cls.board is not None and cls.board.poll() is None:
            cls.board.send_signal(sig); cls.board.wait(30)
        cls.log.close()

    def call(self, method, path, body=None, auth=False, status=200):
        request = urllib.request.Request(f"http://127.0.0.1:{self.port}{path}", method=method,
            data=None if body is None else json.dumps(body).encode(),
            headers={"Content-Type": "application/json", **({"X-Internal-Auth": SECRET} if auth else {})})
        try:
            with urllib.request.urlopen(request, timeout=60) as response: code, raw = response.status, response.read()
        except urllib.error.HTTPError as error: code, raw = error.code, error.read()
        self.assertEqual(code, status, raw[:500]); return json.loads(raw)

    def router(self, agent, operation, **call): return self.call("POST", f"/router/{agent}/{operation}", call, True)["result"]
    def note(self, agent, type, content, **more):
        return self.call("POST", f"/board/{BOARD}/note", dict(thread_id=agent, type=type, content=content, **more))

    def test_team_run_survives_killing_board_and_database(self):
        for agent in (A, B): self.router(agent, "reset", account=agent, since_ms=1_800_000_000_123, boards=[BOARD])
        self.assertEqual(self.router(A, "get_cursor", source="gitea"), "2027-01-15T08:00:00.122Z")
        # Notes: numbered once each under concurrency, searched, unfolded, delivered once.
        long = "detail ü\n" * 20_000
        with ThreadPoolExecutor(16) as pool:
            made = list(pool.map(lambda n: self.note(A, "FACT", f"fact number {n}")["gist_id"], range(200)))
        self.assertEqual(len(set(made)), 200)
        label = self.note(A, "FAIL", "the Footnote parser crashes", detail=long)["label"]
        self.assertEqual(self.note(A, "PATCH_SUMMARY", "files=a | idea=b")["status"], "rejected")
        found = self.call("GET", f"/board/{BOARD}/grep?viewer={B}&words=footnote%26CRASH")
        self.assertEqual((found["total"], found["entries"][0]["label"]), (1, label))
        self.assertIn("parser crashes", self.call("GET", f"/snapshot?viewer={B}&boards={BOARD}")["boards"][BOARD]["rendered"])
        self.assertNotIn("parser crashes", self.call("GET", f"/snapshot?viewer={B}&boards={BOARD}")["boards"][BOARD]["rendered"])
        # Messages: to members only, shown once mid-turn under one lease, then dropped by the router.
        self.call("POST", f"/board/{BOARD}/message", dict(thread_id=A, to=["nobody"], content="x"), status=400)
        for _ in range(2):
            self.call("POST", f"/board/{BOARD}/message", dict(thread_id=A, to=[B], content="take the\nlexer", message_id="m1"))
        pending = self.call("GET", f"/pending/{B}")
        self.assertEqual([n["text"] for n in pending["notices"]], [f"{A} in DM: take the lexer"])
        self.assertEqual(self.call("GET", f"/pending/{B}")["notices"], [])
        self.call("POST", f"/shown/{B}", dict(ids=[n["id"] for n in pending["notices"]], lease_token=pending["lease_token"]))
        self.assertEqual(self.call("GET", f"/pending/{B}")["notices"], [])
        ids = [event["id"] for event in self.router(B, "next_batch", limit=32)]
        self.assertEqual(self.router(B, "claim_shown", ids=ids), ids)
        self.assertEqual(self.router(B, "next_batch", limit=32), [])
        # A kickoff posted before its account's router starts survives the reset, which clears the rest.
        self.router(A, "ingest", event=dict(event_id="old", source="gitea", summary="stale"))
        kick = dict(agent=A, account="t-worker1-s1", turn_id="t1", content="New task.\nBuild it.")
        first = self.call("POST", "/system/kickoff", kick, True)
        self.assertEqual(self.call("POST", "/system/kickoff", kick, True), first)
        self.assertEqual(self.router(A, "reset", account="t-worker1-s1", since_ms=0, boards=[BOARD]), 1)
        (event,) = self.router(A, "direct_messages")
        self.assertTrue(event["payload"]["raw"]["kickoff"]); self.assertIn("\nBuild it.", event["payload"]["summary"])
        self.assertEqual(self.call("GET", f"/pending/{A}")["notices"], [])
        self.assertEqual(self.router(A, "sending", ids=[event["id"]], batch_id="batch-1"), 1)
        self.assertIsNone(self.router(A, "ingest", event=dict(event_id="old", source="gitea")))
        self.assertTrue(self.router(A, "replace_value", name="s", value="one", previous=None))
        self.assertFalse(self.router(A, "replace_value", name="s", value="two", previous=None))
        # The secret guards the routers' and the harness's routes, and the operator's identity is the harness's.
        self.call("POST", f"/router/{A}/next_batch", dict(limit=1), status=401)
        self.call("POST", f"/router/{A}/next_batch", {}, True, status=400)
        self.call("POST", "/router/stranger/next_batch", dict(limit=1), True, status=403)
        self.call("POST", "/system/kickoff", kick, status=401)

        before = self.call("GET", f"/board/{BOARD}/read?viewer={B}")["rendered"]
        self.stop(); self.node.kill(); self.node.start(); self.start()
        after = self.call("GET", f"/board/{BOARD}/read?viewer={B}")["rendered"]
        self.assertEqual(after, before)
        self.assertIn(long, self.call("GET", f"/board/{BOARD}/unfold?viewer={B}&labels={label}")["rendered"])
        self.assertEqual(self.router(A, "in_flight"), [dict(batch_id="batch-1", ids=[event["id"]])])
        self.assertEqual(self.router(A, "sent", batch_id="batch-1", sent_at=int(time.time() * 1000)), 1)
        self.assertTrue(self.router(A, "session")["started"])
        self.assertEqual(self.router(A, "get_value", name="s")["value"], "one")
        self.assertEqual(self.call("POST", "/system/kickoff", kick, True), first)
        self.assertEqual(self.router(A, "next_batch", limit=32), [])
        self.assertEqual(self.call("GET", f"/pending/{B}")["notices"], [])
        self.assertGreater(self.note(B, "FACT", "after the restart")["gist_id"], max(made))
        self.stop(signal.SIGTERM); self.start()
        self.assertIn("after the restart", self.call("GET", f"/board/{BOARD}/read?viewer={A}")["rendered"])

    def test_z_no_answer_carries_the_cached_fields(self):
        """The keys a note keeps for rendering (_dk, _sk) and the number a note keeps for durability (_seq) are not part of it."""
        label = self.note(A, "FAIL", "the cache.py parser in def run raises ValueError", detail="long " * 100)["label"]
        for n in range(3):
            self.note(A, "FACT", f"cached fact {n}")
        self.call("GET", f"/board/{BOARD}/read?viewer={B}")            # renders: every note now holds its keys
        answers = {
            "read": self.call("GET", f"/board/{BOARD}/read?viewer={B}"),
            "read_all": self.call("GET", f"/board/{BOARD}/read_all?viewer={B}"),
            "entries": self.call("GET", f"/system/board/{BOARD}/entries?after=0", auth=True),
            "unfold": self.call("GET", f"/board/{BOARD}/unfold?viewer={B}&labels={label}"),
            "snapshot": self.call("GET", f"/snapshot?viewer={B}&boards={BOARD}&fresh=true"),
            "grep": self.call("GET", f"/board/{BOARD}/grep?viewer={B}&words=cached"),
            "pending": self.call("GET", f"/pending/{B}"),
            "newest": self.call("GET", f"/system/board/{BOARD}/newest?thread={A}", auth=True),
        }
        self.assertGreater(len(answers["read_all"]["entries"]), 3)
        for name, answer in answers.items():
            text = json.dumps(answer)
            for field in ("_dk", "_sk", "_seq"):
                self.assertNotIn(field, text, f"{name} carries {field}")


if __name__ == "__main__":
    unittest.main()

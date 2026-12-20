"""RELATA_BIN=<relata binary> python3 -m unittest discover -s core/board-service/tests"""
import asyncio, os, threading, unittest

from relata_node import Node
from relata_store import CHUNK_CHARS, MAX_OPERATIONS, RelataError, RelataStore


class Recording:
    """A client that keeps its bundles, and can hold or fail them."""

    def __init__(self, fail=None):
        self.bundles, self.fail, self.gate = [], fail, threading.Event()
        self.gate.set()

    def commit(self, operations):
        self.gate.wait(10)
        if self.fail:
            raise self.fail
        self.bundles.append(operations)


class Writer(unittest.IsolatedAsyncioTestCase):
    async def test_bundles_keep_order_and_coalesce(self):
        client = Recording(); client.gate.clear()
        store = RelataStore(client, self.fail); store.start()
        store.put("T", "first", {"n": 0})
        await asyncio.sleep(0)
        for n in range(150):
            store.put("T", f"k{n:03d}", {"n": n}); store.put("T", "cursor", {"n": n})
        client.gate.set()
        await store.flush()
        seen = []
        for bundle in client.bundles:
            keys = [op["id"] for op in bundle]
            self.assertLessEqual(len(keys), MAX_OPERATIONS)
            self.assertEqual(len(keys), len(set(keys)))
            fresh = [op["data"]["n"] for op in bundle if op["id"].startswith("k")]
            seen += fresh
            cursor = [op["data"]["n"] for op in bundle if op["id"] == "cursor"]
            # The cursor never runs ahead of the rows committed with it or before it.
            if cursor:
                self.assertLessEqual(cursor[0], seen[-1])
        self.assertEqual(seen, list(range(150)))
        self.assertLess(len(client.bundles), 8)
        await store.close()

    async def test_created_and_deleted_at_once_is_not_written(self):
        client = Recording(); store = RelataStore(client, self.fail)
        store.put("T", "a", {"n": 1}); store.delete("T", "a"); store.start()
        await asyncio.wait_for(store.flush(), 5)
        self.assertEqual(client.bundles, [])
        await store.close()

    async def test_failure_reaches_every_waiter(self):
        fatal = []
        store = RelataStore(Recording(RelataError(422, "x", "no")), fatal.append); store.start()
        store.put("T", "a", {"n": 1}); one = asyncio.ensure_future(store.flush())
        store.put("T", "b", {"n": 1}); two = asyncio.ensure_future(store.flush())
        results = await asyncio.wait_for(asyncio.gather(one, two, return_exceptions=True), 5)
        self.assertTrue(all(isinstance(r, RuntimeError) for r in results), results)
        self.assertEqual(len(fatal), 1)
        with self.assertRaises(RuntimeError):
            store.put("T", "c", {"n": 1})


@unittest.skipUnless(os.environ.get("RELATA_BIN"), "RELATA_BIN is not set")
class Database(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls):
        cls.node = Node()
        cls.addClassCleanup(cls.node.close)

    def store(self, client=None):
        return RelataStore(client or self.node.client(), self.fail)

    async def test_state_survives_a_kill(self):
        store = self.store()
        self.assertEqual(list(store.load("AgenshT1")), [])
        list(store.load("AgenshBlob"))
        store.start()
        long = "é\"\\\n\x01漢😀" * (CHUNK_CHARS // 2)
        store.put("AgenshT1", "long", {"n": 1, "text": long, "absent": None})
        async def one(n):
            store.put("AgenshT1", f"r{n:05d}", {"n": n, "text": "x"}); await store.flush()
        await asyncio.gather(*(one(n) for n in range(2100)))
        store.put("AgenshT1", "r00000", {"n": -1}); store.delete("AgenshT1", "r00001")
        await store.flush()
        self.node.kill(); self.node.start()
        again = self.store()
        rows = dict(again.load("AgenshT1"))
        self.assertEqual(len(rows), 2100)
        self.assertEqual(rows["long"], {"n": 1, "text": long})
        self.assertEqual(rows["r00000"], {"n": -1})
        self.assertNotIn("r00001", rows)
        # The restarted writer updates and deletes the rows it loaded.
        again.start()
        again.put("AgenshT1", "long", {"n": 2, "text": long}); again.delete("AgenshT1", "r00002")
        await again.close()
        rows = dict(self.store().load("AgenshT1"))
        self.assertEqual((rows["long"]["n"], rows["long"]["text"] == long, "r00002" in rows), (2, True, False))
        await store.close()

    async def test_lost_answer_is_not_applied_twice(self):
        client = self.node.client(); real, calls = client.request, []
        def lossy(method, path, body=None):
            answer = real(method, path, body)
            if path == "/v1/commit":
                calls.append(answer["replayed"])
                if len(calls) == 1:
                    raise ConnectionResetError("answer lost")
            return answer
        client.request = lossy
        store = self.store(client); store.start()
        store.put("AgenshT2", "a", {"n": 1})
        await asyncio.wait_for(store.close(), 30)
        self.assertEqual(calls, [False, True])
        self.assertEqual(dict(self.store().load("AgenshT2")), {"a": {"n": 1}})


if __name__ == "__main__":
    unittest.main()

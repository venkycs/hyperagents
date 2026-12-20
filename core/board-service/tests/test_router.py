"""The router's event store against the board service. RELATA_BIN names the `relata` binary, and ROUTER_DIST the
router's build (npm run build in core/mini-router)."""
import os, subprocess, unittest

import test_board as board

SCRIPT = """
const { EventStore, isKickoff } = await import(process.env.ROUTER_DIST + "/state.js");
const { DeliveryReceipts } = await import(process.env.ROUTER_DIST + "/delivery_receipts.js");
import assert from "node:assert/strict";
const A = "t-worker1", store = new EventStore(process.env.BOARD, process.env.SECRET, A, () => {});
const receipts = new DeliveryReceipts(process.env.RECEIPTS), uuid = () => crypto.randomUUID();
const event = (event_id, more = {}) => ({ event_id, source: "gitea", target_agent: A, summary: event_id, ...more });
await store.resetWorkerQueues(A, A, 0, ["team"]);
assert.equal((await store.sessionStarted(A)).started, false);
const one = await store.ingest(event("one")), two = await store.ingest(event("two"));
assert.ok(two > one); assert.equal(await store.ingest(event("one")), null);
assert.deepEqual((await store.pendingDirectMessages(A)).map((r) => isKickoff(r.payload)), [true]);
assert.deepEqual((await store.nextPendingBatch(A, 32)).slice(-2).map((r) => r.id), [one, two]);
const done = uuid(), lost = uuid();
assert.equal(await store.markBatchSending(A, [one], done), 1);
assert.equal(await store.markBatchSending(A, [two], lost), 1);
await receipts.record(done, [one], Date.now() + 5);
assert.deepEqual(await store.recoverSending(A, receipts), { completed: 1, uncertain: 1, cleanupFailed: 0 });
assert.deepEqual((await store.claimRetryReady(A)).map((r) => r.id), [two]);
await store.markBatchSending(A, [two], lost); await store.markFailed(A, [two], "no");
assert.deepEqual(await store.claimRetryReady(A), []);
assert.equal((await store.claimShown(A, [two])).size, 0);
await store.setCursor(A, "gitea", "c1"); assert.equal(await store.getCursor(A, "gitea"), "c1");
assert.equal(await store.getCursor(A, "other"), null);
const empty = await store.getSessionSnapshot(A, "acp");
assert.equal(await store.setSessionId(A, "acp", "s1", empty), true);
assert.equal(await store.setSessionId(A, "acp", "s2", empty), false);
assert.equal(await store.setSessionId(A, "acp", "s2", await store.getSessionSnapshot(A, "acp")), true);
assert.equal((await store.getSessionSnapshot(A, "acp")).sessionId, "s2");
const began = performance.now();
await assert.rejects(new EventStore(process.env.BOARD, "wrong", A).nextPendingBatch(A, 1), /401/);
assert.ok(performance.now() - began < 2000, "a refusal is not retried");
console.log("READY");
await new Promise((resolve) => process.stdin.once("data", resolve));
assert.ok(await store.ingest(event("while the board is down")) > two);
console.log("DONE"); process.exit(0);
"""


@unittest.skipUnless(os.environ.get("RELATA_BIN") and os.environ.get("ROUTER_DIST"), "RELATA_BIN and ROUTER_DIST are not set")
class Router(board.Service):
    test_team_run_survives_killing_board_and_database = None

    def test_store_works_through_a_board_restart(self):
        self.call("POST", "/system/kickoff", dict(agent=board.A, account=board.A, turn_id="start", content="Go."), True)
        node = subprocess.Popen(["node", "--input-type=module", "-e", SCRIPT], text=True, stdin=subprocess.PIPE,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=dict(os.environ, BOARD=f"http://127.0.0.1:{self.port}",
            SECRET=board.SECRET, RECEIPTS=self.work.name + "/receipts"))
        self.addCleanup(node.kill)
        first = node.stdout.readline()
        if first != "READY\n":
            self.fail(node.communicate(timeout=30)[1])
        port = self.port
        self.stop()
        node.stdin.write("go\n"); node.stdin.flush()
        original, board._free_port = board._free_port, lambda: port
        try: type(self).start()
        finally: board._free_port = original
        out, err = node.communicate(timeout=90)
        self.assertEqual((out, node.returncode), ("DONE\n", 0), err)


if __name__ == "__main__":
    unittest.main()

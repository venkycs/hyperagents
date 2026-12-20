/**
 * One worker's event queue, source cursors and ACP session IDs, kept by the board service.
 * Events move pending -> sending -> sent, with bounded retries after failures; the rules are
 * the service's (core/board-service/team_state.py).
 */
import type { DeliveryReceipts } from "./delivery_receipts.ts";
import { errorMessage, sleep } from "./runtime.ts";

export interface UEMLike {
  event_id: string;
  source: string;
  target_agent: string;
  [k: string]: unknown;
}

export interface EventRow {
  id: number;
  payload: UEMLike;
  state?: string;
}

export interface SessionSnapshot {
  sessionId: string | null;
  updatedAt: string | null;
}

// A call that gets no answer, or a 5xx, is repeated for this long: the board may be restarting. Every
// operation may be repeated: one whose answer was lost is answered as it was.
const RETRY_FOR_MS = 60_000;
const CALL_TIMEOUT_MS = 150_000;

/** A notice the harness sends as the agent's next prompt (raw.prompt): delivered alone, before other events. */
export function isPromptEvent(payload: UEMLike): boolean {
  return payload.source === "system" && (payload.raw as { prompt?: unknown } | undefined)?.prompt === true;
}

/** The message that starts a worker account's session with its task. */
export function isKickoff(payload: UEMLike): boolean {
  return (payload.raw as { kickoff?: unknown } | undefined)?.kickoff === true;
}

export class EventStore {
  private readonly base: string;

  constructor(
    boardServiceUrl: string,
    private readonly secret: string,
    private readonly workerAccount?: string,
    private readonly onWarn?: (msg: string) => void,
    private readonly retryForMs: number = RETRY_FOR_MS,
  ) {
    this.base = boardServiceUrl.replace(/\/+$/, "");
  }

  private async call<T>(agent: string, operation: string, body: Record<string, unknown> = {}): Promise<T> {
    const until = performance.now() + this.retryForMs;
    for (let delay = 250; ; delay = Math.min(delay * 2, 5_000)) {
      let failure: string;
      try {
        const response = await fetch(`${this.base}/router/${encodeURIComponent(agent)}/${operation}`, {
          method: "POST",
          headers: { "Content-Type": "application/json", "X-Internal-Auth": this.secret },
          body: JSON.stringify(body),
          signal: AbortSignal.timeout(CALL_TIMEOUT_MS),
        });
        if (response.ok) return (await response.json() as { result: T }).result;
        failure = `${response.status} ${(await response.text()).slice(0, 300)}`;
        if (response.status < 500) throw new RefusedError(`event store ${operation}: ${failure}`);
      } catch (error) {
        if (error instanceof RefusedError) throw error;
        failure = errorMessage(error);
      }
      if (performance.now() + delay > until) throw new Error(`event store ${operation}: ${failure}`);
      this.onWarn?.(`event store ${operation} failed, trying again: ${failure}`);
      await sleep(delay);
    }
  }

  /** The number the event got; null for one the agent's queue had before. */
  async ingest(uem: UEMLike): Promise<number | null> {
    return await this.call(uem.target_agent, "ingest", { event: uem });
  }

  async nextPendingBatch(agent: string, limit: number): Promise<EventRow[]> {
    return await this.call(agent, "next_batch", { account: this.workerAccount ?? null, limit });
  }

  /**
   * Direct messages still to be delivered, oldest first, with their state: where a session's kickoff is
   * looked for. A kickoff whose delivery failed is among them while it has retries left.
   */
  async pendingDirectMessages(agent: string): Promise<EventRow[]> {
    return await this.call(agent, "direct_messages");
  }

  /**
   * Whether the current account's session has had a prompt (one was delivered since its queue was reset),
   * and how long ago that reset was. Read it after recoverSending, which turns the rows of a turn that was
   * in flight into sent ones (it completed) or ones delivered again (it may not have run: a kickoff among
   * them then still comes first).
   */
  async sessionStarted(agent: string): Promise<{ started: boolean; ageMs: number }> {
    const session = await this.call<{ started: boolean; age_ms: number }>(agent, "session");
    return { started: session.started, ageMs: session.age_ms };
  }

  /** Clear what an earlier account of the slot left, once per account; what is bound to this one stays. */
  async resetWorkerQueues(agent: string, username: string, sinceMs: number, boardIds: string[]): Promise<number> {
    return await this.call(agent, "reset", { account: username, since_ms: sinceMs, boards: boardIds });
  }

  async markBatchSending(agent: string, ids: number[], batchId: string): Promise<number> {
    return ids.length === 0 ? 0 : await this.call(agent, "sending", { ids, batch_id: batchId });
  }

  async markBatchSent(agent: string, batchId: string, now: number = Date.now()): Promise<void> {
    await this.call(agent, "sent", { batch_id: batchId, sent_at: now });
  }

  /**
   * Retire the rows the mid-turn notice shim already showed. A failure is the caller's to see: delivering
   * the batch without knowing would show those notices twice.
   */
  async claimShown(agent: string, ids: number[]): Promise<Set<number>> {
    return new Set(ids.length === 0 ? [] : await this.call<number[]>(agent, "claim_shown", { ids }));
  }

  async markFailed(agent: string, ids: number[], error: string): Promise<void> {
    await this.call(agent, "failed", { ids, error });
  }

  async claimRetryReady(agent: string, limit: number = 16): Promise<EventRow[]> {
    return await this.call(agent, "claim_retries", { account: this.workerAccount ?? null, limit });
  }

  async recoverSending(agent: string, receipts: DeliveryReceipts): Promise<{
    completed: number; uncertain: number; cleanupFailed: number;
  }> {
    const groups = await this.call<{ batch_id: string | null; ids: number[] }[]>(agent, "in_flight");
    const result = { completed: 0, uncertain: 0, cleanupFailed: 0 };
    for (const { batch_id: batch, ids } of groups) {
      let completedAt: number | null = null;
      let reason = "no completion receipt";
      if (batch) {
        try { completedAt = await receipts.read(batch, ids); }
        catch (error) { reason = `completion receipt unreadable: ${errorMessage(error)}`; }
      }
      if (completedAt !== null && batch) {
        result.completed += await this.call<number>(agent, "sent", { batch_id: batch, sent_at: completedAt });
        try { await receipts.forget(batch); } catch { result.cleanupFailed += 1; }
      } else {
        // A crash cannot tell whether the turn ran. The rows are delivered again at once, and the caller
        // tells the agent that they may already have been handled (main.ts), rather than lost.
        result.uncertain += await this.call<number>(agent, "deliver_again", {
          ids, reason: `delivery outcome uncertain after restart; delivered again with a notice (${reason})`,
        });
      }
    }
    return result;
  }

  async getCursor(agent: string, source: string): Promise<string | null> {
    return await this.call(agent, "get_cursor", { source });
  }

  async setCursor(agent: string, source: string, cursor: string): Promise<void> {
    await this.call(agent, "set_cursor", { source, cursor });
  }

  async getSessionSnapshot(agent: string, key: string): Promise<SessionSnapshot> {
    const stored = await this.call<{ value: string; updated_at: number } | null>(agent, "get_value", { name: key });
    return stored === null ? { sessionId: null, updatedAt: null }
      : { sessionId: stored.value, updatedAt: String(stored.updated_at) };
  }

  /** Record a session unless a newer connection recorded one since `previous` was read. */
  async setSessionId(agent: string, key: string, sessionId: string, previous: SessionSnapshot): Promise<boolean> {
    if (previous.sessionId !== null && previous.updatedAt === null) {
      throw new Error("session snapshot token is required when a prior session exists");
    }
    return await this.call(agent, "replace_value", {
      name: key, value: sessionId,
      previous: previous.sessionId === null ? null
        : { value: previous.sessionId, updated_at: Number(previous.updatedAt) },
    });
  }
}

/** The service understood the call and refused it: repeating it changes nothing. */
class RefusedError extends Error {}

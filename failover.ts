/**
 * Stream failover for OpenAI-compatible SSE upstreams that answer 200 and only
 * then report failure *inside* the event stream.
 *
 * Two rules, both measured rather than assumed (see test.ts):
 *  1. A stream is committed only on the first event that carries content
 *     (choices[0].delta.content or tool_calls) — not on the 200, and not on the
 *     first `data:` line. OpenAI-compatible providers emit role-only deltas
 *     before failing, so gating on the first data event commits too early.
 *  2. Once content has been forwarded there is no transparent failover. Emit an
 *     `{error}` event plus `[DONE]` so the caller can retry the whole turn;
 *     never splice two model answers together.
 */

export type SseEvent =
  | { kind: "comment"; raw: string }
  | { kind: "data"; raw: string; json: unknown }
  | { kind: "done" };

/** content = a token/tool call the client can use; error = the attempt is dead. */
export function classifyDataPayload(json: unknown): "content" | "error" | "other" {
  if (!json || typeof json !== "object") return "other";
  const o = json as Record<string, any>;
  if (o.error && !o.choices) return "error";
  const choice = Array.isArray(o.choices) ? o.choices[0] : undefined;
  if (!choice) return "other";
  const delta = choice.delta ?? choice.message ?? {};
  const hasText = typeof delta.content === "string" && delta.content.length > 0;
  const hasTool = Array.isArray(delta.tool_calls) && delta.tool_calls.length > 0;
  return hasText || hasTool ? "content" : "other";
}

/** Parse an SSE byte stream into events. Comments are yielded, keepalives included. */
export async function* readSse(body: ReadableStream<Uint8Array>): AsyncGenerator<SseEvent> {
  const decoder = new TextDecoder();
  const reader = body.getReader();
  let buf = "";
  try {
    for (;;) {
      const { value, done } = await reader.read();
      if (done) break;
      buf += decoder.decode(value, { stream: true });
      let idx: number;
      while ((idx = buf.indexOf("\n\n")) !== -1) {
        const block = buf.slice(0, idx);
        buf = buf.slice(idx + 2);
        for (const line of block.split("\n")) {
          if (line.startsWith(":")) {
            yield { kind: "comment", raw: line };
          } else if (line.startsWith("data:")) {
            const raw = line.slice(5).trim();
            if (raw === "[DONE]") yield { kind: "done" };
            else {
              let json: unknown = raw;
              try { json = JSON.parse(raw); } catch { /* keep raw string */ }
              yield { kind: "data", raw, json };
            }
          }
        }
      }
    }
  } finally {
    reader.releaseLock();
  }
}

export type FailoverOptions = {
  onEvent: (e: SseEvent) => void;
  /** Budget for time-to-first-content, not total request time. */
  ttftMs?: number;
  /** Return false for failures the next model would also reject (e.g. 400 shape). */
  retryable?: (failure: { status?: number; error?: unknown }) => boolean;
  now?: () => number;
};

export type FailoverResult = {
  model: string;
  attempts: string[];
  committed: boolean;
  failedAfterCommit: boolean;
  error?: unknown;
};

const defaultRetryable = (f: { status?: number }) => {
  if (f.status === undefined) return true; // transport/stream errors: try the next model
  if (f.status === 408 || f.status === 429) return true;
  if (f.status >= 500) return true;
  return false; // 4xx content/shape errors will fail the same way everywhere
};

/**
 * Walk a model chain until one attempt produces a content event, then pipe it.
 * A hung model costs at most `ttftMs`, not the client's whole timeout.
 */
export async function runChain(
  models: string[],
  attempt: (model: string, signal: AbortSignal) => Promise<Response>,
  opts: FailoverOptions,
): Promise<FailoverResult> {
  const ttftMs = opts.ttftMs ?? 20_000;
  const retryable = opts.retryable ?? defaultRetryable;
  const tried: string[] = [];

  for (const model of models) {
    tried.push(model);
    const ac = new AbortController();
    let timer: ReturnType<typeof setTimeout> | undefined;
    let committed = false;

    try {
      const res = await attempt(model, ac.signal);
      if (!res.ok) {
        if (!retryable({ status: res.status })) {
          return { model, attempts: tried, committed: false, failedAfterCommit: false, error: `http_${res.status}` };
        }
        continue;
      }
      if (!res.body) continue;

      const deadline = new Promise<"ttft_timeout">((resolve) => {
        timer = setTimeout(() => { ac.abort(); resolve("ttft_timeout"); }, ttftMs);
      });

      // Nothing reaches the client before commit. A pre-commit attempt may still
      // be abandoned (error, hang), and forwarding its role-only/metadata frames
      // would splice a dead attempt onto the next model's stream.
      const pending: SseEvent[] = [];

      const consume = async (): Promise<"done" | "eof" | "error_after_commit"> => {
        for await (const ev of readSse(res.body!)) {
          if (ev.kind === "comment") {
            if (committed) opts.onEvent(ev); else pending.push(ev);
            continue;
          }
          if (ev.kind === "done") {
            if (committed) { opts.onEvent(ev); return "done"; }
            // [DONE] with no content: an empty-but-complete answer. Flush what we held.
            for (const p of pending) opts.onEvent(p);
            pending.length = 0;
            opts.onEvent(ev);
            return "done";
          }
          const cls = classifyDataPayload(ev.json);
          if (cls === "error") {
            if (!committed) { ac.abort(); pending.length = 0; throw new Error("stream_error_before_commit"); }
            opts.onEvent(ev);
            opts.onEvent({ kind: "done" });
            return "error_after_commit";
          }
          if (cls === "content") {
            committed = true;
            if (timer) clearTimeout(timer);
            for (const p of pending) opts.onEvent(p);
            pending.length = 0;
            opts.onEvent(ev);
            continue;
          }
          // role-only / metadata / finish_reason: hold until commit
          pending.push(ev);
        }
        // EOF before any content and without [DONE]: the attempt failed silently.
        // Treat it as a retryable pre-commit failure, not a successful empty answer.
        if (!committed) { pending.length = 0; throw new Error("stream_eof_before_commit"); }
        return "eof";
      };

      const outcome = await Promise.race([consume(), deadline]);
      if (timer) clearTimeout(timer);

      if (outcome === "ttft_timeout") continue;   // hung model: next one
      if (outcome === "error_after_commit") {
        return { model, attempts: tried, committed: true, failedAfterCommit: true, error: "upstream_error" };
      }
      return { model, attempts: tried, committed, failedAfterCommit: false };
    } catch (err) {
      if (timer) clearTimeout(timer);
      if (committed) {
        // Content already reached the client; a retry would splice two answers.
        return { model, attempts: tried, committed: true, failedAfterCommit: true, error: err };
      }
      if (!retryable({ error: err })) {
        return { model, attempts: tried, committed: false, failedAfterCommit: false, error: err };
      }
    }
  }

  return {
    model: models[models.length - 1] ?? "",
    attempts: tried,
    committed: false,
    failedAfterCommit: false,
    error: "all_failed",
  };
}

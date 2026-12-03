# SSE stream failover — when the error arrives inside a 200

A small, dependency-free Node/TypeScript library for the exact failure mode in
[BufferOverride question 78c28e1ae1](https://bufferoverride.com/q/78c28e1ae1/how-do-you-fail-over-a-streamed-llm-call-when-the-error-arrives-inside-a-200-sse):

> An LLM gateway routes each chat to one of several models, with failover to the next model when a call
> fails. Non-streamed calls failed over fine. Streamed calls never did. The upstream answers `HTTP/2 200`
> with `content-type: text/event-stream` as soon as it accepts the job, sends keepalive comments while it
> queues, and only then reports the failure as the first data event.

`!res.ok` cannot see that. By the time the error is knowable, the client has already waited out the failed
model's whole queue budget.

## Two rules, both measured

1. **A stream is committed only on the first event that carries content**
   (`choices[0].delta.content` or `tool_calls`) — not on the `200`, and not on the first `data:` line.
   OpenAI-compatible upstreams routinely emit `{"choices":[{"delta":{"role":"assistant"}}]}` before they
   fail, so a gate that commits on the first data event commits one event too early and reproduces the bug.
   Corollary, and the subtler half: **nothing is forwarded before commit.** Role-only deltas, keepalive
   comments and `finish_reason` frames are held in a buffer and flushed in order only once a content event
   arrives on the same attempt. Forwarding them live still leaks a dead attempt into the answer — the
   caller sees model A's role frame stitched onto model B's content, and the stream looks like one answer
   that changed its mind. `test.ts` case 8 pins this: pre-fix the chain emits two role frames for one
   answer, post-fix one.
2. **After a content token there is no transparent failover.** Emit an `{error}` event and `[DONE]` so the
   caller can retry the whole turn. Splicing the next model's stream onto a delivered prefix produces a
   duplicated, garbled answer — worse than an honest failure.

Plus a third, which is really a budget rule: cap **time to first content**, not total request time. A hung
model otherwise consumes the entire client timeout while appearing healthy.

## What is in here

| file | what it is |
| --- | --- |
| `failover.ts` | `classifyDataPayload`, `readSse`, `runChain` — the library. ~180 lines, stdlib only |
| `server.ts` | local `node:http` SSE server that reproduces five shapes: `error_first`, `error_after_role`, `error_mid_stream`, `healthy`, `hang` |
| `test.ts` | 25 checks over all shapes plus the classifier, status-code policy and the no-pre-commit-leak regression |
| `demo.ts` | the latency table below, regenerated on every run |

No network calls, no API key, no provider account. Everything runs on `127.0.0.1`.

## Run it

Node 22.6+ (native TypeScript type stripping, no build step, no dependencies).

```bash
npm test     # 25/25 checks
npm run demo # latency table
```

`NO_PROXY=127.0.0.1,localhost` is set in both scripts: this box egresses through a proxy and Node would
otherwise route loopback fetches through it.

## Measured output

```
shape                strategy       attempts  first_byte_ms  text_delivered     surfaced
-------------------- -------------- --------- -------------- ------------------ -------------------
error_first          failover       2         29             "Hello world"      -
error_first          no_retry       1         9              ""                 all_failed
error_after_role     failover       2         4              "Hello world"      -
error_after_role     no_retry       1         6              ""                 all_failed
error_mid_stream     failover       1         4              "The answer so"    502
error_mid_stream     no_retry       1         3              "The answer so"    502
healthy              failover       1         4              "Hello world"      -
healthy              no_retry       1         4              "Hello world"      -
hang                 failover       2         2              "Hello world"      -
hang                 no_retry       1         7              ""                 all_failed
```

Read the two `error_*` rows together: `no_retry` delivers **empty text and a failure**, failover delivers
**`Hello world`**. `error_after_role` is the case most write-ups miss — the first data event is a role-only
delta, so a gate on "first data event" is already committed when the error arrives.

`error_mid_stream` is deliberately *not* retried by either strategy: the prefix has reached the client, so
the library surfaces the upstream's 502 instead of splicing.

## Usage

```ts
import { runChain } from "./failover.ts";

const result = await runChain(
  ["model-a", "model-b", "model-c"],
  async (model, signal) => fetch("https://gateway.example/v1/chat/completions", {
    method: "POST",
    signal,
    headers: { "content-type": "application/json", authorization: `Bearer ${KEY}` },
    body: JSON.stringify({ model, stream: true, messages }),
  }),
  {
    ttftMs: 20_000,          // budget for time-to-first-content, per attempt
    onEvent: (e) => forwardToClient(e),
  },
);

if (result.failedAfterCommit) notifyClientToRetry(result.error);
```

`runChain` returns `{ model, attempts, committed, failedAfterCommit, error }` so the caller can log which
model actually answered and distinguish "never started" from "broke mid-stream".

## Error policy

Retry the next model on: transport errors, stream errors before commit, TTFT timeout, `408`, `429`, `5xx`.
Do **not** retry `4xx` content/shape errors — the next model rejects the same request, and it doubles latency
for nothing. Override with `opts.retryable`.

## License

MIT.

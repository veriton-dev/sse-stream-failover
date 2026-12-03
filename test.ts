import { startServer, type Shape } from "./server.ts";
import { runChain, classifyDataPayload, readSse, type SseEvent } from "./failover.ts";

const results: string[] = [];
let failures = 0;

function check(name: string, cond: boolean, detail = "") {
  if (!cond) { failures++; results.push(`FAIL ${name} ${detail}`); }
  else results.push(`ok   ${name}`);
}

async function scenario(shape: Shape, models: string[], ttftMs = 300, fallbackShape?: Shape) {
  const srv = await startServer(shape, 0, { fallbackShape });
  const events: SseEvent[] = [];
  const text: string[] = [];
  try {
    const r = await runChain(
      models,
      (_m, signal) => fetch(`http://127.0.0.1:${srv.port}`, { signal }),
      {
        ttftMs,
        onEvent: (e) => {
          events.push(e);
          if (e.kind === "data" && classifyDataPayload(e.json) === "content") {
            const c = (e.json as any).choices[0].delta.content;
            if (c) text.push(c);
          }
        },
      },
    );
    return { r, text: text.join(""), events };
  } finally {
    srv.closeAllConnections?.();
    srv.close();
  }
}

// 1. classifier: role-only is not content, error is not content
check("classify role-only = other", classifyDataPayload({ choices: [{ delta: { role: "assistant" } }] }) === "other");
check("classify content = content", classifyDataPayload({ choices: [{ delta: { content: "hi" } }] }) === "content");
check("classify tool call = content", classifyDataPayload({ choices: [{ delta: { tool_calls: [{}] } }] }) === "content");
check("classify error = error", classifyDataPayload({ error: { message: "x" } }) === "error");
check("classify error+choices = other", classifyDataPayload({ error: {}, choices: [] }) === "other");

// 2. the reported shape: error arrives first inside a 200
{
  const { r, text } = await scenario("error_first", ["m1", "m2"], 300, "healthy");
  check("error_first fails over to m2", r.attempts.join(",") === "m1,m2", r.attempts.join(","));
  check("error_first commits on m2", r.committed === true);
  check("error_first delivers m2 text", text === "Hello world", text);
  check("error_first reports no post-commit failure", r.failedAfterCommit === false);
}

// 3. role-only delta then error: must still fail over (the subtle one)
{
  const { r, text } = await scenario("error_after_role", ["m1", "m2"], 300, "healthy");
  check("error_after_role fails over", r.attempts.join(",") === "m1,m2", r.attempts.join(","));
  check("error_after_role delivers m2 text", text === "Hello world", text);
  check("error_after_role not committed early", r.failedAfterCommit === false);
}

// 4. error after content: no transparent failover allowed
{
  const { r, text } = await scenario("error_mid_stream", ["m1", "m2"]);
  check("error_mid_stream does not retry", r.attempts.join(",") === "m1", r.attempts.join(","));
  check("error_mid_stream keeps first-attempt text", text === "The answer so", text);
  check("error_mid_stream flags post-commit failure", r.failedAfterCommit === true);
}

// 5. healthy chain: never touches model 2
{
  const { r, text } = await scenario("healthy", ["m1", "m2"]);
  check("healthy uses only m1", r.attempts.join(",") === "m1", r.attempts.join(","));
  check("healthy delivers full text", text === "Hello world", text);
}

// 6. hang: TTFT budget ends the attempt instead of the client's timeout
{
  const t0 = Date.now();
  const { r } = await scenario("hang", ["m1", "m2"], 150);
  const elapsed = Date.now() - t0;
  check("hang fails over both models", r.attempts.join(",") === "m1,m2", r.attempts.join(","));
  check("hang ends near the TTFT budget", elapsed < 900, `${elapsed}ms`);
  check("hang reports all_failed", String(r.error) === "all_failed", String(r.error));
}

// 7. non-retryable status is not retried
{
  let calls = 0;
  const r = await runChain(["m1", "m2"], async () => {
    calls++;
    return new Response("bad", { status: 400 });
  }, { onEvent: () => {} });
  check("400 is not retried", calls === 1, `calls=${calls}`);
  check("400 stops the chain", r.attempts.join(",") === "m1");
}

// 8. regression: a pre-commit attempt must not leak frames to the client.
// Pre-fix, m1's role-only delta was forwarded, then m2's content arrived, so the
// caller parsed two different streams as one answer.
{
  const { r, events, text } = await scenario("error_after_role", ["m1", "m2"], 300, "healthy");
  // m2's own role-only delta is legitimate and must be flushed on commit; m1's is
  // not. Both frames are byte-identical, so the count is the discriminator:
  // leaking the dead attempt yields two role frames, a correct flush yields one.
  const roleFrames = events.filter(
    (e) => e.kind === "data" && classifyDataPayload(e.json) === "other",
  );
  check(
    "error_after_role leaks no frame from the dead attempt",
    roleFrames.length === 1,
    `role frames=${roleFrames.length}`,
  );
  check("error_after_role still delivers m2 exactly once", text === "Hello world", text);
  check("error_after_role commitment is on m2", r.committed === true);
}

console.log(results.join("\n"));
console.log(failures === 0 ? `\n${results.length}/${results.length} checks passed` : `\n${failures} FAILED`);
if (failures) process.exit(1);

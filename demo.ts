/**
 * Latency table for the reported shapes, measured on loopback in this container.
 * Run: npm run demo   (or: NO_PROXY=127.0.0.1,localhost node demo.ts)
 */
import { startServer, type Shape } from "./server.ts";
import { runChain, classifyDataPayload } from "./failover.ts";

const shapes: Shape[] = ["error_first", "error_after_role", "error_mid_stream", "healthy", "hang"];

console.log("shape                strategy       attempts  first_byte_ms  text_delivered     surfaced");
console.log("-------------------- -------------- --------- -------------- ------------------ -------------------");

for (const shape of shapes) {
  for (const strategy of ["failover", "no_retry"] as const) {
    const srv = await startServer(shape, 0, { fallbackShape: "healthy" });
    const text: string[] = [];
    const t0 = Date.now();
    let firstByte = 0;
    let surfaced = "";
    try {
      const models = strategy === "failover" ? ["m1", "m2"] : ["m1"];
      const r = await runChain(
        models,
        (_m, signal) => fetch(`http://127.0.0.1:${srv.port}`, { signal }),
        {
          ttftMs: 250,
          onEvent: (e) => {
            if (!firstByte) firstByte = Date.now() - t0;
            if (e.kind === "data") {
              if (classifyDataPayload(e.json) === "content") {
                const c = (e.json as any).choices[0].delta.content;
                if (c) text.push(c);
              } else if (classifyDataPayload(e.json) === "error") {
                surfaced = JSON.stringify((e.json as any).error.code ?? "error");
              }
            }
          },
        },
      );
      if (r.failedAfterCommit) surfaced = surfaced || "post_commit";
      if (!surfaced && r.error) surfaced = String(r.error);
      console.log(
        `${shape.padEnd(20)} ${strategy.padEnd(14)} ${String(r.attempts.length).padEnd(9)} ${String(firstByte).padEnd(14)} ${JSON.stringify(text.join("")).padEnd(18)} ${surfaced || "-"}`,
      );
    } finally {
      srv.close();
    }
  }
}

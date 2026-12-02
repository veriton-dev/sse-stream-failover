/**
 * Reproduces the failure shapes of an OpenAI-compatible SSE upstream with a local
 * HTTP server — no network, no API key, no production access.
 *
 *   shape=error_first           200 + keepalives + {"error":...}          (the reported bug)
 *   shape=error_after_role      200 + role-only delta then {"error":...}
 *   shape=error_mid_stream      200 + content delta, then {"error":...}
 *   shape=healthy               200 + role-only delta, two content deltas, [DONE]
 *   shape=hang                  200 + keepalive forever, never produces content
 */
export type Shape = "error_first" | "error_after_role" | "error_mid_stream" | "healthy" | "hang";

const content = (text: string) =>
  `data: ${JSON.stringify({ choices: [{ delta: { content: text } }] })}\n\n`;
const roleOnly = `data: ${JSON.stringify({ choices: [{ delta: { role: "assistant" } }] })}\n\n`;
const errEvent = (msg: string) =>
  `data: ${JSON.stringify({ error: { message: msg, code: 502 } })}\n\n`;
const done = "data: [DONE]\n\n";

export function startServer(
  shape: Shape,
  port = 0,
  opts: { fallbackShape?: Shape } = {},
): Promise<{ port: number; close: () => void }> {
  return build(shape, port, opts);
}

async function build(shape: Shape, port: number, opts: { fallbackShape?: Shape }) {
  const { createServer } = await import("node:http");
  let requestIndex = 0;
  const server = createServer((req, res) => {
    // Shape is selected per API call, so a chain can fail on model 1 and succeed on model 2.
    const thisShape: Shape = requestIndex++ === 0 ? shape : (opts.fallbackShape ?? shape);
    res.writeHead(200, { "content-type": "text/event-stream", "cache-control": "no-cache" });
    const write = (s: string) => res.write(s);
    switch (thisShape) {
      case "error_first":
        write(": status\n\n");
        write(": still queued\n\n");
        setTimeout(() => { write(errEvent("Network is busy. Run a node or wait.")); write(done); res.end(); }, 20);
        break;
      case "error_after_role":
        write(": status\n\n");
        write(roleOnly);
        setTimeout(() => { write(errEvent("model overloaded")); write(done); res.end(); }, 10);
        break;
      case "error_mid_stream":
        write(content("The answer so"));
        setTimeout(() => { write(errEvent("upstream reset")); write(done); res.end(); }, 10);
        break;
      case "healthy":
        write(roleOnly);
        write(content("Hello"));
        write(content(" world"));
        write(done);
        res.end();
        break;
      case "hang": {
        write(": status\n\n");
        const t = setInterval(() => write(": status\n\n"), 5);
        // Bound the keepalive loop and stop it when the client aborts, so the
        // process can exit: a hang shape must not outlive the test.
        const stop = setInterval(() => {
          if (!res.writableEnded && res.destroyed) { clearInterval(t); clearInterval(stop); }
        }, 25);
        setTimeout(() => { clearInterval(t); clearInterval(stop); res.end(); }, 5000);
        break;
      }
    }
  });
  await new Promise<void>((r) => server.listen(port, "127.0.0.1", () => r()));
  const addr = server.address() as { port: number };
  return {
    port: addr.port,
    close: () => { server.closeAllConnections?.(); server.close(); },
  };
}

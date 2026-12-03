import { runChain } from './failover.ts';

const sse = (lines) => new Response(
  new ReadableStream({
    start(c) {
      c.enqueue(new TextEncoder().encode(lines));
      c.close();
    }
  }),
  { status: 200, headers: { 'content-type': 'text/event-stream' } }
);

// Upstream A: role-only delta, then error. Upstream B: real content.
const A = `data: {"choices":[{"delta":{"role":"assistant"}}]}\n\ndata: {"error":{"message":"busy","code":502}}\n\ndata: [DONE]\n\n`;
const B = `data: {"choices":[{"delta":{"content":"Hello"}}]}\n\ndata: [DONE]\n\n`;

let n = 0;
const seen = [];
const r = await runChain(['A', 'B'], async (m) => (++n === 1 ? sse(A) : sse(B)), {
  onEvent: (e) => seen.push(JSON.stringify(e))
});
console.log('events forwarded to client:');
seen.forEach(s => console.log('  ', s));
console.log('result:', JSON.stringify(r));
